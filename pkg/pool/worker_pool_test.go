// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package pool

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestGo(t *testing.T) {
	var expectedWorksDone uint32
	var workerPoolSize uint
	var mu sync.Mutex
	workerPoolSize = 5
	p := NewWorkerPool(workerPoolSize)
	p.Init()
	defer p.Close()

	var wg sync.WaitGroup
	for i := 0; i < int(workerPoolSize*3); i++ {
		wg.Add(1)
		err := p.Go(context.Background(), func() {
			mu.Lock()
			defer mu.Unlock()
			expectedWorksDone++
			wg.Done()
		})
		require.NoError(t, err)
	}
	wg.Wait()
	require.Equal(t, uint32(workerPoolSize*3), expectedWorksDone)
	require.Equal(t, int(workerPoolSize), p.Size())
}

func TestGo_ContextCanceled(t *testing.T) {
	p := NewWorkerPool(1)
	p.Init()
	defer p.Close()

	// Fill the pool's buffer and worker with blocking work.
	blocked := make(chan struct{})
	defer close(blocked)

	// Fill the worker (1 worker running this).
	err := p.Go(context.Background(), func() { <-blocked })
	require.NoError(t, err)

	// Fill the buffer (capacity 1).
	err = p.Go(context.Background(), func() {})
	require.NoError(t, err)

	// Now the pool is saturated. A canceled context should return immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = p.Go(ctx, func() { t.Fatal("work should not execute") })
	require.ErrorIs(t, err, context.Canceled)
}

func TestClose_RunsQueuedWork(t *testing.T) {
	const workers = 32
	p := NewWorkerPool(workers)
	p.Init()
	defer p.Close()

	first := make(chan struct{})
	rest := make(chan struct{})
	defer close(rest)

	// Occupy all workers, only one of which is released after Close.
	var started sync.WaitGroup
	started.Add(workers)
	for i := range workers {
		release := rest
		if i == 0 {
			release = first
		}
		require.True(t, p.TryGo(func() {
			started.Done()
			<-release
		}))
	}
	started.Wait()

	var queued sync.WaitGroup
	queued.Add(workers)
	for range workers {
		require.True(t, p.TryGo(queued.Done))
	}

	p.Close()
	close(first)

	done := make(chan struct{})
	go func() {
		queued.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("queued work was not run after Close")
	}
}

func TestSubmitAfterClose(t *testing.T) {
	p := NewWorkerPool(1)
	p.Init()
	p.Close()

	require.False(t, p.TryGo(func() {}))
	require.ErrorIs(t, p.Go(context.Background(), func() {}), ErrWorkerPoolClosed)
}

func TestGo_UnblocksOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewWorkerPool(1)
		p.Init()
		defer p.Close()

		blocked := make(chan struct{})
		defer close(blocked)

		// Saturate the pool: one item on the worker and one in the buffer.
		started := make(chan struct{})
		require.NoError(t, p.Go(context.Background(), func() {
			close(started)
			<-blocked
		}))
		<-started
		require.NoError(t, p.Go(context.Background(), func() {}))

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- p.Go(ctx, func() {})
		}()
		// Let Go block on the full pool before closing it.
		synctest.Wait()
		p.Close()

		require.ErrorIs(t, <-errCh, ErrWorkerPoolClosed)
	})
}

func TestSubmitDuringClose(t *testing.T) {
	const (
		iterations = 5000
		submitters = 8
	)
	// Bounds Go, so that a pool which never frees up fails the test instead of hanging it.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	for range iterations {
		p := NewWorkerPool(2)
		p.Init()

		var accepted, executed atomic.Int64
		work := func() { executed.Inc() }
		start := make(chan struct{})

		var wg sync.WaitGroup
		for i := range submitters {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if i%2 == 0 {
					if p.TryGo(work) {
						accepted.Inc()
					}
				} else if p.Go(ctx, work) == nil {
					accepted.Inc()
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p.Close()
		}()
		close(start)
		wg.Wait()

		require.Eventually(t, func() bool {
			return executed.Load() == accepted.Load()
		}, 10*time.Second, 100*time.Microsecond, "accepted work was not run")
	}
}
