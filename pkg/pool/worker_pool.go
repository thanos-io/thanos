// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package pool

import (
	"context"
	"sync"

	"github.com/pkg/errors"
)

// ErrWorkerPoolClosed is returned when work is submitted to a closed WorkerPool.
var ErrWorkerPoolClosed = errors.New("worker pool is closed")

// Work is a unit of item to be worked on, like Java Runnable.
type Work func()

// WorkerPool is a pool of goroutines that are reusable, similar to Java ThreadPool.
type WorkerPool interface {
	// Init initializes the worker pool.
	Init()

	// Go waits until the next worker becomes available or the context is canceled.
	// Returns ctx.Err() if the context is canceled before a worker slot is available,
	// or ErrWorkerPoolClosed if the pool is closed.
	Go(ctx context.Context, work Work) error

	// TryGo submits work without blocking. Returns false if the pool is at capacity or closed.
	TryGo(work Work) bool

	// Close stops accepting work. Queued work is still run, but Close does not wait for it to finish.
	Close()

	// Size returns the number of workers in the pool.
	Size() int
}

type workerPool struct {
	sync.Once
	ctx    context.Context
	workCh chan Work
	cancel context.CancelFunc
}

func NewWorkerPool(workers uint) WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &workerPool{
		ctx:    ctx,
		cancel: cancel,
		workCh: make(chan Work, workers),
	}
}

func (p *workerPool) Init() {
	p.Do(func() {
		for i := 0; i < p.Size(); i++ {
			go func() {
				for {
					select {
					case <-p.ctx.Done():
						p.drain()
						return
					case work := <-p.workCh:
						work()
					}
				}
			}()
		}
	})
}

func (p *workerPool) Go(ctx context.Context, work Work) error {
	if p.ctx.Err() != nil {
		return ErrWorkerPoolClosed
	}
	p.Init()
	select {
	case p.workCh <- work:
		p.drainIfClosed()
		return nil
	case <-p.ctx.Done():
		return ErrWorkerPoolClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *workerPool) TryGo(work Work) bool {
	if p.ctx.Err() != nil {
		return false
	}
	p.Init()
	select {
	case p.workCh <- work:
		p.drainIfClosed()
		return true
	default:
		return false
	}
}

func (p *workerPool) Close() {
	p.cancel()
}

// drain runs queued work until the queue is empty.
func (p *workerPool) drain() {
	for {
		select {
		case work := <-p.workCh:
			work()
		default:
			return
		}
	}
}

// drainIfClosed must be called after work was queued. If the pool was closed meanwhile
// all workers may have exited, so nobody else would run it.
func (p *workerPool) drainIfClosed() {
	if p.ctx.Err() != nil {
		go p.drain()
	}
}

func (p *workerPool) Size() int {
	return cap(p.workCh)
}
