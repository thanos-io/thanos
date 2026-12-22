// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package indexheader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/efficientgo/core/testutil"
	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/testutil/e2eutil"
)

func TestNewLazyBinaryReader_ShouldFailIfUnableToBuildIndexHeader(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()
	_, err = NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, ulid.MustNew(0, nil), 3, NewLazyBinaryReaderMetrics(nil), NewBinaryReaderMetrics(nil), nil, false)
	testutil.NotOk(t, err)
}

func TestNewLazyBinaryReader_ShouldNotFailIfUnableToBuildIndexHeaderWhenLazyDownload(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()
	_, err = NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, ulid.MustNew(0, nil), 3, NewLazyBinaryReaderMetrics(nil), NewBinaryReaderMetrics(nil), nil, true)
	testutil.Ok(t, err)
}

func TestNewLazyBinaryReader_ShouldBuildIndexHeaderFromBucket(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	for _, lazyDownload := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazyDownload=%v", lazyDownload), func(t *testing.T) {
			// Create block.
			blockID, err := e2eutil.CreateBlock(ctx, tmpDir, []labels.Labels{
				labels.FromStrings("a", "1"),
				labels.FromStrings("a", "2"),
			}, 100, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
			testutil.Ok(t, err)
			testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, blockID.String()), metadata.NoneFunc))

			m := NewLazyBinaryReaderMetrics(nil)
			bm := NewBinaryReaderMetrics(nil)
			r, err := NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, blockID, 3, m, bm, nil, lazyDownload)
			testutil.Ok(t, err)
			testutil.Assert(t, r.reader == nil)
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))

			_, err = os.Stat(filepath.Join(r.dir, blockID.String(), block.IndexHeaderFilename))
			// Index file shouldn't exist.
			if lazyDownload {
				testutil.Equals(t, true, os.IsNotExist(err))
			}
			// Should lazy load the index upon first usage.
			v, err := r.IndexVersion()
			testutil.Ok(t, err)
			if lazyDownload {
				_, err = os.Stat(filepath.Join(r.dir, blockID.String(), block.IndexHeaderFilename))
				testutil.Ok(t, err)
			}
			testutil.Equals(t, 2, v)
			testutil.Assert(t, r.reader != nil)
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))

			labelNames, err := r.LabelNames()
			testutil.Ok(t, err)
			testutil.Equals(t, []string{"a"}, labelNames)
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))
		})
	}
}

func TestNewLazyBinaryReader_ShouldRebuildCorruptedIndexHeader(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	// Create block.
	blockID, err := e2eutil.CreateBlock(ctx, tmpDir, []labels.Labels{
		labels.FromStrings("a", "1"),
		labels.FromStrings("a", "2"),
	}, 100, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, blockID.String()), metadata.NoneFunc))

	// Write a corrupted index-header for the block.
	headerFilename := filepath.Join(tmpDir, blockID.String(), block.IndexHeaderFilename)
	testutil.Ok(t, os.WriteFile(headerFilename, []byte("xxx"), os.ModePerm))

	for _, lazyDownload := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazyDownload=%v", lazyDownload), func(t *testing.T) {
			m := NewLazyBinaryReaderMetrics(nil)
			bm := NewBinaryReaderMetrics(nil)
			r, err := NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, blockID, 3, m, bm, nil, lazyDownload)
			testutil.Ok(t, err)
			testutil.Assert(t, r.reader == nil)
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))

			// Ensure it can read data.
			labelNames, err := r.LabelNames()
			testutil.Ok(t, err)
			testutil.Equals(t, []string{"a"}, labelNames)
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))
		})
	}
}

func TestLazyBinaryReader_ShouldReopenOnUsageAfterClose(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	// Create block.
	blockID, err := e2eutil.CreateBlock(ctx, tmpDir, []labels.Labels{
		labels.FromStrings("a", "1"),
		labels.FromStrings("a", "2"),
	}, 100, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, blockID.String()), metadata.NoneFunc))

	for _, lazyDownload := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazyDownload=%v", lazyDownload), func(t *testing.T) {
			m := NewLazyBinaryReaderMetrics(nil)
			bm := NewBinaryReaderMetrics(nil)
			r, err := NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, blockID, 3, m, bm, nil, lazyDownload)
			testutil.Ok(t, err)
			testutil.Assert(t, r.reader == nil)

			// Should lazy load the index upon first usage.
			labelNames, err := r.LabelNames()
			testutil.Ok(t, err)
			testutil.Equals(t, []string{"a"}, labelNames)
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))

			// Close it.
			testutil.Ok(t, r.Close())
			testutil.Assert(t, r.reader == nil)
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.unloadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadFailedCount))

			// Should lazy load again upon next usage.
			labelNames, err = r.LabelNames()
			testutil.Ok(t, err)
			testutil.Equals(t, []string{"a"}, labelNames)
			testutil.Equals(t, float64(2), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))

			// Closing an already closed lazy reader should be a no-op.
			for range 2 {
				testutil.Ok(t, r.Close())
				testutil.Equals(t, float64(2), promtestutil.ToFloat64(m.unloadCount))
				testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadFailedCount))
			}
		})
	}
}

func TestLazyBinaryReader_unload_ShouldReturnErrorIfNotIdle(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	// Create block.
	blockID, err := e2eutil.CreateBlock(ctx, tmpDir, []labels.Labels{
		labels.FromStrings("a", "1"),
		labels.FromStrings("a", "2"),
	}, 100, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, blockID.String()), metadata.NoneFunc))

	for _, lazyDownload := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazyDownload=%v", lazyDownload), func(t *testing.T) {
			m := NewLazyBinaryReaderMetrics(nil)
			bm := NewBinaryReaderMetrics(nil)
			r, err := NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, blockID, 3, m, bm, nil, lazyDownload)
			testutil.Ok(t, err)
			testutil.Assert(t, r.reader == nil)

			// Should lazy load the index upon first usage.
			labelNames, err := r.LabelNames()
			testutil.Ok(t, err)
			testutil.Equals(t, []string{"a"}, labelNames)
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadFailedCount))

			// Try to unload but not idle since enough time.
			testutil.Equals(t, errNotIdle, r.unloadIfIdleSince(time.Now().Add(-time.Minute).UnixNano()))
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadFailedCount))

			// Try to unload and idle since enough time.
			testutil.Ok(t, r.unloadIfIdleSince(time.Now().UnixNano()))
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.loadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.loadFailedCount))
			testutil.Equals(t, float64(1), promtestutil.ToFloat64(m.unloadCount))
			testutil.Equals(t, float64(0), promtestutil.ToFloat64(m.unloadFailedCount))
		})
	}
}

func TestLazyBinaryReader_LoadUnloadRaceCondition(t *testing.T) {
	if testing.
		Short() {
		t.Skip("too slow for testing.Short")
	}

	// Run the test for a fixed amount of time.
	const runDuration = 5 * time.Second

	ctx := context.Background()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	// Create block.
	blockID, err := e2eutil.CreateBlock(ctx, tmpDir, []labels.Labels{
		labels.FromStrings("a", "1"),
		labels.FromStrings("a", "2"),
	}, 100, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, blockID.String()), metadata.NoneFunc))

	for _, lazyDownload := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazyDownload=%v", lazyDownload), func(t *testing.T) {
			m := NewLazyBinaryReaderMetrics(nil)
			bm := NewBinaryReaderMetrics(nil)
			r, err := NewLazyBinaryReader(ctx, log.NewNopLogger(), bkt, tmpDir, blockID, 3, m, bm, nil, lazyDownload)
			testutil.Ok(t, err)
			testutil.Assert(t, r.reader == nil)
			t.Cleanup(func() {
				testutil.Ok(t, r.Close())
			})

			done := make(chan struct{})
			time.AfterFunc(runDuration, func() { close(done) })
			wg := sync.WaitGroup{}
			wg.Add(2)

			// Start a goroutine which continuously try to unload the reader.
			go func() {
				defer wg.Done()

				for {
					select {
					case <-done:
						return
					default:
						testutil.Ok(t, r.unloadIfIdleSince(0))
					}
				}
			}()

			// Try to read multiple times, while the other goroutine continuously try to unload it.
			go func() {
				defer wg.Done()

				for {
					select {
					case <-done:
						return
					default:
						_, err := r.PostingsOffset("a", "1")
						testutil.Assert(t, err == nil || err == errUnloadedWhileLoading)
					}
				}
			}()

			// Wait until both goroutines have done.
			wg.Wait()
		})
	}
}

// barrierBucket blocks Attributes calls until the expected number of lazy loads are in flight.
type barrierBucket struct {
	objstore.BucketReader
	m        *LazyBinaryReaderMetrics
	expected int64
}

func (b *barrierBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	for b.m.loadInFlight.Load() < b.expected {
		select {
		case <-ctx.Done():
			return objstore.ObjectAttributes{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return b.BucketReader.Attributes(ctx, name)
}

func TestLazyBinaryReader_LoadInFlightMetrics(t *testing.T) {
	const numReaders = 8

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, bkt.Close()) }()

	blockID, err := e2eutil.CreateBlock(ctx, tmpDir, []labels.Labels{
		labels.FromStrings("a", "1"),
		labels.FromStrings("a", "2"),
	}, 100, 0, 1000, labels.FromStrings("ext1", "1"), 124, metadata.NoneFunc, nil)
	testutil.Ok(t, err)
	testutil.Ok(t, block.Upload(ctx, log.NewNopLogger(), bkt, filepath.Join(tmpDir, blockID.String()), metadata.NoneFunc))

	reg := prometheus.NewRegistry()
	m := NewLazyBinaryReaderMetrics(reg)
	bm := NewBinaryReaderMetrics(nil)
	gate := &barrierBucket{BucketReader: bkt, m: m, expected: numReaders}

	// Each reader has its own dir, so each lazy load downloads the index-header through the gate.
	readers := make([]*LazyBinaryReader, 0, numReaders)
	for i := range numReaders {
		r, err := NewLazyBinaryReader(ctx, log.NewNopLogger(), gate, filepath.Join(tmpDir, fmt.Sprintf("reader-%d", i)), blockID, 3, m, bm, nil, true)
		testutil.Ok(t, err)
		readers = append(readers, r)
	}
	t.Cleanup(func() {
		for _, r := range readers {
			testutil.Ok(t, r.Close())
		}
	})

	wg := sync.WaitGroup{}
	for _, r := range readers {
		wg.Go(func() {
			_, err := r.LabelNames()
			testutil.Ok(t, err)
		})
	}
	wg.Wait()

	// Already loaded readers must not be counted again.
	_, err = readers[0].LabelNames()
	testutil.Ok(t, err)

	testutil.Equals(t, float64(numReaders), promtestutil.ToFloat64(m.loadCount))
	testutil.Ok(t, promtestutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP indexheader_lazy_load_in_flight Number of in-flight index-header lazy load operations.
		# TYPE indexheader_lazy_load_in_flight gauge
		indexheader_lazy_load_in_flight 0
		# HELP indexheader_lazy_load_concurrency Number of in-flight index-header lazy load operations, including the current one, observed when a lazy load starts.
		# TYPE indexheader_lazy_load_concurrency histogram
		indexheader_lazy_load_concurrency_bucket{le="1"} 1
		indexheader_lazy_load_concurrency_bucket{le="2"} 2
		indexheader_lazy_load_concurrency_bucket{le="4"} 4
		indexheader_lazy_load_concurrency_bucket{le="8"} 8
		indexheader_lazy_load_concurrency_bucket{le="16"} 8
		indexheader_lazy_load_concurrency_bucket{le="32"} 8
		indexheader_lazy_load_concurrency_bucket{le="64"} 8
		indexheader_lazy_load_concurrency_bucket{le="128"} 8
		indexheader_lazy_load_concurrency_bucket{le="+Inf"} 8
		indexheader_lazy_load_concurrency_sum 36
		indexheader_lazy_load_concurrency_count 8
	`), "indexheader_lazy_load_in_flight", "indexheader_lazy_load_concurrency"))
}
