// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// TestBucketStore_LabelValues_ResponseOutlivesBlock checks that the values returned by
// BucketStore.LabelValues stay valid after the block they came from has been removed
// from the store. The response is marshalled by gRPC after the handler returns, so it
// must not reference the block's index-header, which is unmapped when the block is closed.
func TestBucketStore_LabelValues_ResponseOutlivesBlock(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazyIndexReaderEnabled=%v", lazy), func(t *testing.T) {
			testLabelValuesResponseOutlivesBlock(t, lazy)
		})
	}
}

func testLabelValuesResponseOutlivesBlock(t *testing.T, lazyIndexReaderEnabled bool) {
	const labelName = "j"

	ctx := context.Background()
	logger := log.NewNopLogger()
	tmpDir := t.TempDir()

	bkt, err := filesystem.NewBucket(filepath.Join(tmpDir, "bkt"))
	testutil.Ok(t, err)
	id := uploadTestBlock(t, tmpDir, bkt, 500)

	storeDir := filepath.Join(tmpDir, "store")
	insBkt := objstore.WithNoopInstr(bkt)
	fetcher, err := block.NewMetaFetcher(logger, 20, insBkt, block.NewConcurrentLister(logger, insBkt), storeDir, nil, nil)
	testutil.Ok(t, err)

	store, err := NewBucketStore(
		insBkt,
		fetcher,
		storeDir,
		NewChunksLimiterFactory(0),
		NewSeriesLimiterFactory(0),
		NewBytesLimiterFactory(0),
		NewGapBasedPartitioner(PartitionerMaxGapSize),
		10,
		DefaultPostingOffsetInMemorySampling,
		true,
		lazyIndexReaderEnabled,
		time.Minute,
		WithLogger(logger),
	)
	testutil.Ok(t, err)
	t.Cleanup(func() { testutil.Ok(t, store.Close()) })
	testutil.Ok(t, store.SyncBlocks(ctx))
	testutil.Equals(t, 1, len(store.blocks))

	// No series matchers, so the values are read from the index-header.
	resp, err := store.LabelValues(ctx, &storepb.LabelValuesRequest{
		Label: labelName,
		Start: math.MinInt64,
		End:   math.MaxInt64,
	})
	testutil.Ok(t, err)
	testutil.Equals(t, []string{"bar", "foo"}, resp.Values)

	expected := make([]string, 0, len(resp.Values))
	for _, v := range resp.Values {
		expected = append(expected, strings.Clone(v))
	}

	// Where /proc/self/maps is available, check directly that no value points into a
	// memory-mapped file of the store directory. This fails deterministically even if
	// the unmapped range happened to be reused below.
	for _, v := range resp.Values {
		if mapping := fileMappingContaining(t, unsafe.StringData(v)); strings.Contains(mapping, storeDir) {
			t.Fatalf("label value %q points into memory-mapped file: %s", v, mapping)
		}
	}

	// Remove the block from the bucket and let the store drop it, which closes the
	// block and unmaps its index-header.
	testutil.Ok(t, block.Delete(ctx, logger, bkt, id))
	testutil.Ok(t, store.SyncBlocks(ctx))
	testutil.Equals(t, 0, len(store.blocks))

	// Read the response the way the gRPC server does after the handler returned.
	// A fault here is recovered so the test fails instead of crashing the process.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	got := make([]string, 0, len(resp.Values))
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("reading label values after the block was closed faulted: %v", r)
			}
		}()
		for _, v := range resp.Values {
			got = append(got, strings.Clone(v))
		}
		_, err = resp.Marshal()
	}()
	testutil.Ok(t, err)
	testutil.Equals(t, expected, got)
}

// fileMappingContaining returns the /proc/self/maps line of the mapping containing p,
// or an empty string if p is not in a mapping or /proc/self/maps is unavailable.
func fileMappingContaining(t *testing.T, p *byte) string {
	t.Helper()

	maps, err := os.ReadFile("/proc/self/maps")
	if err != nil {
		return ""
	}
	addr := uintptr(unsafe.Pointer(p))
	for _, line := range strings.Split(string(maps), "\n") {
		var lo, hi uintptr
		if _, err := fmt.Sscanf(line, "%x-%x", &lo, &hi); err == nil && addr >= lo && addr < hi {
			return line
		}
	}
	return ""
}
