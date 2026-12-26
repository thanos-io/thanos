// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"fmt"
	"math"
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

// TestBucketStore_LabelValues_ResponseOutlivesBlock checks that a LabelValues response
// stays valid after its block is removed and its index-header unmapped.
func TestBucketStore_LabelValues_ResponseOutlivesBlock(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		for _, tc := range []struct {
			limit    int64
			expected []string
		}{
			{limit: 0, expected: []string{"bar", "foo"}},
			{limit: 1, expected: []string{"bar"}},
		} {
			t.Run(fmt.Sprintf("lazyIndexReaderEnabled=%v/limit=%d", lazy, tc.limit), func(t *testing.T) {
				testLabelValuesResponseOutlivesBlock(t, lazy, tc.limit, tc.expected)
			})
		}
	}
}

func testLabelValuesResponseOutlivesBlock(t *testing.T, lazyIndexReaderEnabled bool, limit int64, expectedValues []string) {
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

	// No series matchers: values come from the index-header.
	resp, err := store.LabelValues(ctx, &storepb.LabelValuesRequest{
		Label: labelName,
		Start: math.MinInt64,
		End:   math.MaxInt64,
		Limit: limit,
	})
	testutil.Ok(t, err)
	testutil.Equals(t, expectedValues, resp.Values)

	expected := make([]string, 0, len(resp.Values))
	for _, v := range resp.Values {
		expected = append(expected, strings.Clone(v))
	}

	// Deterministic check that does not depend on the unmapped range faulting: no returned
	// value may share its bytes with the values the index-header reader hands out.
	headerValues, err := store.blocks[id].indexHeaderReader.LabelValues(labelName)
	testutil.Ok(t, err)
	headerData := make(map[*byte]struct{}, len(headerValues))
	for _, v := range headerValues {
		headerData[unsafe.StringData(v)] = struct{}{}
	}
	for _, v := range resp.Values {
		if _, ok := headerData[unsafe.StringData(v)]; ok {
			t.Fatalf("label value %q points into the index-header", v)
		}
	}

	// Drop the block, which unmaps its index-header.
	testutil.Ok(t, block.Delete(ctx, logger, bkt, id))
	testutil.Ok(t, store.SyncBlocks(ctx))
	testutil.Equals(t, 0, len(store.blocks))

	// Read and marshal the response like gRPC does after the handler returned.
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
