// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package store

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/gogo/protobuf/types"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/compact/downsample"
	"github.com/thanos-io/thanos/pkg/store/hintspb"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	storetestutil "github.com/thanos-io/thanos/pkg/store/storepb/testutil"
)

func TestBucketBlockSet_CoarserGapPlan(t *testing.T) {
	t.Parallel()
	type spec struct{ res, mint, maxt int64 }
	type window struct {
		block      int
		mint, maxt int64
	}
	const r1, r2 = downsample.ResLevel1, downsample.ResLevel2
	for _, tc := range []struct {
		name                   string
		blocks                 []spec
		mint, maxt, resolution int64
		exclude                int
		want                   []window
	}{
		{name: "retained 5m only", blocks: []spec{{r1, 0, 100}}, maxt: 99, want: []window{{0, 0, 99}}},
		{name: "retained 1h only", blocks: []spec{{r2, 0, 100}}, maxt: 99, want: []window{{0, 0, 99}}},
		{name: "finest fallback first", blocks: []spec{{r2, 0, 100}, {r1, 20, 80}}, maxt: 99, want: []window{{0, 0, 19}, {1, 20, 79}, {0, 80, 99}}},
		{name: "mixed retention", blocks: []spec{{r2, 0, 100}, {r1, 30, 70}, {0, 60, 100}}, maxt: 99, want: []window{{0, 0, 29}, {1, 30, 59}, {2, 60, 99}}},
		{name: "preferred resolution before raw", blocks: []spec{{0, 0, 100}, {r1, 20, 80}, {r2, 0, 100}}, maxt: 99, resolution: r1, want: []window{{0, 0, 19}, {1, 20, 79}, {0, 80, 99}}},
		{name: "nonstandard ceiling", blocks: []spec{{0, 0, 100}, {r1, 20, 80}, {r2, 0, 100}}, maxt: 99, resolution: r1 + 1, want: []window{{0, 0, 19}, {1, 20, 79}, {0, 80, 99}}},
		{name: "nested overlap does not reopen coverage", blocks: []spec{{0, 20, 80}, {0, 30, 40}, {r1, 0, 100}}, maxt: 99, want: []window{{2, 0, 19}, {0, 20, 79}, {1, 30, 39}, {2, 80, 99}}},
		{name: "multiple disjoint gaps", blocks: []spec{{0, 20, 30}, {0, 50, 60}, {r1, 0, 100}}, maxt: 99, want: []window{{2, 0, 19}, {0, 20, 29}, {2, 30, 49}, {1, 50, 59}, {2, 60, 99}}},
		{name: "hint excluded raw cannot cover gap", blocks: []spec{{0, 0, 100}, {r1, 0, 100}}, maxt: 99, exclude: 1, want: []window{{1, 0, 99}}},
		{name: "hint excluded preferred cannot cover gap", blocks: []spec{{r1, 0, 100}, {0, 0, 100}}, maxt: 99, resolution: r1, exclude: 1, want: []window{{1, 0, 99}}},
		{name: "partial endpoints", blocks: []spec{{0, 20, 30}, {r1, 0, 100}}, mint: 15, maxt: 35, want: []window{{1, 15, 19}, {0, 20, 29}, {1, 30, 35}}},
		{name: "inclusive single instant", blocks: []spec{{0, 0, 20}, {r1, 20, 100}}, mint: 20, maxt: 20, want: []window{{1, 20, 20}}},
		{name: "empty block ignored", blocks: []spec{{0, 0, 0}, {r1, 0, 100}}, maxt: 99, want: []window{{1, 0, 99}}},
		{name: "uncovered endpoints", blocks: []spec{{r1, 20, 80}}, maxt: 100, want: []window{{0, 20, 79}}},
		{name: "no blocks", maxt: 100},
		{name: "outside coverage", blocks: []spec{{r1, 0, 100}}, mint: 100, maxt: 200},
		{name: "reversed range", blocks: []spec{{r1, 0, 100}}, mint: 50, maxt: 49},
		{name: "int64 endpoints", blocks: []spec{{r1, math.MinInt64, math.MaxInt64}}, mint: math.MinInt64, maxt: math.MaxInt64, want: []window{{0, math.MinInt64, math.MaxInt64 - 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := newBucketBlockSet(labels.FromStrings("cluster", "one"))
			ids := map[*bucketBlock]int{}
			for i, b := range tc.blocks {
				m := &metadata.Meta{BlockMeta: tsdb.BlockMeta{ULID: ulid.MustNew(uint64(i+1), nil), MinTime: b.mint, MaxTime: b.maxt}, Thanos: metadata.Thanos{Labels: set.labels.Map(), Downsample: metadata.ThanosDownsample{Resolution: b.res}}}
				bb := &bucketBlock{meta: m, relabelLabels: labels.FromStrings(block.BlockIDLabel, m.ULID.String())}
				testutil.Ok(t, set.add(bb))
				ids[bb] = i
			}
			var matchers []*labels.Matcher
			if tc.exclude != 0 {
				matchers = []*labels.Matcher{labels.MustNewMatcher(labels.MatchNotEqual, block.BlockIDLabel, ulid.MustNew(uint64(tc.exclude), nil).String())}
			}
			var got []window
			for _, q := range set.getForQuery(tc.mint, tc.maxt, tc.resolution, true, matchers) {
				testutil.Assert(t, q.bounded)
				got = append(got, window{ids[q.block], q.mint, q.maxt})
			}
			testutil.Equals(t, tc.want, got)
			// The opt-out path still selects exactly the old blocks and keeps
			// its whole-chunk semantics.
			strict := set.getFor(tc.mint, tc.maxt, tc.resolution, matchers)
			planned := set.getForQuery(tc.mint, tc.maxt, tc.resolution, false, matchers)
			testutil.Equals(t, len(strict), len(planned))
			for i, q := range planned {
				testutil.Equals(t, strict[i], q.block)
				testutil.Assert(t, !q.bounded)
				testutil.Equals(t, tc.mint, q.mint)
				testutil.Equals(t, tc.maxt, q.maxt)
			}
		})
	}
}

// Check coverage and priority independently at each timestamp. In particular,
// nested/overlapping blocks must not cause a block to be planned twice for the
// same window or allow a lower-priority resolution into an already covered gap.
func TestBucketBlockSet_CoarserGapPlanCoverage(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(4634))
	resolutions := []int64{0, downsample.ResLevel1, downsample.ResLevel2}
	for range 200 {
		set := newBucketBlockSet(labels.EmptyLabels())
		for range 20 {
			mint := int64(rng.Intn(100))
			m := &metadata.Meta{BlockMeta: tsdb.BlockMeta{MinTime: mint, MaxTime: mint + int64(rng.Intn(50))}}
			m.Thanos.Downsample.Resolution = resolutions[rng.Intn(len(resolutions))]
			testutil.Ok(t, set.add(&bucketBlock{meta: m}))
		}
		ceiling := resolutions[rng.Intn(len(resolutions))]
		plan := set.getForQuery(-10, 160, ceiling, true, nil)
		priority := map[int64]int{}
		for i := len(resolutions) - 1; i >= 0; i-- {
			if resolutions[i] <= ceiling {
				priority[resolutions[i]] = len(priority)
			}
		}
		for _, res := range resolutions {
			if res > ceiling {
				priority[res] = len(priority)
			}
		}
		for ts := int64(-10); ts <= 160; ts++ {
			best := len(resolutions)
			for _, blocks := range set.blocks {
				for _, b := range blocks {
					if b.meta.MinTime <= ts && ts < b.meta.MaxTime {
						best = min(best, priority[b.meta.Thanos.Downsample.Resolution])
					}
				}
			}
			seen := map[*bucketBlock]bool{}
			for _, q := range plan {
				if q.mint <= ts && ts <= q.maxt {
					testutil.Equals(t, best, priority[q.block.meta.Thanos.Downsample.Resolution])
					testutil.Assert(t, !seen[q.block], "duplicate block window at %d", ts)
					seen[q.block] = true
				}
			}
			testutil.Equals(t, best < len(resolutions), len(seen) > 0)
		}
	}
}

func TestBoundAggrChunk(t *testing.T) {
	t.Parallel()
	for _, enc := range []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2, chunkenc.EncHistogram, chunkenc.EncFloatHistogram} {
		t.Run(enc.String(), func(t *testing.T) {
			c, err := chunkenc.NewEmptyChunk(enc)
			testutil.Ok(t, err)
			app, err := c.Appender()
			testutil.Ok(t, err)
			for _, ts := range []int64{0, 10, 20, 30} {
				var next chunkenc.Chunk
				switch enc {
				case chunkenc.EncXOR, chunkenc.EncXOR2:
					app.Append(0, ts, float64(ts))
				case chunkenc.EncHistogram:
					next, _, app, err = app.AppendHistogram(nil, 0, ts, &histogram.Histogram{CounterResetHint: histogram.GaugeType, Count: uint64(ts), ZeroCount: uint64(ts)}, false)
				case chunkenc.EncFloatHistogram:
					next, _, app, err = app.AppendFloatHistogram(nil, 0, ts, &histogram.FloatHistogram{CounterResetHint: histogram.GaugeType, Count: float64(ts), ZeroCount: float64(ts)}, false)
				}
				testutil.Ok(t, err)
				if next != nil {
					c = next
				}
			}
			for _, bounds := range [][2]int64{{0, 30}, {5, 25}, {10, 10}, {1, 9}, {-10, -1}, {31, 50}, {20, 10}} {
				t.Run(fmt.Sprint(bounds), func(t *testing.T) {
					in := &storepb.Chunk{Type: chunkToStoreEncoding(enc), Data: c.Bytes(), Hash: xxhash.Sum64(c.Bytes())}
					chk := storepb.AggrChunk{MinTime: 0, MaxTime: 30, Raw: in, Count: in, Sum: in, Min: in, Max: in, Counter: in}
					var want []int64
					for _, ts := range []int64{0, 10, 20, 30} {
						if ts >= bounds[0] && ts <= bounds[1] {
							want = append(want, ts)
						}
					}
					ok, err := boundAggrChunk(&chk, bounds[0], bounds[1], true)
					testutil.Ok(t, err)
					testutil.Equals(t, len(want) > 0, ok)
					if !ok {
						return
					}
					testutil.Equals(t, want[0], chk.MinTime)
					testutil.Equals(t, want[len(want)-1], chk.MaxTime)
					for _, field := range []*storepb.Chunk{chk.Raw, chk.Count, chk.Sum, chk.Min, chk.Max, chk.Counter} {
						testutil.Equals(t, enc, chunkenc.Encoding(field.Type+1))
						testutil.Equals(t, xxhash.Sum64(field.Data), field.Hash)
						out, err := chunkenc.FromData(enc, field.Data)
						testutil.Ok(t, err)
						var got []int64
						it := out.Iterator(nil)
						for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
							got = append(got, it.AtT())
							if typ == chunkenc.ValFloat {
								ts, v := it.At()
								testutil.Equals(t, float64(ts), v)
							}
						}
						testutil.Ok(t, it.Err())
						testutil.Equals(t, want, got)
					}
				})
			}
		})
	}
}

func TestBoundAggrChunkCounterMarkers(t *testing.T) {
	t.Parallel()
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	testutil.Ok(t, err)
	for _, s := range [][2]int64{{0, 10}, {10, 20}, {20, 30}, {20, 5}} {
		app.Append(0, s[0], float64(s[1]))
	}
	chk := storepb.AggrChunk{MinTime: 0, MaxTime: 20, Counter: &storepb.Chunk{Type: storepb.Chunk_XOR, Data: c.Bytes(), Hash: 1}}
	ok, err := boundAggrChunk(&chk, 10, 20, false)
	testutil.Ok(t, err)
	testutil.Assert(t, ok)
	testutil.Equals(t, uint64(0), chk.Counter.Hash)
	out, err := chunkenc.FromData(chunkenc.EncXOR, chk.Counter.Data)
	testutil.Ok(t, err)
	var got [][2]int64
	it := out.Iterator(nil)
	for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
		ts, v := it.At()
		got = append(got, [2]int64{ts, int64(v)})
	}
	testutil.Ok(t, it.Err())
	testutil.Equals(t, [][2]int64{{10, 20}, {20, 30}, {20, 5}}, got)
}

// Exercise real aggregate payloads and index/chunk readers, not just metadata
// planning. The coarse block spans two gaps around a raw block, and its single
// aggregate chunk must not leak samples into the raw window.
func TestBucketStore_CoarserGapReads(t *testing.T) {
	t.Parallel()
	ctx, logger := context.Background(), log.NewNopLogger()
	dir := t.TempDir()
	bkt, err := filesystem.NewBucket(filepath.Join(dir, "bucket"))
	testutil.Ok(t, err)
	t.Cleanup(func() { testutil.Ok(t, bkt.Close()) })
	const minute = int64(60000)
	ext := labels.FromStrings("cluster", "one", "replica", "a")
	makeBlock := func(mint, maxt, resolution int64, ext labels.Labels) ulid.ULID {
		opts := tsdb.DefaultHeadOptions()
		opts.ChunkDirRoot = t.TempDir()
		h, err := tsdb.NewHead(nil, nil, nil, nil, opts, nil)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, h.Close()) }()
		app := h.Appender(ctx)
		for ts := mint; ts < maxt; ts += minute {
			_, err := app.Append(0, labels.FromStrings("__name__", "test"), ts, 1)
			testutil.Ok(t, err)
		}
		testutil.Ok(t, app.Commit())
		id := storetestutil.CreateBlockFromHead(t, dir, h)
		meta, err := metadata.InjectThanos(logger, filepath.Join(dir, id.String()), metadata.Thanos{Labels: ext.Map(), Source: metadata.TestSource}, nil)
		testutil.Ok(t, err)
		if resolution > 0 {
			id, err = downsample.Downsample(ctx, logger, meta, h, dir, resolution)
			testutil.Ok(t, err)
			meta, err = metadata.ReadFromDir(filepath.Join(dir, id.String()))
			testutil.Ok(t, err)
		}
		meta.MinTime, meta.MaxTime = mint, maxt
		testutil.Ok(t, meta.WriteToDir(logger, filepath.Join(dir, id.String())))
		testutil.Ok(t, block.Upload(ctx, logger, bkt, filepath.Join(dir, id.String()), metadata.NoneFunc))
		return id
	}
	coarseID := makeBlock(0, 30*minute, downsample.ResLevel1, ext)
	rawID := makeBlock(10*minute, 20*minute, 0, ext)
	// Different external labels must never cover this label set's gaps.
	makeBlock(0, 30*minute, 0, labels.FromStrings("cluster", "two", "replica", "a"))
	ibkt := objstore.WithNoopInstr(bkt)
	fetcher, err := block.NewRawMetaFetcher(logger, ibkt, block.NewConcurrentLister(logger, ibkt))
	testutil.Ok(t, err)
	store, err := NewBucketStore(ibkt, fetcher, filepath.Join(dir, "store"), NewChunksLimiterFactory(0), NewSeriesLimiterFactory(0), NewBytesLimiterFactory(0), NewGapBasedPartitioner(PartitionerMaxGapSize), 1, DefaultPostingOffsetInMemorySampling, true, false, 0, WithLogger(logger))
	testutil.Ok(t, err)
	t.Cleanup(func() { testutil.Ok(t, store.Close()) })
	testutil.Ok(t, store.SyncBlocks(ctx))
	for _, tc := range []struct {
		name                      string
		mint, maxt                int64
		allow, skip               bool
		excludeRaw, removeReplica bool
		cluster                   string
		wantRaw, wantCoarse       []int64
		wantSeries                int
	}{
		{name: "strict", maxt: 30*minute - 1, cluster: "one", wantRaw: []int64{600000, 660000, 720000, 780000, 840000, 900000, 960000, 1020000, 1080000, 1140000}, wantSeries: 1},
		{name: "mixed two gaps", maxt: 30*minute - 1, allow: true, cluster: "one", wantRaw: []int64{600000, 660000, 720000, 780000, 840000, 900000, 960000, 1020000, 1080000, 1140000}, wantCoarse: []int64{299999, 599999, 1499999, 1740000}, wantSeries: 1},
		{name: "partial coarse chunk", mint: 300000, maxt: 500000, allow: true, cluster: "one"},
		{name: "retained coarse data", maxt: 599999, allow: true, cluster: "one", wantCoarse: []int64{299999, 599999}, wantSeries: 1},
		{name: "strict retention empty", maxt: 599999, cluster: "one"},
		{name: "inclusive boundary", mint: 599999, maxt: 600000, allow: true, cluster: "one", wantRaw: []int64{600000}, wantCoarse: []int64{599999}, wantSeries: 1},
		{name: "hint before coverage", maxt: 30*minute - 1, allow: true, excludeRaw: true, cluster: "one", wantCoarse: []int64{299999, 599999, 899999, 1199999, 1499999, 1740000}, wantSeries: 1},
		{name: "skip chunks", maxt: 30*minute - 1, allow: true, skip: true, cluster: "one", wantSeries: 1},
		{name: "replica removal", maxt: 599999, allow: true, removeReplica: true, cluster: "one", wantCoarse: []int64{299999, 599999}, wantSeries: 1},
		{name: "unmatched external labels", maxt: 30*minute - 1, allow: true, cluster: "absent"},
		{name: "outside coverage", mint: 30 * minute, maxt: 40 * minute, allow: true, cluster: "one"},
		{name: "reversed range", mint: 1, maxt: 0, allow: true, cluster: "one"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &storepb.SeriesRequest{MinTime: tc.mint, MaxTime: tc.maxt, AllowCoarserResolution: tc.allow, SkipChunks: tc.skip, Aggregates: []storepb.Aggr{storepb.Aggr_SUM}, Matchers: []storepb.LabelMatcher{{Type: storepb.LabelMatcher_EQ, Name: "__name__", Value: "test"}, {Type: storepb.LabelMatcher_EQ, Name: "cluster", Value: tc.cluster}}}
			if tc.excludeRaw {
				req.Hints = mustMarshalAny(&hintspb.SeriesRequestHints{BlockMatchers: []storepb.LabelMatcher{{Type: storepb.LabelMatcher_NEQ, Name: block.BlockIDLabel, Value: rawID.String()}}})
			}
			if tc.removeReplica {
				req.WithoutReplicaLabels = []string{"replica"}
			}
			srv := newStoreSeriesServer(ctx)
			testutil.Ok(t, store.Series(req, srv))
			testutil.Equals(t, 0, len(srv.Warnings))
			testutil.Equals(t, tc.wantSeries, len(srv.SeriesSet))
			var raw, coarse []int64
			for _, s := range srv.SeriesSet {
				lset := labelpb.ZLabelsToPromLabels(s.Labels)
				testutil.Equals(t, tc.cluster, lset.Get("cluster"))
				if tc.removeReplica {
					testutil.Equals(t, "", lset.Get("replica"))
				} else {
					testutil.Equals(t, "a", lset.Get("replica"))
				}
				if tc.skip {
					testutil.Equals(t, 0, len(s.Chunks))
				}
				for _, chk := range s.Chunks {
					field, dst := chk.Raw, &raw
					if field == nil {
						field, dst = chk.Sum, &coarse
					}
					c, err := chunkenc.FromData(chunkenc.Encoding(field.Type+1), field.Data)
					testutil.Ok(t, err)
					it := c.Iterator(nil)
					for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
						*dst = append(*dst, it.AtT())
						if tc.allow {
							testutil.Assert(t, it.AtT() >= tc.mint && it.AtT() <= tc.maxt)
						}
					}
					testutil.Ok(t, it.Err())
				}
			}
			sort.Slice(raw, func(i, j int) bool { return raw[i] < raw[j] })
			sort.Slice(coarse, func(i, j int) bool { return coarse[i] < coarse[j] })
			testutil.Equals(t, tc.wantRaw, raw)
			testutil.Equals(t, tc.wantCoarse, coarse)
			if tc.name == "mixed two gaps" {
				testutil.Equals(t, 1, len(srv.HintsSet))
				hints := &hintspb.SeriesResponseHints{}
				testutil.Ok(t, types.UnmarshalAny(srv.HintsSet[0], hints))
				ids := map[string]bool{}
				for _, b := range hints.QueriedBlocks {
					testutil.Assert(t, !ids[b.Id])
					ids[b.Id] = true
				}
				testutil.Equals(t, map[string]bool{rawID.String(): true, coarseID.String(): true}, ids)
			}
		})
	}
}
