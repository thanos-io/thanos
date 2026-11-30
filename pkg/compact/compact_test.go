// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package compact

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"path"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/run"
	"github.com/oklog/ulid/v2"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/thanos-io/objstore"

	"github.com/efficientgo/core/testutil"
	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/compact/downsample"
	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/errutil"
	"github.com/thanos-io/thanos/pkg/extprom"
	"github.com/thanos-io/thanos/pkg/logutil"
	storetestutil "github.com/thanos-io/thanos/pkg/store/storepb/testutil"
)

func TestHaltError(t *testing.T) {
	t.Parallel()

	err := errors.New("test")
	testutil.Assert(t, !IsHaltError(err), "halt error")

	err = halt(errors.New("test"))
	testutil.Assert(t, IsHaltError(err), "not a halt error")

	err = errors.Wrap(halt(errors.New("test")), "something")
	testutil.Assert(t, IsHaltError(err), "not a halt error")

	err = errors.Wrap(errors.Wrap(halt(errors.New("test")), "something"), "something2")
	testutil.Assert(t, IsHaltError(err), "not a halt error")
}

func TestHaltMultiError(t *testing.T) {
	t.Parallel()

	haltErr := halt(errors.New("halt error"))
	nonHaltErr := errors.New("not a halt error")

	errs := errutil.MultiError{nonHaltErr}
	testutil.Assert(t, !IsHaltError(errs.Err()), "should not be a halt error")

	errs.Add(haltErr)
	testutil.Assert(t, IsHaltError(errs.Err()), "if any halt errors are present this should return true")
	testutil.Assert(t, IsHaltError(errors.Wrap(errs.Err(), "wrap")), "halt error with wrap")

}

func TestRetryMultiError(t *testing.T) {
	t.Parallel()

	retryErr := retry(errors.New("retry error"))
	nonRetryErr := errors.New("not a retry error")

	errs := errutil.MultiError{nonRetryErr}
	testutil.Assert(t, !IsRetryError(errs.Err()), "should not be a retry error")

	errs = errutil.MultiError{retryErr}
	testutil.Assert(t, IsRetryError(errs.Err()), "if all errors are retriable this should return true")

	testutil.Assert(t, IsRetryError(errors.Wrap(errs.Err(), "wrap")), "retry error with wrap")

	errs = errutil.MultiError{nonRetryErr, retryErr}
	testutil.Assert(t, !IsRetryError(errs.Err()), "mixed errors should return false")
}

func TestRetryError(t *testing.T) {
	t.Parallel()

	err := errors.New("test")
	testutil.Assert(t, !IsRetryError(err), "retry error")

	err = retry(errors.New("test"))
	testutil.Assert(t, IsRetryError(err), "not a retry error")

	err = errors.Wrap(retry(errors.New("test")), "something")
	testutil.Assert(t, IsRetryError(err), "not a retry error")

	err = errors.Wrap(errors.Wrap(retry(errors.New("test")), "something"), "something2")
	testutil.Assert(t, IsRetryError(err), "not a retry error")

	err = errors.Wrap(retry(errors.Wrap(halt(errors.New("test")), "something")), "something2")
	testutil.Assert(t, IsHaltError(err), "not a halt error. Retry should not hide halt error")
}

func TestGroupKey(t *testing.T) {
	t.Parallel()

	for _, tcase := range []struct {
		input    metadata.Thanos
		expected string
	}{
		{
			input:    metadata.Thanos{},
			expected: "0@17241709254077376921",
		},
		{
			input: metadata.Thanos{
				Labels:     map[string]string{},
				Downsample: metadata.ThanosDownsample{Resolution: 0},
			},
			expected: "0@17241709254077376921",
		},
		{
			input: metadata.Thanos{
				Labels:     map[string]string{"foo": "bar", "foo1": "bar2"},
				Downsample: metadata.ThanosDownsample{Resolution: 0},
			},
			expected: "0@2124638872457683483",
		},
		{
			input: metadata.Thanos{
				Labels:     map[string]string{`foo/some..thing/some.thing/../`: `a_b_c/bar-something-a\metric/a\x`},
				Downsample: metadata.ThanosDownsample{Resolution: 0},
			},
			expected: "0@16590761456214576373",
		},
	} {
		if ok := t.Run("", func(t *testing.T) {
			testutil.Equals(t, tcase.expected, tcase.input.GroupKey())
		}); !ok {
			return
		}
	}
}

func TestGroupMaxMinTime(t *testing.T) {
	t.Parallel()

	g := &Group{
		metasByMinTime: []*metadata.Meta{
			{BlockMeta: tsdb.BlockMeta{MinTime: 0, MaxTime: 10}},
			{BlockMeta: tsdb.BlockMeta{MinTime: 1, MaxTime: 20}},
			{BlockMeta: tsdb.BlockMeta{MinTime: 2, MaxTime: 30}},
		},
	}

	testutil.Equals(t, int64(0), g.MinTime())
	testutil.Equals(t, int64(30), g.MaxTime())
}

func BenchmarkGatherNoCompactionMarkFilter_Filter(b *testing.B) {
	ctx := context.TODO()
	logger := log.NewLogfmtLogger(io.Discard)

	m := extprom.NewTxGaugeVec(nil, prometheus.GaugeOpts{}, []string{"state"})

	for blocksNum := 10; blocksNum <= 10000; blocksNum *= 10 {
		bkt := objstore.NewInMemBucket()

		metas := make(map[ulid.ULID]*metadata.Meta, blocksNum)

		for i := 0; i < blocksNum; i++ {
			var meta metadata.Meta
			meta.Version = 1
			meta.ULID = ulid.MustNew(uint64(i), nil)
			metas[meta.ULID] = &meta

			var buf bytes.Buffer
			testutil.Ok(b, json.NewEncoder(&buf).Encode(&meta))
			testutil.Ok(b, bkt.Upload(ctx, path.Join(meta.ULID.String(), metadata.MetaFilename), &buf))
		}

		for i := 10; i <= 60; i += 10 {
			b.Run(fmt.Sprintf("Bench-%d-%d", blocksNum, i), func(b *testing.B) {
				b.ResetTimer()

				for n := 0; n <= b.N; n++ {
					slowBucket := objstore.WithNoopInstr(objstore.WithDelay(bkt, time.Millisecond*2))
					f := NewGatherNoCompactionMarkFilter(logger, slowBucket, i)
					testutil.Ok(b, f.Filter(ctx, metas, m, nil))
				}
			})
		}
	}

}

func createBlockMeta(id uint64, minTime, maxTime int64, labels map[string]string, resolution int64, sources []uint64) *metadata.Meta {
	sourceBlocks := make([]ulid.ULID, len(sources))
	for ind, source := range sources {
		sourceBlocks[ind] = ulid.MustNew(source, nil)
	}

	m := &metadata.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    ulid.MustNew(id, nil),
			MinTime: minTime,
			MaxTime: maxTime,
			Compaction: tsdb.BlockMetaCompaction{
				Sources: sourceBlocks,
			},
		},
		Thanos: metadata.Thanos{
			Labels: labels,
			Downsample: metadata.ThanosDownsample{
				Resolution: resolution,
			},
		},
	}

	return m
}

func TestRetentionProgressCalculate(t *testing.T) {
	t.Parallel()

	logger := log.NewNopLogger()
	reg := prometheus.NewRegistry()

	var bkt objstore.Bucket
	temp := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_metric_for_group", Help: "this is a test metric for compact progress tests"})
	grouper := NewDefaultGrouper(logger, bkt, false, false, reg, temp, temp, temp, "", 1, 1)

	type retInput struct {
		meta   []*metadata.Meta
		resMap map[ResolutionLevel]time.Duration
	}

	keys := make([]string, 3)
	m := make([]metadata.Meta, 3)
	m[0].Thanos.Labels = map[string]string{"a": "1"}
	m[0].Thanos.Downsample.Resolution = downsample.ResLevel0
	m[1].Thanos.Labels = map[string]string{"b": "2"}
	m[1].Thanos.Downsample.Resolution = downsample.ResLevel1
	m[2].Thanos.Labels = map[string]string{"a": "1", "b": "2"}
	m[2].Thanos.Downsample.Resolution = downsample.ResLevel2
	for ind, meta := range m {
		keys[ind] = meta.Thanos.GroupKey()
	}

	ps := NewRetentionProgressCalculator(reg, nil)

	for _, tcase := range []struct {
		testName string
		input    retInput
		expected float64
	}{
		{
			// In this test case, blocks belonging to multiple groups are tested. All blocks in the first group and the first block in the second group are beyond their retention period. In the second group, the second block still has some time before its retention period and hence, is not marked to be deleted.
			testName: "multi_group_test",
			input: retInput{
				meta: []*metadata.Meta{
					createBlockMeta(6, 1, int64(time.Now().Add(-6*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{}),
					createBlockMeta(9, 1, int64(time.Now().Add(-9*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{}),
					createBlockMeta(7, 1, int64(time.Now().Add(-4*30*24*time.Hour).Unix()*1000), map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{}),
					createBlockMeta(8, 1, int64(time.Now().Add(-1*30*24*time.Hour).Unix()*1000), map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{}),
					createBlockMeta(10, 1, int64(time.Now().Add(-4*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1", "b": "2"}, downsample.ResLevel2, []uint64{}),
				},
				resMap: map[ResolutionLevel]time.Duration{
					ResolutionLevel(downsample.ResLevel0): 5 * 30 * 24 * time.Hour, // 5 months retention.
					ResolutionLevel(downsample.ResLevel1): 3 * 30 * 24 * time.Hour, // 3 months retention.
					ResolutionLevel(downsample.ResLevel2): 6 * 30 * 24 * time.Hour, // 6 months retention.
				},
			},
			expected: 3.0,
		}, {
			// In this test case, all the blocks are retained since they have not yet crossed their retention period.
			testName: "retain_test",
			input: retInput{
				meta: []*metadata.Meta{
					createBlockMeta(6, 1, int64(time.Now().Add(-6*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{}),
					createBlockMeta(7, 1, int64(time.Now().Add(-4*30*24*time.Hour).Unix()*1000), map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{}),
					createBlockMeta(8, 1, int64(time.Now().Add(-7*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1", "b": "2"}, downsample.ResLevel2, []uint64{}),
				},
				resMap: map[ResolutionLevel]time.Duration{
					ResolutionLevel(downsample.ResLevel0): 10 * 30 * 24 * time.Hour, // 10 months retention.
					ResolutionLevel(downsample.ResLevel1): 12 * 30 * 24 * time.Hour, // 12 months retention.
					ResolutionLevel(downsample.ResLevel2): 16 * 30 * 24 * time.Hour, // 6 months retention.
				},
			},
			expected: 0.0,
		},
		{
			// In this test case, all the blocks are deleted since they are past their retention period.
			testName: "delete_test",
			input: retInput{
				meta: []*metadata.Meta{
					createBlockMeta(6, 1, int64(time.Now().Add(-6*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{}),
					createBlockMeta(7, 1, int64(time.Now().Add(-4*30*24*time.Hour).Unix()*1000), map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{}),
					createBlockMeta(8, 1, int64(time.Now().Add(-7*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1", "b": "2"}, downsample.ResLevel2, []uint64{}),
				},
				resMap: map[ResolutionLevel]time.Duration{
					ResolutionLevel(downsample.ResLevel0): 3 * 30 * 24 * time.Hour, // 3 months retention.
					ResolutionLevel(downsample.ResLevel1): 1 * 30 * 24 * time.Hour, // 1 months retention.
					ResolutionLevel(downsample.ResLevel2): 6 * 30 * 24 * time.Hour, // 6 months retention.
				},
			},
			expected: 3.0,
		},
		{
			// In this test case, none of the blocks are marked for deletion since the retention period is 0d i.e. indefinitely long retention.
			testName: "zero_day_test",
			input: retInput{
				meta: []*metadata.Meta{
					createBlockMeta(6, 1, int64(time.Now().Add(-6*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{}),
					createBlockMeta(7, 1, int64(time.Now().Add(-4*30*24*time.Hour).Unix()*1000), map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{}),
					createBlockMeta(8, 1, int64(time.Now().Add(-7*30*24*time.Hour).Unix()*1000), map[string]string{"a": "1", "b": "2"}, downsample.ResLevel2, []uint64{}),
				},
				resMap: map[ResolutionLevel]time.Duration{
					ResolutionLevel(downsample.ResLevel0): 0,
					ResolutionLevel(downsample.ResLevel1): 0,
					ResolutionLevel(downsample.ResLevel2): 0,
				},
			},
			expected: 0.0,
		},
	} {
		if ok := t.Run(tcase.testName, func(t *testing.T) {
			blocks := make(map[ulid.ULID]*metadata.Meta, len(tcase.input.meta))
			for _, meta := range tcase.input.meta {
				blocks[meta.ULID] = meta
			}
			groups, err := grouper.Groups(blocks)
			testutil.Ok(t, err)
			ps.retentionByResolution = tcase.input.resMap
			err = ps.ProgressCalculate(context.Background(), groups)
			testutil.Ok(t, err)
			metrics := ps.RetentionProgressMetrics
			testutil.Ok(t, err)
			testutil.Equals(t, tcase.expected, promtestutil.ToFloat64(metrics.NumberOfBlocksToDelete))
		}); !ok {
			return
		}
	}
}

func TestCompactProgressCalculate(t *testing.T) {
	t.Parallel()

	type planResult struct {
		compactionBlocks, compactionRuns float64
	}

	logger := log.NewNopLogger()
	reg := prometheus.NewRegistry()
	planner := NewTSDBBasedPlanner(logger, []int64{
		int64(1 * time.Hour / time.Millisecond),
		int64(2 * time.Hour / time.Millisecond),
		int64(4 * time.Hour / time.Millisecond),
		int64(8 * time.Hour / time.Millisecond),
	})

	keys := make([]string, 3)
	m := make([]metadata.Meta, 3)
	m[0].Thanos.Labels = map[string]string{"a": "1"}
	m[1].Thanos.Labels = map[string]string{"b": "2"}
	m[2].Thanos.Labels = map[string]string{"a": "1", "b": "2"}
	m[2].Thanos.Downsample.Resolution = 1
	for ind, meta := range m {
		keys[ind] = meta.Thanos.GroupKey()
	}

	ps := NewCompactionProgressCalculator(reg, planner)

	var bkt objstore.Bucket
	temp := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_metric_for_group", Help: "this is a test metric for compact progress tests"})
	grouper := NewDefaultGrouper(logger, bkt, false, false, reg, temp, temp, temp, "", 1, 1)

	for _, tcase := range []struct {
		testName string
		input    []*metadata.Meta
		expected planResult
	}{
		{
			// This test has a single compaction run with two blocks from the second group compacted.
			testName: "single_run_test",
			input: []*metadata.Meta{
				createBlockMeta(0, 0, int64(time.Duration(2)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(1, int64(time.Duration(2)*time.Hour/time.Millisecond), int64(time.Duration(4)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(2, int64(time.Duration(4)*time.Hour/time.Millisecond), int64(time.Duration(6)*time.Hour/time.Millisecond), map[string]string{"b": "2"}, 0, []uint64{}),
				createBlockMeta(3, int64(time.Duration(6)*time.Hour/time.Millisecond), int64(time.Duration(8)*time.Hour/time.Millisecond), map[string]string{"b": "2"}, 0, []uint64{}),
				createBlockMeta(4, int64(time.Duration(8)*time.Hour/time.Millisecond), int64(time.Duration(10)*time.Hour/time.Millisecond), map[string]string{"b": "2"}, 0, []uint64{}),
				createBlockMeta(5, int64(time.Duration(10)*time.Hour/time.Millisecond), int64(time.Duration(12)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
				createBlockMeta(6, int64(time.Duration(12)*time.Hour/time.Millisecond), int64(time.Duration(20)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
				createBlockMeta(7, int64(time.Duration(20)*time.Hour/time.Millisecond), int64(time.Duration(28)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
			},
			expected: planResult{
				compactionRuns:   1.0,
				compactionBlocks: 2.0,
			},
		},
		{
			// This test has three compaction runs, with blocks from the first group getting compacted.
			testName: "three_runs_test",
			input: []*metadata.Meta{
				createBlockMeta(0, 0, int64(time.Duration(2)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(3, int64(time.Duration(2)*time.Hour/time.Millisecond), int64(time.Duration(4)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(4, int64(time.Duration(4)*time.Hour/time.Millisecond), int64(time.Duration(6)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(5, int64(time.Duration(6)*time.Hour/time.Millisecond), int64(time.Duration(8)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(6, int64(time.Duration(8)*time.Hour/time.Millisecond), int64(time.Duration(10)*time.Hour/time.Millisecond), map[string]string{"a": "1"}, 0, []uint64{}),
				createBlockMeta(1, int64(time.Duration(2)*time.Hour/time.Millisecond), int64(time.Duration(4)*time.Hour/time.Millisecond), map[string]string{"b": "2"}, 0, []uint64{}),
				createBlockMeta(2, int64(time.Duration(4)*time.Hour/time.Millisecond), int64(time.Duration(6)*time.Hour/time.Millisecond), map[string]string{"b": "2"}, 0, []uint64{}),
			},
			expected: planResult{
				compactionRuns:   3.0,
				compactionBlocks: 6.0,
			},
		},
		{
			// This test case has 4 2-hour blocks, which are non consecutive.
			// Hence, only the first two blocks are compacted.
			testName: "non_consecutive_blocks_test",
			input: []*metadata.Meta{
				createBlockMeta(1, int64(time.Duration(2)*time.Hour/time.Millisecond), int64(time.Duration(4)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
				createBlockMeta(2, int64(time.Duration(4)*time.Hour/time.Millisecond), int64(time.Duration(6)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
				createBlockMeta(3, int64(time.Duration(6)*time.Hour/time.Millisecond), int64(time.Duration(8)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
				createBlockMeta(4, int64(time.Duration(10)*time.Hour/time.Millisecond), int64(time.Duration(12)*time.Hour/time.Millisecond), map[string]string{"a": "1", "b": "2"}, 1, []uint64{}),
			},
			expected: planResult{
				compactionRuns:   1.0,
				compactionBlocks: 2.0,
			},
		},
	} {
		if ok := t.Run(tcase.testName, func(t *testing.T) {
			blocks := make(map[ulid.ULID]*metadata.Meta, len(tcase.input))
			for _, meta := range tcase.input {
				blocks[meta.ULID] = meta
			}
			groups, err := grouper.Groups(blocks)
			testutil.Ok(t, err)
			err = ps.ProgressCalculate(context.Background(), groups)
			testutil.Ok(t, err)
			metrics := ps.CompactProgressMetrics
			testutil.Ok(t, err)
			testutil.Equals(t, tcase.expected.compactionBlocks, promtestutil.ToFloat64(metrics.NumberOfCompactionBlocks))
			testutil.Equals(t, tcase.expected.compactionRuns, promtestutil.ToFloat64(metrics.NumberOfCompactionRuns))
		}); !ok {
			return
		}
	}
}

func TestDownsampleProgressCalculate(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	logger := log.NewNopLogger()

	keys := make([]string, 3)
	m := make([]metadata.Meta, 3)
	m[0].Thanos.Labels = map[string]string{"a": "1"}
	m[0].Thanos.Downsample.Resolution = downsample.ResLevel0
	m[1].Thanos.Labels = map[string]string{"b": "2"}
	m[1].Thanos.Downsample.Resolution = downsample.ResLevel1
	m[2].Thanos.Labels = map[string]string{"a": "1", "b": "2"}
	m[2].Thanos.Downsample.Resolution = downsample.ResLevel2
	for ind, meta := range m {
		keys[ind] = meta.Thanos.GroupKey()
	}

	ds := NewDownsampleProgressCalculator(reg)

	var bkt objstore.Bucket
	temp := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_metric_for_group", Help: "this is a test metric for downsample progress tests"})
	grouper := NewDefaultGrouper(logger, bkt, false, false, reg, temp, temp, temp, "", 1, 1)

	for _, tcase := range []struct {
		testName string
		input    []*metadata.Meta
		expected float64
	}{
		{
			// This test case has blocks from multiple groups and resolution levels. Only the blocks in the second group should be downsampled since the others either have time differences not in the range for their resolution, or a resolution which should not be downsampled.
			testName: "multi_group_test",
			input: []*metadata.Meta{
				createBlockMeta(6, 1, downsample.ResLevel1DownsampleRange, map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{7, 8}),
				createBlockMeta(7, 0, downsample.ResLevel2DownsampleRange, map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{8, 9}),
				createBlockMeta(9, 0, downsample.ResLevel2DownsampleRange, map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{8, 11}),
				createBlockMeta(8, 0, downsample.ResLevel2DownsampleRange, map[string]string{"a": "1", "b": "2"}, downsample.ResLevel2, []uint64{9, 10}),
			},
			expected: 2.0,
		}, {
			// This is a test case for resLevel0, with the correct time difference threshold.
			// This block should be downsampled.
			testName: "res_level0_test",
			input: []*metadata.Meta{
				createBlockMeta(9, 0, downsample.ResLevel1DownsampleRange, map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{10, 11}),
			},
			expected: 1.0,
		}, {
			// This is a test case for resLevel1, with the correct time difference threshold.
			// This block should be downsampled.
			testName: "res_level1_test",
			input: []*metadata.Meta{
				createBlockMeta(9, 0, downsample.ResLevel2DownsampleRange, map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{10, 11}),
			},
			expected: 1.0,
		},
		{
			// This is a test case for resLevel2.
			// Blocks with this resolution should not be downsampled.
			testName: "res_level2_test",
			input: []*metadata.Meta{
				createBlockMeta(10, 0, downsample.ResLevel2DownsampleRange, map[string]string{"a": "1", "b": "2"}, downsample.ResLevel2, []uint64{11, 12}),
			},
			expected: 0.0,
		}, {
			// This is a test case for resLevel0, with incorrect time difference, below the threshold.
			// This block should be downsampled.
			testName: "res_level0_test_incorrect",
			input: []*metadata.Meta{
				createBlockMeta(9, 1, downsample.ResLevel1DownsampleRange, map[string]string{"a": "1"}, downsample.ResLevel0, []uint64{10, 11}),
			},
			expected: 0.0,
		},
		{
			// This is a test case for resLevel1, with incorrect time difference, below the threshold.
			// This block should be downsampled.
			testName: "res_level1_test",
			input: []*metadata.Meta{
				createBlockMeta(9, 1, downsample.ResLevel2DownsampleRange, map[string]string{"b": "2"}, downsample.ResLevel1, []uint64{10, 11}),
			},
			expected: 0.0,
		},
	} {
		if ok := t.Run(tcase.testName, func(t *testing.T) {
			blocks := make(map[ulid.ULID]*metadata.Meta, len(tcase.input))
			for _, meta := range tcase.input {
				blocks[meta.ULID] = meta
			}
			groups, err := grouper.Groups(blocks)
			testutil.Ok(t, err)

			err = ds.ProgressCalculate(context.Background(), groups)
			testutil.Ok(t, err)
			metrics := ds.DownsampleProgressMetrics
			testutil.Equals(t, tcase.expected, promtestutil.ToFloat64(metrics.NumberOfBlocksDownsampled))
		}); !ok {
			return
		}
	}
}

func TestNoMarkFilterAtomic(t *testing.T) {
	if testing.
		Short() {
		t.Skip("too slow for testing.Short")
	}

	t.Parallel()

	ctx := context.TODO()
	logger := log.NewLogfmtLogger(io.Discard)

	m := extprom.NewTxGaugeVec(nil, prometheus.GaugeOpts{}, []string{"state"})

	blocksNum := 200
	bkt := objstore.NewInMemBucket()

	metas := make(map[ulid.ULID]*metadata.Meta, blocksNum)

	noMarkCounter := promauto.NewCounter(prometheus.CounterOpts{
		Name: "coolcounter",
	})

	for i := range blocksNum {
		var meta metadata.Meta
		meta.Version = 1
		meta.ULID = ulid.MustNew(uint64(i), nil)
		metas[meta.ULID] = &meta

		var buf bytes.Buffer
		testutil.Ok(t, json.NewEncoder(&buf).Encode(&meta))
		testutil.Ok(t, bkt.Upload(ctx, path.Join(meta.ULID.String(), metadata.MetaFilename), &buf))
		if i%2 == 0 {
			testutil.Ok(
				t,
				block.MarkForNoCompact(ctx, logger, bkt, meta.ULID, metadata.NoCompactReason("test"), "nodetails", noMarkCounter),
			)
		}
	}

	slowBucket := objstore.WithNoopInstr(objstore.WithDelay(bkt, time.Millisecond*200))
	f := NewGatherNoCompactionMarkFilter(logger, slowBucket, 10)

	ctx, cancel := context.WithCancel(ctx)

	g := &run.Group{}

	// Fill the map initially.
	testutil.Ok(t, f.Filter(ctx, metas, m, nil))
	testutil.Assert(t, len(f.NoCompactMarkedBlocks()) > 0, "expected to always have not compacted blocks")

	g.Add(func() error {
		for {
			if ctx.Err() != nil {
				return nil
			}
			if err := f.Filter(ctx, metas, m, nil); err != nil && !errors.Is(err, context.Canceled) {
				testutil.Ok(t, err)
			}
		}
	}, func(err error) {
		cancel()
	})

	g.Add(func() error {
		for {
			if ctx.Err() != nil {
				return nil
			}

			if len(f.NoCompactMarkedBlocks()) == 0 {
				return fmt.Errorf("expected to always have not compacted blocks")
			}
		}
	}, func(err error) {
		cancel()
	})

	time.AfterFunc(10*time.Second, func() {
		cancel()
	})
	testutil.Ok(t, g.Run())
}

func TestGarbageCollect_FilterRace(t *testing.T) {
	if testing.
		Short() {
		t.Skip("too slow for testing.Short")
	}

	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(timeoutCancel)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	bkt := objstore.NewInMemBucket()

	var metaParent metadata.Meta
	metaParent.Version = 1
	metaParent.ULID = ulid.MustNew(uint64(0), nil)

	children := []ulid.ULID{
		ulid.MustNew(uint64(1), nil), ulid.MustNew(uint64(2), nil), ulid.MustNew(uint64(3), nil),
	}
	metaParent.Compaction.Sources = children

	var buf bytes.Buffer
	testutil.Ok(t, json.NewEncoder(&buf).Encode(&metaParent))
	testutil.Ok(t, bkt.Upload(ctx, path.Join(metaParent.ULID.String(), metadata.MetaFilename), &buf))

	createBlocks := func() {
		for _, ch := range children {
			var metaChild metadata.Meta
			metaChild.Version = 1
			metaChild.ULID = ch

			var buf bytes.Buffer
			testutil.Ok(t, json.NewEncoder(&buf).Encode(&metaChild))
			testutil.Ok(t, bkt.Upload(ctx, path.Join(metaChild.ULID.String(), metadata.MetaFilename), &buf))
		}
	}

	reg := prometheus.NewRegistry()

	baseFetcher, err := block.NewBaseFetcher(
		log.NewNopLogger(),
		10,
		objstore.WithNoopInstr(bkt),
		block.NewConcurrentLister(log.NewNopLogger(), objstore.WithNoopInstr(bkt)),
		t.TempDir(),
		reg,
	)
	testutil.Ok(t, err)

	df := block.NewIgnoreDeletionMarkFilter(log.NewNopLogger(), objstore.WithNoopInstr(bkt), 0*time.Second, 1)

	duplicateFilter := block.NewDeduplicateFilter(5)
	mf := baseFetcher.NewMetaFetcher(reg, []block.MetadataFilter{df, duplicateFilter})

	garbageCollection := promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "test_gc_counter",
	})

	syncer, err := NewMetaSyncer(log.NewNopLogger(), reg, bkt, mf, duplicateFilter, df, promauto.With(prometheus.NewRegistry()).NewCounter(prometheus.CounterOpts{
		Name: "test_meta_syncer_syncs",
	}), garbageCollection, 5*time.Minute)
	testutil.Ok(t, err)

	blocksCleanedMetric := promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "test_block_cleaned",
	})
	blocksCleaner := NewBlocksCleaner(log.NewNopLogger(), objstore.WithNoopInstr(bkt), df, 0*time.Second, blocksCleanedMetric, promauto.With(reg).NewCounter(prometheus.CounterOpts{
		Name: "test_block_cleaner_errors",
	}))

	for timeoutCtx.Err() == nil {
		t.Log("doing iteration")

		testutil.Equals(t, float64(0.0), promtestutil.ToFloat64(garbageCollection))

		createBlocks()
		for _, ch := range children {
			testutil.Ok(t, block.MarkForDeletion(context.Background(), log.NewNopLogger(), objstore.WithNoopInstr(bkt), ch, "foo", promauto.With(prometheus.NewRegistry()).NewCounter(
				prometheus.CounterOpts{Name: "test_block_marked_for_deletion"},
			)))
		}
		testutil.Ok(t, syncer.SyncMetas(context.Background()))

		startWg := &sync.WaitGroup{}
		startWg.Add(1)

		wg := &sync.WaitGroup{}
		wg.Add(2)

		go func() {
			defer wg.Done()
			startWg.Wait()
			r := rand.Uint32N(20)
			time.Sleep(time.Duration(r) * time.Millisecond)
			deleted, err := blocksCleaner.DeleteMarkedBlocks(context.Background())
			testutil.Ok(t, err)
			testutil.Ok(t, syncer.GarbageCollect(context.Background(), deleted))
		}()

		go func() {
			defer wg.Done()
			startWg.Wait()
			for range 100 {
				testutil.Ok(t, syncer.SyncMetas(context.Background()))
			}
		}()

		startWg.Done()
		wg.Wait()
	}
}

func TestBlocksCleanerCancellationWhileEnqueuing(t *testing.T) {
	bkt := objstore.WithNoopInstr(objstore.NewInMemBucket())
	deletionMarkFilter := block.NewIgnoreDeletionMarkFilter(log.NewNopLogger(), bkt, 0, 1)
	deletionMarkCount := 2*deleteMarkedBlocksConcurrency + 1
	metas := make(map[ulid.ULID]*metadata.Meta, deletionMarkCount)

	for i := range deletionMarkCount {
		id := ulid.MustNew(uint64(i+1), bytes.NewReader(make([]byte, 10)))
		metas[id] = &metadata.Meta{}

		var buf bytes.Buffer
		testutil.Ok(t, json.NewEncoder(&buf).Encode(&metadata.DeletionMark{
			ID:           id,
			DeletionTime: 0,
			Version:      1,
		}))
		testutil.Ok(t, bkt.Upload(context.Background(), path.Join(id.String(), metadata.DeletionMarkFilename), &buf))
	}

	synced := promauto.With(nil).NewGaugeVec(prometheus.GaugeOpts{Name: "test_blocks_cleaner_synced"}, []string{"state"})
	testutil.Ok(t, deletionMarkFilter.Filter(context.Background(), metas, synced, nil))

	cleaner := NewBlocksCleaner(
		log.NewNopLogger(),
		bkt,
		deletionMarkFilter,
		0,
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_blocks_cleaner_cleaned"}),
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_blocks_cleaner_failures"}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() {
		_, err := cleaner.DeleteMarkedBlocks(ctx)
		done <- err
	}()

	select {
	case err := <-done:
		testutil.NotOk(t, err)
		testutil.Assert(t, errors.Is(err, context.Canceled), "expected context cancellation, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("DeleteMarkedBlocks blocked after cancellation")
	}
}

func TestCompactExtensions(t *testing.T) {
	t.Parallel()

	logger := log.NewNopLogger()
	reg := prometheus.NewRegistry()

	var bkt objstore.Bucket
	temp := promauto.With(reg).NewCounter(prometheus.CounterOpts{Name: "test_metric_for_group", Help: "this is a test metric for compact extensions"})
	grouper := NewDefaultGrouper(logger, bkt, false, false, reg, temp, temp, temp, "", 1, 1)

	for _, tcase := range []struct {
		name          string
		blocks        map[ulid.ULID]*metadata.Meta
		outExtensions map[string]any
	}{
		{
			outExtensions: make(map[string]any),
			name:          "group with different extensions",
			blocks: map[ulid.ULID]*metadata.Meta{
				ulid.MustNew(1, nil): {
					BlockMeta: tsdb.BlockMeta{
						ULID: ulid.MustNew(1, nil),
					},
					Thanos: metadata.Thanos{
						Extensions: map[string]any{},
					},
				},
				ulid.MustNew(2, nil): {
					BlockMeta: tsdb.BlockMeta{
						ULID: ulid.MustNew(2, nil),
					},
					Thanos: metadata.Thanos{
						Extensions: map[string]any{"foo": "bar"},
					},
				},
			},
		},
		{
			outExtensions: map[string]any{"foo": "bar"},
			name:          "group with same extensions",
			blocks: map[ulid.ULID]*metadata.Meta{
				ulid.MustNew(1, nil): {
					BlockMeta: tsdb.BlockMeta{
						ULID: ulid.MustNew(1, nil),
					},
					Thanos: metadata.Thanos{
						Extensions: map[string]any{"foo": "bar"},
					},
				},
				ulid.MustNew(2, nil): {
					BlockMeta: tsdb.BlockMeta{
						ULID: ulid.MustNew(2, nil),
					},
					Thanos: metadata.Thanos{
						Extensions: map[string]any{"foo": "bar"},
					},
				},
			},
		},
	} {
		t.Run(tcase.name, func(t *testing.T) {
			groups, err := grouper.Groups(tcase.blocks)
			testutil.Ok(t, err)

			for _, g := range groups {
				ext := g.Extensions()
				testutil.Equals(t, tcase.outExtensions, ext)
			}
			testutil.Assert(t, len(groups) > 0)
		})
	}
}

func TestCompactor_XOR2(t *testing.T) {
	t.Parallel()

	type sampleSpec struct {
		st, t int64
		v     float64
	}
	createBlock := func(t *testing.T, root string, floatEnc chunkenc.Encoding, enableST bool, samples []sampleSpec) string {
		t.Helper()
		headDir := t.TempDir()
		headOpts := tsdb.DefaultHeadOptions()
		headOpts.ChunkDirRoot = headDir
		headOpts.ChunkRange = 30000
		headOpts.FloatChunkEncoding.Store(uint32(floatEnc))
		headOpts.EnableSTStorage.Store(enableST)
		h, err := tsdb.NewHead(nil, nil, nil, nil, headOpts, nil)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, h.Close()) }()

		app := h.AppenderV2(t.Context())
		lset := labels.FromStrings("__name__", "xor2_compact_metric")
		for _, s := range samples {
			_, err = app.Append(0, lset, s.st, s.t, s.v, nil, nil, storage.AOptions{})
			testutil.Ok(t, err)
		}
		testutil.Ok(t, app.Commit())

		id := storetestutil.CreateBlockFromHead(t, root, h)
		return filepath.Join(root, id.String())
	}

	readEncodingsAndSamples := func(t *testing.T, blockDir string) ([]chunkenc.Encoding, []sampleSpec) {
		t.Helper()
		b, err := tsdb.OpenBlock(logutil.GoKitLogToSlog(log.NewNopLogger()), blockDir, downsample.NewPool(), nil)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, b.Close()) }()

		cq, err := tsdb.NewBlockChunkQuerier(b, 0, 100000)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, cq.Close()) }()

		ss := cq.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", "xor2_compact_metric"))
		var encs []chunkenc.Encoding
		var got []sampleSpec
		for ss.Next() {
			chksIt := ss.At().Iterator(nil)
			for chksIt.Next() {
				c := chksIt.At()
				encs = append(encs, c.Chunk.Encoding())
				it := c.Chunk.Iterator(nil)
				for it.Next() != chunkenc.ValNone {
					ts, v := it.At()
					got = append(got, sampleSpec{st: it.AtST(), t: ts, v: v})
				}
				testutil.Ok(t, it.Err())
			}
			testutil.Ok(t, chksIt.Err())
		}
		testutil.Ok(t, ss.Err())
		return encs, got
	}

	t.Run("horizontal_preserves_xor2_verbatim", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		b1 := createBlock(t, dir, chunkenc.EncXOR2, true, []sampleSpec{{st: 100, t: 1000, v: 1}, {st: 100, t: 2000, v: 2}})
		b2 := createBlock(t, dir, chunkenc.EncXOR2, true, []sampleSpec{{st: 200, t: 5000, v: 5}, {st: 200, t: 6000, v: 6}})

		comp, err := tsdb.NewLeveledCompactor(t.Context(), nil, logutil.GoKitLogToSlog(log.NewNopLogger()), []int64{10000}, downsample.NewPool(), nil)
		testutil.Ok(t, err)
		outDir := t.TempDir()
		ids, err := comp.Compact(outDir, []string{b1, b2}, nil)
		testutil.Ok(t, err)
		testutil.Equals(t, 1, len(ids))

		encs, got := readEncodingsAndSamples(t, filepath.Join(outDir, ids[0].String()))
		testutil.Equals(t, []chunkenc.Encoding{chunkenc.EncXOR2, chunkenc.EncXOR2}, encs)
		testutil.Equals(t, []sampleSpec{
			{st: 100, t: 1000, v: 1},
			{st: 100, t: 2000, v: 2},
			{st: 200, t: 5000, v: 5},
			{st: 200, t: 6000, v: 6},
		}, got)
	})

	t.Run("horizontal_preserves_xor_under_xor2_merger", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		b1 := createBlock(t, dir, chunkenc.EncXOR, false, []sampleSpec{{t: 1000, v: 1}, {t: 2000, v: 2}})
		b2 := createBlock(t, dir, chunkenc.EncXOR, false, []sampleSpec{{t: 5000, v: 5}, {t: 6000, v: 6}})

		mergeFunc := storage.NewCompactingChunkSeriesMergerWithFloatEncoding(storage.ChainedSeriesMerge, func() chunkenc.Encoding {
			return chunkenc.EncXOR2
		})
		comp, err := tsdb.NewLeveledCompactor(t.Context(), nil, logutil.GoKitLogToSlog(log.NewNopLogger()), []int64{10000}, downsample.NewPool(), mergeFunc)
		testutil.Ok(t, err)
		outDir := t.TempDir()
		ids, err := comp.Compact(outDir, []string{b1, b2}, nil)
		testutil.Ok(t, err)
		testutil.Equals(t, 1, len(ids))

		encs, got := readEncodingsAndSamples(t, filepath.Join(outDir, ids[0].String()))
		testutil.Equals(t, []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR}, encs)
		testutil.Equals(t, []sampleSpec{
			{t: 1000, v: 1},
			{t: 2000, v: 2},
			{t: 5000, v: 5},
			{t: 6000, v: 6},
		}, got)
	})

	for _, tc := range []struct {
		name          string
		floatEncoding chunkenc.Encoding
		penalty       bool
		inputEnc      chunkenc.Encoding
		enableST      bool
		b1, b2        []sampleSpec
		wantEnc       chunkenc.Encoding
		want          []sampleSpec
	}{
		{
			name:          "vertical_default_xor_downgrades_st0_xor2",
			floatEncoding: chunkenc.EncXOR,
			inputEnc:      chunkenc.EncXOR2,
			b1:            []sampleSpec{{t: 1000, v: 1}, {t: 3000, v: 3}},
			b2:            []sampleSpec{{t: 2000, v: 2}, {t: 4000, v: 4}},
			wantEnc:       chunkenc.EncXOR,
			want:          []sampleSpec{{t: 1000, v: 1}, {t: 2000, v: 2}, {t: 3000, v: 3}, {t: 4000, v: 4}},
		},
		{
			name:          "vertical_default_xor2_rewrites_xor_to_xor2",
			floatEncoding: chunkenc.EncXOR2,
			inputEnc:      chunkenc.EncXOR,
			b1:            []sampleSpec{{t: 1000, v: 1}, {t: 3000, v: 3}},
			b2:            []sampleSpec{{t: 2000, v: 2}, {t: 4000, v: 4}},
			wantEnc:       chunkenc.EncXOR2,
			want:          []sampleSpec{{t: 1000, v: 1}, {t: 2000, v: 2}, {t: 3000, v: 3}, {t: 4000, v: 4}},
		},
		{
			name:          "vertical_default_xor_preserves_nonzero_st_as_xor2",
			floatEncoding: chunkenc.EncXOR,
			inputEnc:      chunkenc.EncXOR2,
			enableST:      true,
			b1:            []sampleSpec{{st: 50, t: 1000, v: 1}, {st: 50, t: 3000, v: 3}},
			b2:            []sampleSpec{{st: 50, t: 2000, v: 2}, {st: 50, t: 4000, v: 4}},
			wantEnc:       chunkenc.EncXOR2,
			want: []sampleSpec{
				{st: 50, t: 1000, v: 1},
				{st: 50, t: 2000, v: 2},
				{st: 50, t: 3000, v: 3},
				{st: 50, t: 4000, v: 4},
			},
		},
		{
			name:          "vertical_penalty_xor2_rewrites_xor_to_xor2",
			floatEncoding: chunkenc.EncXOR2,
			penalty:       true,
			inputEnc:      chunkenc.EncXOR,
			b1:            []sampleSpec{{t: 1000, v: 1}, {t: 7000, v: 7}},
			b2:            []sampleSpec{{t: 2000, v: 2}, {t: 20000, v: 20}},
			wantEnc:       chunkenc.EncXOR2,
			want:          []sampleSpec{{t: 1000, v: 1}, {t: 7000, v: 7}, {t: 20000, v: 20}},
		},
		{
			name:          "vertical_penalty_xor_downgrades_st0_xor2",
			floatEncoding: chunkenc.EncXOR,
			penalty:       true,
			inputEnc:      chunkenc.EncXOR2,
			b1:            []sampleSpec{{t: 1000, v: 1}, {t: 7000, v: 7}},
			b2:            []sampleSpec{{t: 2000, v: 2}, {t: 20000, v: 20}},
			wantEnc:       chunkenc.EncXOR,
			want:          []sampleSpec{{t: 1000, v: 1}, {t: 7000, v: 7}, {t: 20000, v: 20}},
		},
		{
			name:          "vertical_penalty_xor_preserves_nonzero_st_as_xor2",
			floatEncoding: chunkenc.EncXOR,
			penalty:       true,
			inputEnc:      chunkenc.EncXOR2,
			enableST:      true,
			b1:            []sampleSpec{{st: 50, t: 1000, v: 1}, {st: 50, t: 7000, v: 7}},
			b2:            []sampleSpec{{st: 50, t: 2000, v: 2}, {st: 50, t: 20000, v: 20}},
			wantEnc:       chunkenc.EncXOR2,
			want: []sampleSpec{
				{st: 50, t: 1000, v: 1},
				{st: 50, t: 7000, v: 7},
				{st: 50, t: 20000, v: 20},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			b1 := createBlock(t, dir, tc.inputEnc, tc.enableST, tc.b1)
			b2 := createBlock(t, dir, tc.inputEnc, tc.enableST, tc.b2)

			var mergeFunc storage.VerticalChunkSeriesMergeFunc
			if tc.penalty {
				mergeFunc = dedup.NewChunkSeriesMergerWithFloatEncoding(tc.floatEncoding)
			} else {
				mergeFunc = storage.NewCompactingChunkSeriesMergerWithFloatEncoding(storage.ChainedSeriesMerge, func() chunkenc.Encoding {
					return tc.floatEncoding
				})
			}

			comp, err := tsdb.NewLeveledCompactor(t.Context(), nil, logutil.GoKitLogToSlog(log.NewNopLogger()), []int64{30000}, downsample.NewPool(), mergeFunc)
			testutil.Ok(t, err)
			outDir := t.TempDir()
			ids, err := comp.Compact(outDir, []string{b1, b2}, nil)
			testutil.Ok(t, err)
			testutil.Equals(t, 1, len(ids))

			encs, got := readEncodingsAndSamples(t, filepath.Join(outDir, ids[0].String()))
			testutil.Equals(t, []chunkenc.Encoding{tc.wantEnc}, encs)
			testutil.Equals(t, tc.want, got)
		})
	}
}

type blockingLister struct {
	inner     block.Lister
	mu        sync.Mutex
	calls     int
	enteredCh chan struct{}
	releaseCh chan struct{}
}

func (l *blockingLister) GetActiveAndPartialBlockIDs(ctx context.Context, activeBlocks chan<- block.ActiveBlockFetchData) (map[ulid.ULID]bool, error) {
	l.mu.Lock()
	l.calls++
	callNum := l.calls
	l.mu.Unlock()

	partial, err := l.inner.GetActiveAndPartialBlockIDs(ctx, activeBlocks)
	if callNum == 1 {
		close(l.enteredCh)
		select {
		case <-l.releaseCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return partial, err
}

func uploadTestMeta(t *testing.T, ctx context.Context, bkt objstore.Bucket, m *metadata.Meta) {
	t.Helper()
	var buf bytes.Buffer
	testutil.Ok(t, json.NewEncoder(&buf).Encode(m))
	testutil.Ok(t, bkt.Upload(ctx, path.Join(m.ULID.String(), metadata.MetaFilename), &buf))
}

func TestSyncer_SyncMetas_DoesNotReturnStaleInFlightSync(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	bkt := objstore.NewInMemBucket()
	insBkt := objstore.WithNoopInstr(bkt)

	srcA := ulid.MustNew(1, nil)
	srcB := ulid.MustNew(2, nil)
	replacement := ulid.MustNew(3, nil)

	for _, id := range []ulid.ULID{srcA, srcB} {
		uploadTestMeta(t, ctx, bkt, &metadata.Meta{
			BlockMeta: tsdb.BlockMeta{
				ULID:    id,
				Version: metadata.TSDBVersion1,
				Compaction: tsdb.BlockMetaCompaction{
					Level:   1,
					Sources: []ulid.ULID{id},
				},
			},
		})
	}

	lister := &blockingLister{
		inner:     block.NewConcurrentLister(log.NewNopLogger(), insBkt),
		enteredCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}

	baseFetcher, err := block.NewBaseFetcher(log.NewNopLogger(), 4, insBkt, lister, t.TempDir(), nil)
	testutil.Ok(t, err)

	// Match compactor's deleteDelay/2 (e.g. 24h for 48h delete-delay): recently marked blocks stay in metas
	// until DeduplicateFilter sees their replacement block.
	ignoreDelFilter := block.NewIgnoreDeletionMarkFilter(log.NewNopLogger(), insBkt, 24*time.Hour, 4)
	dupFilter := block.NewDeduplicateFilter(4)
	mf := baseFetcher.NewMetaFetcher(nil, []block.MetadataFilter{ignoreDelFilter, dupFilter})

	syncer, err := NewMetaSyncer(
		log.NewNopLogger(),
		nil,
		bkt,
		mf,
		dupFilter,
		ignoreDelFilter,
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_marked_del"}),
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_gc"}),
		time.Minute,
	)
	testutil.Ok(t, err)

	// Start a background SyncMetasCoalesced (e.g. progress calculator) that lists [srcA, srcB] and then blocks.
	bgDone := make(chan error, 1)
	go func() {
		bgDone <- syncer.SyncMetasCoalesced(ctx)
	}()

	<-lister.enteredCh

	// While the background sync is in-flight, compaction uploads replacement and marks both inputs for deletion.
	uploadTestMeta(t, ctx, bkt, &metadata.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    replacement,
			Version: metadata.TSDBVersion1,
			Compaction: tsdb.BlockMetaCompaction{
				Level:   2,
				Sources: []ulid.ULID{srcA, srcB},
			},
		},
		Thanos: metadata.Thanos{Source: metadata.CompactorSource},
	})
	for _, id := range []ulid.ULID{srcA, srcB} {
		testutil.Ok(t, block.MarkForDeletion(ctx, log.NewNopLogger(), insBkt, id, "source of compacted block", promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_mark"})))
	}

	// Compactor now calls SyncMetas after uploading replacement and marking inputs.
	mainDone := make(chan error, 1)
	go func() {
		mainDone <- syncer.SyncMetas(ctx)
	}()

	// Let the main goroutine enter SyncMetas before unblocking the stale background sync.
	time.Sleep(50 * time.Millisecond)
	close(lister.releaseCh)

	testutil.Ok(t, <-bgDone)
	testutil.Ok(t, <-mainDone)

	metas := syncer.Metas()
	_, hasReplacement := metas[replacement]
	_, hasSrcA := metas[srcA]
	_, hasSrcB := metas[srcB]
	testutil.Assert(t, hasReplacement, "expected replacement block %s in synced metas, got %v", replacement, metas)
	testutil.Assert(t, !hasSrcA && !hasSrcB, "expected compacted source blocks to be deduplicated out of metas, got %v", metas)
}

func TestSyncer_SyncMetas_DoesNotReuseStaleBaseFetcherFlight(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	bkt := objstore.NewInMemBucket()
	insBkt := objstore.WithNoopInstr(bkt)

	srcA := ulid.MustNew(11, nil)
	srcB := ulid.MustNew(12, nil)
	replacement := ulid.MustNew(13, nil)

	for _, id := range []ulid.ULID{srcA, srcB} {
		uploadTestMeta(t, ctx, bkt, &metadata.Meta{
			BlockMeta: tsdb.BlockMeta{
				ULID:    id,
				Version: metadata.TSDBVersion1,
				Compaction: tsdb.BlockMetaCompaction{
					Level:   1,
					Sources: []ulid.ULID{id},
				},
			},
		})
	}

	lister := &blockingLister{
		inner:     block.NewConcurrentLister(log.NewNopLogger(), insBkt),
		enteredCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}

	baseFetcher, err := block.NewBaseFetcher(log.NewNopLogger(), 4, insBkt, lister, t.TempDir(), nil)
	testutil.Ok(t, err)

	// Separate MetaFetcher sharing baseFetcher, mirroring globalBucketUI in cmd/thanos/compact.go.
	globalUIFetcher := baseFetcher.NewMetaFetcher(nil, nil, "component", "globalBucketUI")

	ignoreDelFilter := block.NewIgnoreDeletionMarkFilter(log.NewNopLogger(), insBkt, 24*time.Hour, 4)
	dupFilter := block.NewDeduplicateFilter(4)
	compactorFetcher := baseFetcher.NewMetaFetcher(nil, []block.MetadataFilter{ignoreDelFilter, dupFilter})

	syncer, err := NewMetaSyncer(
		log.NewNopLogger(),
		nil,
		bkt,
		compactorFetcher,
		dupFilter,
		ignoreDelFilter,
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_marked_del_ui"}),
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_gc_ui"}),
		time.Minute,
	)
	testutil.Ok(t, err)

	// Start a background globalBucketUI fetch that lists [srcA, srcB] and then blocks.
	uiDone := make(chan error, 1)
	go func() {
		_, _, err := globalUIFetcher.Fetch(ctx)
		uiDone <- err
	}()

	<-lister.enteredCh

	// While globalBucketUI fetch is in-flight, compaction uploads replacement and marks both inputs for deletion.
	uploadTestMeta(t, ctx, bkt, &metadata.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    replacement,
			Version: metadata.TSDBVersion1,
			Compaction: tsdb.BlockMetaCompaction{
				Level:   2,
				Sources: []ulid.ULID{srcA, srcB},
			},
		},
		Thanos: metadata.Thanos{Source: metadata.CompactorSource},
	})
	for _, id := range []ulid.ULID{srcA, srcB} {
		testutil.Ok(t, block.MarkForDeletion(ctx, log.NewNopLogger(), insBkt, id, "source of compacted block", promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_mark_ui"})))
	}

	// Compactor now calls SyncMetas after uploading replacement and marking inputs.
	mainDone := make(chan error, 1)
	go func() {
		mainDone <- syncer.SyncMetas(ctx)
	}()

	time.Sleep(50 * time.Millisecond)
	close(lister.releaseCh)

	testutil.Ok(t, <-uiDone)
	testutil.Ok(t, <-mainDone)

	metas := syncer.Metas()
	_, hasReplacement := metas[replacement]
	_, hasSrcA := metas[srcA]
	_, hasSrcB := metas[srcB]
	testutil.Assert(t, hasReplacement, "expected replacement block %s in synced metas, got %v", replacement, metas)
	testutil.Assert(t, !hasSrcA && !hasSrcB, "expected compacted source blocks to be deduplicated out of metas, got %v", metas)
}

func TestSyncer_SyncMetasCoalesced_JoinsInFlightSync(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	bkt := objstore.NewInMemBucket()
	insBkt := objstore.WithNoopInstr(bkt)

	srcA := ulid.MustNew(21, nil)
	uploadTestMeta(t, ctx, bkt, &metadata.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    srcA,
			Version: metadata.TSDBVersion1,
		},
	})

	lister := &blockingLister{
		inner:     block.NewConcurrentLister(log.NewNopLogger(), insBkt),
		enteredCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}

	baseFetcher, err := block.NewBaseFetcher(log.NewNopLogger(), 4, insBkt, lister, t.TempDir(), nil)
	testutil.Ok(t, err)

	ignoreDelFilter := block.NewIgnoreDeletionMarkFilter(log.NewNopLogger(), insBkt, 24*time.Hour, 4)
	dupFilter := block.NewDeduplicateFilter(4)
	mf := baseFetcher.NewMetaFetcher(nil, []block.MetadataFilter{ignoreDelFilter, dupFilter})

	syncer, err := NewMetaSyncer(
		log.NewNopLogger(),
		nil,
		bkt,
		mf,
		dupFilter,
		ignoreDelFilter,
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_marked_del_coalesce"}),
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_gc_coalesce"}),
		time.Minute,
	)
	testutil.Ok(t, err)

	mainDone := make(chan error, 1)
	go func() {
		mainDone <- syncer.SyncMetas(ctx)
	}()

	<-lister.enteredCh

	// A read-only background caller arriving during an active SyncMetas joins it without triggering a second listing.
	bgDone := make(chan error, 1)
	go func() {
		bgDone <- syncer.SyncMetasCoalesced(ctx)
	}()

	time.Sleep(50 * time.Millisecond)
	close(lister.releaseCh)

	testutil.Ok(t, <-mainDone)
	testutil.Ok(t, <-bgDone)

	lister.mu.Lock()
	calls := lister.calls
	lister.mu.Unlock()
	testutil.Equals(t, 1, calls)
}

func TestSyncer_SyncMetas_ContextCanceledWhileWaiting(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	bkt := objstore.NewInMemBucket()
	insBkt := objstore.WithNoopInstr(bkt)

	uploadTestMeta(t, ctx, bkt, &metadata.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    ulid.MustNew(31, nil),
			Version: metadata.TSDBVersion1,
		},
	})

	lister := &blockingLister{
		inner:     block.NewConcurrentLister(log.NewNopLogger(), insBkt),
		enteredCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}

	baseFetcher, err := block.NewBaseFetcher(log.NewNopLogger(), 4, insBkt, lister, t.TempDir(), nil)
	testutil.Ok(t, err)

	ignoreDelFilter := block.NewIgnoreDeletionMarkFilter(log.NewNopLogger(), insBkt, 24*time.Hour, 4)
	dupFilter := block.NewDeduplicateFilter(4)
	mf := baseFetcher.NewMetaFetcher(nil, []block.MetadataFilter{ignoreDelFilter, dupFilter})

	syncer, err := NewMetaSyncer(
		log.NewNopLogger(),
		nil,
		bkt,
		mf,
		dupFilter,
		ignoreDelFilter,
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_marked_del_cancel"}),
		promauto.With(nil).NewCounter(prometheus.CounterOpts{Name: "test_gc_cancel"}),
		time.Minute,
	)
	testutil.Ok(t, err)

	bgDone := make(chan error, 1)
	go func() {
		bgDone <- syncer.SyncMetasCoalesced(ctx)
	}()

	<-lister.enteredCh

	waitCtx, cancel := context.WithCancel(ctx)
	mainDone := make(chan error, 1)
	go func() {
		mainDone <- syncer.SyncMetas(waitCtx)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-mainDone:
		testutil.NotOk(t, err)
		testutil.Assert(t, errors.Is(err, context.Canceled), "expected context.Canceled, got %v", err)
	case <-time.After(time.Second):
		t.Fatal("SyncMetas did not return after context cancellation")
	}

	close(lister.releaseCh)
	testutil.Ok(t, <-bgDone)

	lister.mu.Lock()
	calls := lister.calls
	lister.mu.Unlock()
	testutil.Equals(t, 1, calls)
}
