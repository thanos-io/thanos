// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// dedupSetQuerier returns the replicas deduplicated the way querier.selectFn
// does after the store responded.
type dedupSetQuerier struct {
	storage.Querier
	series []storepb.Series
}

func (q *dedupSetQuerier) Select(_ context.Context, _ bool, hints *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	set := NewPromSeriesSet(dedup.NewOverlapSplit(newStoreSeriesSet(q.series)), hints.Start, hints.End, aggrsFromFunc(hints.Func), nil)
	return dedup.NewSeriesSet(set, hints.Func, dedup.AlgorithmPenalty)
}

func (q *dedupSetQuerier) Close() error { return nil }

// floatHistogramChunk encodes one counter float histogram per (minute, count).
func floatHistogramChunk(t *testing.T, samples [][2]int64) *storepb.Chunk {
	c := chunkenc.NewFloatHistogramChunk()
	var app chunkenc.Appender
	app, err := c.Appender()
	require.NoError(t, err)
	for _, s := range samples {
		fh := &histogram.FloatHistogram{
			Count:           float64(s[1]),
			Sum:             float64(s[1]),
			PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}},
			PositiveBuckets: []float64{float64(s[1])},
		}
		newChunk, _, newApp, err := app.AppendFloatHistogram(nil, 0, int64(s[0])*time.Minute.Milliseconds(), fh, false)
		require.NoError(t, err)
		require.Nil(t, newChunk, "samples must fit one chunk")
		app = newApp
	}
	return &storepb.Chunk{Type: storepb.Chunk_FLOAT_HISTOGRAM, Data: c.Bytes()}
}

// Penalty dedup of two replicas picks counts 10, 20, 150, 160, 170 and then
// replica A's 120, which sits in the same chunk as A's earlier samples.
func TestDedupNativeHistogramResetsOnReplicaSwitch(t *testing.T) {
	replicaA := [][2]int64{{5, 10}, {10, 20}, {45, 90}, {60, 120}}
	replicaB := [][2]int64{{5, 110}, {25, 150}, {30, 160}, {35, 170}}
	lset := labels.FromStrings("__name__", "h")

	for _, tc := range []struct {
		name  string
		chunk func(*storepb.Chunk) storepb.AggrChunk
		want  float64
	}{
		{
			// Downsampled counter aggregates are cumulative per replica, so B's
			// higher values are an offset; the drop back to A is not a reset.
			name:  "downsampled",
			chunk: func(c *storepb.Chunk) storepb.AggrChunk { return storepb.AggrChunk{Counter: c} },
			want:  0,
		},
		{
			// Raw samples taken from another replica after a switch can follow a
			// real reset, so PromQL must compare the values.
			name:  "raw",
			chunk: func(c *storepb.Chunk) storepb.AggrChunk { return storepb.AggrChunk{Raw: c} },
			want:  1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			series := make([]storepb.Series, 0, 2)
			for _, r := range [][][2]int64{replicaA, replicaB} {
				c := tc.chunk(floatHistogramChunk(t, r))
				c.MinTime = r[0][0] * time.Minute.Milliseconds()
				c.MaxTime = r[len(r)-1][0] * time.Minute.Milliseconds()
				series = append(series, storepb.Series{Labels: labelpb.ZLabelsFromPromLabels(lset), Chunks: []storepb.AggrChunk{c}})
			}

			e := promql.NewEngine(promql.EngineOpts{Timeout: time.Minute, MaxSamples: 1e6})
			q, err := e.NewInstantQuery(context.Background(), &mockedQueryable{querier: &dedupSetQuerier{series: series}}, nil, `resets(h[1h])`, time.UnixMilli(60*time.Minute.Milliseconds()))
			require.NoError(t, err)
			r := q.Exec(context.Background())
			require.NoError(t, r.Err)
			vec, err := r.Vector()
			require.NoError(t, err)
			require.Len(t, vec, 1)
			require.Equal(t, tc.want, vec[0].F)
		})
	}
}
