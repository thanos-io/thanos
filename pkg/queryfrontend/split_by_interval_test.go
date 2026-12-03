// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package queryfrontend

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/weaveworks/common/httpgrpc"

	"github.com/stretchr/testify/require"
	"github.com/thanos-io/thanos/internal/cortex/querier/queryrange"
)

func TestSplitQuery(t *testing.T) {
	for i, tc := range []struct {
		input    queryrange.Request
		expected []queryrange.Request
		interval time.Duration
	}{
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   60 * 60 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           60 * 60 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: day,
				},
			},
			interval: day,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 60 * 60 * seconds,
				End:   60 * 60 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         60 * 60 * seconds,
					End:           60 * 60 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: day,
				},
			},
			interval: day,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   60 * 60 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           60 * 60 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
			},
			interval: 3 * time.Hour,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   24 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           24 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: day,
				},
			},
			interval: day,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   3 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           3 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
			},
			interval: 3 * time.Hour,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   2 * 24 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo @ start()",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           (24 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo @ 0.000",
					SplitInterval: day,
				},
				&ThanosQueryRangeRequest{
					Start:         24 * 3600 * seconds,
					End:           2 * 24 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo @ 0.000",
					SplitInterval: day,
				},
			},
			interval: day,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   2 * 24 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo @ end()",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           (24 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo @ 172800.000",
					SplitInterval: day,
				},
				&ThanosQueryRangeRequest{
					Start:         24 * 3600 * seconds,
					End:           2 * 24 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo @ 172800.000",
					SplitInterval: day,
				},
			},
			interval: day,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 0,
				End:   2 * 3 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         0,
					End:           (3 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
				&ThanosQueryRangeRequest{
					Start:         3 * 3600 * seconds,
					End:           2 * 3 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
			},
			interval: 3 * time.Hour,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 3 * 3600 * seconds,
				End:   3 * 24 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         3 * 3600 * seconds,
					End:           (24 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: day,
				},
				&ThanosQueryRangeRequest{
					Start:         24 * 3600 * seconds,
					End:           (2 * 24 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: day,
				},
				&ThanosQueryRangeRequest{
					Start:         2 * 24 * 3600 * seconds,
					End:           3 * 24 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: day,
				},
			},
			interval: day,
		},
		{
			input: &ThanosQueryRangeRequest{
				Start: 2 * 3600 * seconds,
				End:   3 * 3 * 3600 * seconds,
				Step:  15 * seconds,
				Query: "foo",
			},
			expected: []queryrange.Request{
				&ThanosQueryRangeRequest{
					Start:         2 * 3600 * seconds,
					End:           (3 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
				&ThanosQueryRangeRequest{
					Start:         3 * 3600 * seconds,
					End:           (2 * 3 * 3600 * seconds) - (15 * seconds),
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
				&ThanosQueryRangeRequest{
					Start:         2 * 3 * 3600 * seconds,
					End:           3 * 3 * 3600 * seconds,
					Step:          15 * seconds,
					Query:         "foo",
					SplitInterval: 3 * time.Hour,
				},
			},
			interval: 3 * time.Hour,
		},
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			queries, err := splitQuery(tc.input, tc.interval, nil)
			require.NoError(t, err)
			require.Equal(t, tc.expected, queries)
		})
	}
}

func TestSplitQuery_PromQLErrorReturnsJson(t *testing.T) {
	input := &ThanosQueryRangeRequest{
		Start: 2 * 3600 * seconds,
		End:   3 * 3 * 3600 * seconds,
		Step:  15 * seconds,
		Query: "foo{",
	}
	queries, err := splitQuery(input, 1*time.Hour, nil)
	require.Error(t, err)
	require.Nil(t, queries)

	resp, ok := httpgrpc.HTTPResponseFromError(err)
	require.True(t, ok, "could not assemble httpgrpc.HTTPResponse, is not status.Status")

	require.True(t, json.Valid(resp.Body), "error message is not valid JSON: %s", resp.Body)
}

func TestSplitQuery_PrometheusRequest(t *testing.T) {
	input := &queryrange.PrometheusRequest{
		Start: 2 * 3600 * seconds,
		End:   3 * 3 * 3600 * seconds,
		Step:  15 * seconds,
		Query: "foo",
	}
	queries, err := splitQuery(input, 1*time.Hour, nil)
	require.Error(t, err)
	require.Nil(t, queries)

	resp, ok := httpgrpc.HTTPResponseFromError(err)
	require.True(t, ok, "could not assemble httpgrpc.HTTPResponse, is not status.Status")

	require.True(t, json.Valid(resp.Body), "error message is not valid JSON: %s", resp.Body)
}

// TestSplitQuery_RangeFunctionMatchesUnsplit evaluates the split requests and the original request with
// the same engine and checks that the results are the same, also for queries that use range() in a duration.
func TestSplitQuery_RangeFunctionMatchesUnsplit(t *testing.T) {
	storage := promqltest.LoadedStorage(t, `load 1m
		foo{} 0+1x4400
	`)
	engine := promqltest.NewTestEngine(t, false, 0, 100000000)

	const (
		start = 0
		end   = 2 * 24 * 3600 * seconds
		step  = 15 * 60 * seconds
	)
	eval := func(q string, s, e int64) map[int64]float64 {
		qry, err := engine.NewRangeQuery(context.Background(), storage, nil, q, time.UnixMilli(s), time.UnixMilli(e), time.Duration(step)*time.Millisecond)
		require.NoError(t, err)
		defer qry.Close()
		res := qry.Exec(context.Background())
		require.NoError(t, res.Err)
		out := map[int64]float64{}
		for _, ser := range res.Value.(promql.Matrix) {
			for _, p := range ser.Floats {
				out[p.T] = p.F
			}
		}
		return out
	}

	for _, q := range []string{
		"sum_over_time(foo[range() / 8])",
		"foo offset (range() / 4)",
		"max_over_time(foo[1h:range() / 48])",
	} {
		t.Run(q, func(t *testing.T) {
			want := eval(q, start, end)
			require.NotEmpty(t, want)

			queries, err := splitQuery(&ThanosQueryRangeRequest{Start: start, End: end, Step: step, Query: q}, day, nil)
			require.NoError(t, err)
			require.Greater(t, len(queries), 1)

			got := map[int64]float64{}
			for _, r := range queries {
				for ts, v := range eval(r.GetQuery(), r.GetStart(), r.GetEnd()) {
					got[ts] = v
				}
			}
			require.Equal(t, want, got)
		})
	}
}
