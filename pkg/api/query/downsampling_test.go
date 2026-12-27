// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package v1

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	baseAPI "github.com/thanos-io/thanos/pkg/api"
	"github.com/thanos-io/thanos/pkg/api/query/querypb"
	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/gate"
	"github.com/thanos-io/thanos/pkg/query"
	"github.com/thanos-io/thanos/pkg/store"
)

func TestParseDownsamplingAutoIntent(t *testing.T) {
	for _, tc := range []struct {
		name           string
		value          string
		autoDefault    bool
		wantResolution int64
		wantAllow      bool
		wantError      bool
	}{
		{name: "default raw"},
		{name: "default auto", autoDefault: true, wantResolution: 60000, wantAllow: true},
		{name: "explicit auto", value: "auto", wantResolution: 60000, wantAllow: true},
		{name: "explicit auto with default", value: "auto", autoDefault: true, wantResolution: 60000, wantAllow: true},
		{name: "explicit raw", value: "0s", autoDefault: true},
		{name: "explicit zero", value: "0", autoDefault: true},
		{name: "explicit 5m", value: "5m", autoDefault: true, wantResolution: 300000},
		{name: "negative", value: "-1m", autoDefault: true, wantError: true},
		{name: "invalid", value: "invalid", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &QueryAPI{enableAutodownsampling: tc.autoDefault}
			r := httptest.NewRequest(http.MethodGet, "/?max_source_resolution="+url.QueryEscape(tc.value), nil)
			resolution, allow, err := api.parseDownsamplingParamMillis(r, time.Minute)
			testutil.Equals(t, tc.wantError, err != nil)
			testutil.Equals(t, tc.wantResolution, resolution)
			testutil.Equals(t, tc.wantAllow, allow)
		})
	}
}

// Execute real PromQL queries and inspect the Store API request, rather than
// only checking the parsed HTTP parameter or QueryableCreator arguments.
func TestHTTPQueryDownsamplingStoreRequests(t *testing.T) {
	for _, engine := range []PromqlEngineType{PromqlEnginePrometheus, PromqlEngineThanos} {
		for _, rangeQuery := range []bool{false, true} {
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				for _, tc := range []struct {
					name           string
					value          string
					autoDefault    bool
					instantDefault time.Duration
					wantResolution int64
					wantAllow      bool
				}{
					{name: "default raw"},
					{name: "explicit auto", value: "auto", wantAllow: true},
					{name: "default auto", autoDefault: true, wantAllow: true},
					{name: "instant auto preference", value: "auto", instantDefault: time.Hour, wantResolution: 3600000, wantAllow: true},
					{name: "raw overrides auto", value: "0s", autoDefault: true},
					{name: "5m overrides auto", value: "5m", autoDefault: true, wantResolution: 300000},
				} {
					name := string(engine) + "/instant/" + method + "/" + tc.name
					if rangeQuery {
						name = string(engine) + "/range/" + method + "/" + tc.name
					}
					t.Run(name, func(t *testing.T) {
						capture := &resolutionCapturingStore{}
						api := &QueryAPI{
							baseAPI:                                &baseAPI.BaseAPI{Now: func() time.Time { return time.Unix(300, 0) }},
							logger:                                 log.NewNopLogger(),
							queryableCreate:                        query.NewQueryableCreator(nil, nil, capture, 1, time.Minute, dedup.AlgorithmPenalty, 1),
							remoteEndpointsCreate:                  emptyRemoteEndpointsCreate,
							queryCreate:                            queryFactory,
							lookbackDeltaCreate:                    func(int64) time.Duration { return 5 * time.Minute },
							defaultEngine:                          engine,
							enableAutodownsampling:                 tc.autoDefault,
							defaultInstantQueryMaxSourceResolution: tc.instantDefault,
							gate:                                   gate.New(nil, 1, gate.Queries),
							queryRangeHist:                         promauto.With(prometheus.NewRegistry()).NewHistogram(prometheus.HistogramOpts{Name: "query_range_hist"}),
							seriesStatsAggregatorFactory:           &store.NoopSeriesStatsAggregatorFactory{},
							defaultTenant:                          "default-tenant",
						}
						values := url.Values{"query": {"metric"}, "time": {"300"}, "start": {"0"}, "end": {"300"}, "step": {"10"}}
						if tc.value != "" {
							values.Set(MaxSourceResolutionParam, tc.value)
						}
						r := httptest.NewRequest(method, "/?"+values.Encode(), nil)
						if method == http.MethodPost {
							r = httptest.NewRequest(method, "/", strings.NewReader(values.Encode()))
							r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
						}
						var apiErr *baseAPI.ApiError
						var closeQuery func()
						if rangeQuery {
							_, _, apiErr, closeQuery = api.queryRange(r)
						} else {
							_, _, apiErr, closeQuery = api.query(r)
						}
						defer closeQuery()
						testutil.Assert(t, apiErr == nil, "unexpected API error: %v", apiErr)
						wantResolution := tc.wantResolution
						if rangeQuery && tc.wantAllow {
							wantResolution = 2000
						} // step / 5, in milliseconds.
						testutil.Equals(t, 1, capture.requests)
						testutil.Equals(t, wantResolution, capture.capturedMaxResolution)
						testutil.Equals(t, tc.wantAllow, capture.capturedAllowCoarserResolution)
					})
				}
			}
		}
	}
}

func TestGRPCQueryDownsamplingStoreRequests(t *testing.T) {
	for _, tc := range []struct {
		name              string
		resolutionSeconds int64
		allow             bool
		defaultResolution time.Duration
		wantResolution    int64
	}{
		{name: "raw"},
		{name: "explicit 5m", resolutionSeconds: 300, wantResolution: 300000},
		{name: "auto prefers raw", allow: true},
		{name: "auto prefers 5m", resolutionSeconds: 300, allow: true, wantResolution: 300000},
		{name: "legacy default", defaultResolution: time.Hour, wantResolution: 3600000},
		{name: "auto raw overrides default", allow: true, defaultResolution: time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := &resolutionCapturingStore{}
			api := NewGRPCAPI(time.Now, nil,
				query.NewQueryableCreator(nil, nil, capture, 1, time.Minute, dedup.AlgorithmPenalty, 1),
				emptyRemoteEndpointsCreate, queryFactory, querypb.EngineType_thanos,
				func(int64) time.Duration { return 5 * time.Minute }, tc.defaultResolution)
			mode := querypb.ResolutionMode_legacy
			if tc.allow {
				mode = querypb.ResolutionMode_auto
			}
			testutil.Ok(t, api.Query(&querypb.QueryRequest{
				Query: "metric", MaxResolutionSeconds: tc.resolutionSeconds, ResolutionMode: mode,
			}, newQueryServer(context.Background())))
			testutil.Equals(t, 1, capture.requests)
			testutil.Equals(t, tc.wantResolution, capture.capturedMaxResolution)
			testutil.Equals(t, tc.allow, capture.capturedAllowCoarserResolution)
			testutil.Ok(t, api.QueryRange(&querypb.QueryRangeRequest{
				Query: "metric", StartTimeSeconds: 0, EndTimeSeconds: 300, IntervalSeconds: 10,
				MaxResolutionSeconds: tc.resolutionSeconds, ResolutionMode: mode,
			}, newQueryRangeServer(context.Background())))
			testutil.Equals(t, 2, capture.requests)
			testutil.Equals(t, tc.wantResolution, capture.capturedMaxResolution)
			testutil.Equals(t, tc.allow, capture.capturedAllowCoarserResolution)
		})
	}
}
