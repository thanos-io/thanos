// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package query

import (
	"context"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"google.golang.org/grpc"

	"github.com/thanos-io/thanos/pkg/api/query/querypb"
	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/extpromql"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

func TestQueryableCreator_DownsamplingStoreRequests(t *testing.T) {
	for _, tc := range []struct {
		name           string
		resolution     int64
		allow          bool
		hints          *storage.SelectHints
		wantResolution int64
	}{
		{name: "raw"},
		{name: "auto raw", allow: true},
		{name: "explicit 5m", resolution: 300000, wantResolution: 300000},
		{name: "auto 5m", resolution: 300000, allow: true, wantResolution: 300000},
		{name: "rate keeps two sample preference", resolution: 300000, allow: true,
			hints: &storage.SelectHints{Start: 0, End: 300000, Func: "rate", Range: 120000}, wantResolution: 60000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := &downsamplingCapturingStore{}
			queryable := NewQueryableCreator(nil, nil, capture, 1, time.Minute, dedup.AlgorithmPenalty, 1)(
				false, nil, nil, tc.resolution, false, false, nil, NoopSeriesStatsReporter, tc.allow,
			)
			querier, err := queryable.Querier(0, 300000)
			testutil.Ok(t, err)
			defer querier.Close()
			set := querier.Select(context.Background(), false, tc.hints, labels.MustNewMatcher(labels.MatchEqual, "__name__", "metric"))
			testutil.Assert(t, !set.Next(), "expected empty result")
			testutil.Ok(t, set.Err())
			testutil.Assert(t, capture.request != nil, "expected Store API request")
			testutil.Equals(t, tc.wantResolution, capture.request.MaxResolutionWindow)
			testutil.Equals(t, tc.allow, capture.request.AllowCoarserResolution)
		})
	}
}

type downsamplingCapturingStore struct {
	storepb.UnimplementedStoreServer
	request *storepb.SeriesRequest
}

func (s *downsamplingCapturingStore) Series(request *storepb.SeriesRequest, _ storepb.Store_SeriesServer) error {
	s.request = request
	return nil
}

func TestRemoteEngine_DownsamplingRequests(t *testing.T) {
	for _, tc := range []struct {
		name       string
		resolution int64
		allow      bool
	}{
		{name: "raw and rule defaults"},
		{name: "explicit 5m", resolution: 300000},
		{name: "auto raw", allow: true},
		{name: "auto preference", resolution: 120000, allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := &downsamplingCapturingQueryClient{}
			client := NewClient(capture, "test", nil)
			create := NewRemoteEndpointsCreator(log.NewNopLogger(), func() []Client { return []Client{client} }, nil, time.Minute, true)
			endpoints := create(nil, false, tc.resolution, tc.allow)
			engine := endpoints.Engines(0, 300000)[0].(*remoteEngine)
			expr, err := extpromql.ParseExpr("metric")
			testutil.Ok(t, err)
			instant, err := engine.NewInstantQuery(context.Background(), nil, expr, time.Unix(300, 0))
			testutil.Ok(t, err)
			defer instant.Close()
			testutil.Ok(t, instant.Exec(context.Background()).Err)
			testutil.Assert(t, capture.instant != nil, "expected gRPC instant request")
			testutil.Equals(t, tc.resolution/1000, capture.instant.MaxResolutionSeconds)
			testutil.Equals(t, tc.allow, capture.instant.ResolutionMode == querypb.ResolutionMode_auto)
			// Use an interval different from the parent preference: distributed
			// plans must not silently replace explicit bounds with interval / 5.
			rangeQuery, err := engine.NewRangeQuery(context.Background(), nil, expr, time.Unix(0, 0), time.Unix(300, 0), 10*time.Second)
			testutil.Ok(t, err)
			defer rangeQuery.Close()
			testutil.Ok(t, rangeQuery.Exec(context.Background()).Err)
			testutil.Assert(t, capture.rangeRequest != nil, "expected gRPC range request")
			testutil.Equals(t, tc.resolution/1000, capture.rangeRequest.MaxResolutionSeconds)
			testutil.Equals(t, tc.allow, capture.rangeRequest.ResolutionMode == querypb.ResolutionMode_auto)
		})
	}
}

type downsamplingCapturingQueryClient struct {
	querypb.QueryClient
	instant      *querypb.QueryRequest
	rangeRequest *querypb.QueryRangeRequest
}

func (c *downsamplingCapturingQueryClient) Query(_ context.Context, request *querypb.QueryRequest, _ ...grpc.CallOption) (querypb.Query_QueryClient, error) {
	c.instant = request
	return &queryWarnClient{}, nil
}

func (c *downsamplingCapturingQueryClient) QueryRange(_ context.Context, request *querypb.QueryRangeRequest, _ ...grpc.CallOption) (querypb.Query_QueryRangeClient, error) {
	c.rangeRequest = request
	return &queryRangeWarnClient{}, nil
}
