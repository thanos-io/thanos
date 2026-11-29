// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package v1

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/thanos-io/thanos/pkg/api/query/querypb"
	"github.com/thanos-io/thanos/pkg/dedup"
	"github.com/thanos-io/thanos/pkg/extpromql"
	"github.com/thanos-io/thanos/pkg/query"
	"github.com/thanos-io/thanos/pkg/store/storepb"
)

// Exercise serialization as well as both gRPC handlers: the distributed query
// client must retain auto intent all the way to the outgoing Store request.
func TestRemoteQueryGRPCDownsamplingStoreRequests(t *testing.T) {
	requests := make(chan *storepb.SeriesRequest, 1)
	api := NewGRPCAPI(time.Now, nil,
		query.NewQueryableCreator(nil, nil, &downsamplingRequestChannel{requests: requests}, 1, time.Minute, dedup.AlgorithmPenalty, 1),
		emptyRemoteEndpointsCreate, queryFactory, querypb.EngineType_thanos,
		func(int64) time.Duration { return 5 * time.Minute }, time.Hour)
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { testutil.Ok(t, listener.Close()) })
	server := grpc.NewServer()
	querypb.RegisterQueryServer(server, api)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	conn, err := grpc.DialContext(ctx, "bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	testutil.Ok(t, err)
	t.Cleanup(func() { testutil.Ok(t, conn.Close()) })
	client := query.NewClient(querypb.NewQueryClient(conn), "bufnet", nil)
	expr, err := extpromql.ParseExpr("metric")
	testutil.Ok(t, err)
	for _, tc := range []struct {
		name       string
		resolution int64
		allow      bool
	}{
		{name: "explicit raw overrides downstream default"},
		{name: "explicit 5m", resolution: 300000},
		{name: "auto prefers raw", allow: true},
		{name: "auto prefers 5m", resolution: 300000, allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode := querypb.ResolutionMode_explicit
			if tc.allow {
				mode = querypb.ResolutionMode_auto
			}
			remote := query.NewRemoteEngine(log.NewNopLogger(), client, query.Opts{
				MaxResolutionMillis: tc.resolution, ResolutionMode: mode,
			})
			instant, err := remote.NewInstantQuery(ctx, nil, expr, time.Unix(300, 0))
			testutil.Ok(t, err)
			defer instant.Close()
			testutil.Ok(t, instant.Exec(ctx).Err)
			assertRequest := func() {
				t.Helper()
				select {
				case request := <-requests:
					testutil.Equals(t, tc.resolution, request.MaxResolutionWindow)
					testutil.Equals(t, tc.allow, request.AllowCoarserResolution)
				default:
					t.Fatal("no outgoing Store API request")
				}
			}
			assertRequest()
			rangeQuery, err := remote.NewRangeQuery(ctx, nil, expr, time.Unix(0, 0), time.Unix(300, 0), 10*time.Second)
			testutil.Ok(t, err)
			defer rangeQuery.Close()
			testutil.Ok(t, rangeQuery.Exec(ctx).Err)
			assertRequest()
		})
	}
}

type downsamplingRequestChannel struct {
	storepb.UnimplementedStoreServer
	requests chan *storepb.SeriesRequest
}

func (s *downsamplingRequestChannel) Series(request *storepb.SeriesRequest, _ storepb.Store_SeriesServer) error {
	s.requests <- request
	return nil
}
