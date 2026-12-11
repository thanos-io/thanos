// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package stackdriver

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "cloud.google.com/go/trace/apiv1/tracepb"
	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/opentracing/basictracer-go"
	"github.com/opentracing/opentracing-go"
	"github.com/opentracing/opentracing-go/ext"
	otlog "github.com/opentracing/opentracing-go/log"
)

type fakeTracePatcher struct {
	mu     sync.Mutex
	reqs   []*pb.PatchTracesRequest
	closed bool
}

func (f *fakeTracePatcher) PatchTraces(_ context.Context, r *pb.PatchTracesRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, r)
	return nil
}

func (f *fakeTracePatcher) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func TestTraceRecorder(t *testing.T) {
	_, err := newTraceRecorder(t.Context(), "", &fakeTracePatcher{}, log.NewNopLogger())
	testutil.NotOk(t, err)

	patcher := &fakeTracePatcher{}
	rec, err := newTraceRecorder(t.Context(), "test-project", patcher, log.NewNopLogger())
	testutil.Ok(t, err)

	start := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	rec.RecordSpan(basictracer.RawSpan{
		Context: basictracer.SpanContext{TraceID: 1, SpanID: 2, Sampled: false},
	})
	rec.RecordSpan(basictracer.RawSpan{
		Context:      basictracer.SpanContext{TraceID: 0x1a, SpanID: 42, Sampled: true},
		ParentSpanID: 7,
		Operation:    "/query",
		Start:        start,
		Duration:     250 * time.Millisecond,
		Tags: opentracing.Tags{
			string(ext.SpanKind):       ext.SpanKindRPCServerEnum,
			string(ext.HTTPMethod):     "GET",
			string(ext.HTTPStatusCode): 200,
			"custom":                   "val",
		},
		Logs: []opentracing.LogRecord{
			{Timestamp: start, Fields: []otlog.Field{otlog.String("k", "v")}},
		},
	})
	testutil.Ok(t, rec.Close())

	testutil.Equals(t, true, patcher.closed)
	testutil.Equals(t, 1, len(patcher.reqs))
	req := patcher.reqs[0]
	testutil.Equals(t, "test-project", req.ProjectId)
	testutil.Equals(t, 1, len(req.Traces.Traces))
	tr := req.Traces.Traces[0]
	testutil.Equals(t, "000000000000001a000000000000001a", tr.TraceId)
	testutil.Equals(t, 1, len(tr.Spans))
	sp := tr.Spans[0]
	testutil.Equals(t, uint64(42), sp.SpanId)
	testutil.Equals(t, uint64(7), sp.ParentSpanId)
	testutil.Equals(t, pb.TraceSpan_RPC_SERVER, sp.Kind)
	testutil.Equals(t, "GET", sp.Labels["trace.cloud.google.com/http/method"])
	testutil.Equals(t, "200", sp.Labels["trace.cloud.google.com/http/status_code"])
	testutil.Equals(t, "val", sp.Labels["custom"])
	testutil.Equals(t, start.String()+"k=v ", sp.Labels["event_0"])
}
