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
	mu           sync.Mutex
	reqs         []*pb.PatchTracesRequest
	hadDeadlines []bool
	closed       bool
}

func (f *fakeTracePatcher) PatchTraces(ctx context.Context, r *pb.PatchTracesRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, hasDeadline := ctx.Deadline()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, r)
	f.hadDeadlines = append(f.hadDeadlines, hasDeadline)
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
			string(ext.HTTPStatusCode): uint16(200),
			string(ext.Error):          true,
			"int":                      -1,
			"int8":                     int8(-8),
			"int16":                    int16(-16),
			"int32":                    int32(-32),
			"int64":                    int64(-64),
			"uint":                     uint(1),
			"uint8":                    uint8(8),
			"uint32":                   uint32(32),
			"uint64":                   uint64(64),
			"float32":                  float32(1.5),
			"float64":                  float64(2.25),
			"nil":                      nil,
			"custom":                   "val",
		},
		Logs: []opentracing.LogRecord{
			{Timestamp: start, Fields: []otlog.Field{otlog.String("k", "v"), otlog.Int("n", 2)}},
		},
	})
	testutil.Ok(t, rec.Close())

	testutil.Equals(t, true, patcher.closed)
	testutil.Equals(t, 1, len(patcher.reqs))
	req := patcher.reqs[0]
	testutil.Equals(t, "test-project", req.ProjectId)
	testutil.Equals(t, 1, len(req.Traces.Traces))
	tr := req.Traces.Traces[0]
	testutil.Equals(t, "0000000000000000000000000000001a", tr.TraceId)
	gotID, ok := (&tracer{}).GetTraceIDFromSpanContext(basictracer.SpanContext{TraceID: 0x1a})
	testutil.Equals(t, true, ok)
	testutil.Equals(t, tr.TraceId, gotID)
	testutil.Equals(t, 1, len(tr.Spans))
	sp := tr.Spans[0]
	testutil.Equals(t, uint64(42), sp.SpanId)
	testutil.Equals(t, uint64(7), sp.ParentSpanId)
	testutil.Equals(t, pb.TraceSpan_RPC_SERVER, sp.Kind)
	testutil.Equals(t, "GET", sp.Labels["trace.cloud.google.com/http/method"])
	testutil.Equals(t, "200", sp.Labels["trace.cloud.google.com/http/status_code"])
	testutil.Equals(t, "server", sp.Labels[string(ext.SpanKind)])
	testutil.Equals(t, "true", sp.Labels[string(ext.Error)])
	testutil.Equals(t, "-1", sp.Labels["int"])
	testutil.Equals(t, "-8", sp.Labels["int8"])
	testutil.Equals(t, "-16", sp.Labels["int16"])
	testutil.Equals(t, "-32", sp.Labels["int32"])
	testutil.Equals(t, "-64", sp.Labels["int64"])
	testutil.Equals(t, "1", sp.Labels["uint"])
	testutil.Equals(t, "8", sp.Labels["uint8"])
	testutil.Equals(t, "32", sp.Labels["uint32"])
	testutil.Equals(t, "64", sp.Labels["uint64"])
	testutil.Equals(t, "1.5", sp.Labels["float32"])
	testutil.Equals(t, "2.25", sp.Labels["float64"])
	_, hasNil := sp.Labels["nil"]
	testutil.Equals(t, false, hasNil)
	testutil.Equals(t, "val", sp.Labels["custom"])
	testutil.Equals(t, start.String()+" k=v n=2", sp.Labels["event_0"])
}

func TestTraceRecorderFlushAfterContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	patcher := &fakeTracePatcher{}
	rec, err := newTraceRecorder(ctx, "test-project", patcher, log.NewNopLogger())
	testutil.Ok(t, err)

	rec.RecordSpan(basictracer.RawSpan{
		Context:   basictracer.SpanContext{TraceID: 1, SpanID: 2, Sampled: true},
		Operation: "/shutdown",
		Start:     time.Now(),
	})
	cancel()
	testutil.Ok(t, rec.Close())

	testutil.Equals(t, 1, len(patcher.reqs))
	testutil.Equals(t, []bool{true}, patcher.hadDeadlines)
}
