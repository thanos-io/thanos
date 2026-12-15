// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package stackdriver

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	pb "cloud.google.com/go/trace/apiv1/tracepb"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/opentracing/basictracer-go"
	"github.com/opentracing/opentracing-go"
	"github.com/opentracing/opentracing-go/ext"
	"google.golang.org/api/support/bundler"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const uploadTimeout = 10 * time.Second

var _ basictracer.SpanRecorder = (*traceRecorder)(nil)

type tracePatcher interface {
	PatchTraces(context.Context, *pb.PatchTracesRequest) error
	Close() error
}

type traceRecorder struct {
	ctx     context.Context
	project string
	logger  log.Logger
	client  tracePatcher
	bundler *bundler.Bundler
}

func newTraceRecorder(ctx context.Context, projectID string, client tracePatcher, logger log.Logger) (*traceRecorder, error) {
	if projectID == "" {
		return nil, errors.New("project ID must not be empty")
	}

	rec := &traceRecorder{
		ctx:     ctx,
		project: projectID,
		logger:  logger,
		client:  client,
	}

	b := bundler.NewBundler((*pb.Trace)(nil), func(bundle any) {
		traces := bundle.([]*pb.Trace)
		if err := rec.upload(traces); err != nil {
			level.Error(rec.logger).Log("msg", "failed to upload traces to Cloud Trace", "count", len(traces), "err", err)
		}
	})
	b.DelayThreshold = 2 * time.Second
	b.BundleCountThreshold = 100
	// Each trace + span counts as 2 units.
	b.BundleByteThreshold = 1000
	b.BundleByteLimit = 1000
	b.BufferedByteLimit = 10000
	rec.bundler = b

	return rec, nil
}

func (r *traceRecorder) RecordSpan(sp basictracer.RawSpan) {
	if !sp.Context.Sampled {
		return
	}

	lbls := convertTags(sp.Tags)
	transposeLabels(lbls)
	addLogs(lbls, sp.Logs)

	t := &pb.Trace{
		ProjectId: r.project,
		TraceId:   formatTraceID(sp.Context.TraceID),
		Spans: []*pb.TraceSpan{
			{
				SpanId:       sp.Context.SpanID,
				Kind:         convertSpanKind(sp.Tags),
				Name:         sp.Operation,
				StartTime:    timestamppb.New(sp.Start),
				EndTime:      timestamppb.New(sp.Start.Add(sp.Duration)),
				ParentSpanId: sp.ParentSpanID,
				Labels:       lbls,
			},
		},
	}

	if err := r.bundler.Add(t, 2); errors.Is(err, bundler.ErrOverflow) {
		level.Info(r.logger).Log("msg", "trace upload bundle too full, uploading immediately")
		if err := r.upload([]*pb.Trace{t}); err != nil {
			level.Error(r.logger).Log("msg", "error uploading trace", "err", err)
		}
	} else if err != nil {
		level.Error(r.logger).Log("msg", "error adding trace to bundle", "err", err)
	}
}

func (r *traceRecorder) Close() error {
	r.bundler.Flush()
	return r.client.Close()
}

func (r *traceRecorder) upload(traces []*pb.Trace) error {
	// Detach from r.ctx cancellation so Close() can flush buffered spans during shutdown.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), uploadTimeout)
	defer cancel()
	return r.client.PatchTraces(ctx, &pb.PatchTracesRequest{
		ProjectId: r.project,
		Traces:    &pb.Traces{Traces: traces},
	})
}

// formatTraceID formats basictracer's 64-bit trace ID as a 32-hex-digit Cloud Trace ID with a zero high word.
func formatTraceID(traceID uint64) string {
	return fmt.Sprintf("%032x", traceID)
}

func convertTags(tags opentracing.Tags) map[string]string {
	lbls := make(map[string]string, len(tags))
	for k, v := range tags {
		switch v := v.(type) {
		case nil:
			continue
		case string:
			lbls[k] = v
		case bool:
			lbls[k] = strconv.FormatBool(v)
		case int:
			lbls[k] = strconv.Itoa(v)
		case int8:
			lbls[k] = strconv.FormatInt(int64(v), 10)
		case int16:
			lbls[k] = strconv.FormatInt(int64(v), 10)
		case int32:
			lbls[k] = strconv.FormatInt(int64(v), 10)
		case int64:
			lbls[k] = strconv.FormatInt(v, 10)
		case uint:
			lbls[k] = strconv.FormatUint(uint64(v), 10)
		case uint8:
			lbls[k] = strconv.FormatUint(uint64(v), 10)
		case uint16:
			lbls[k] = strconv.FormatUint(uint64(v), 10)
		case uint32:
			lbls[k] = strconv.FormatUint(uint64(v), 10)
		case uint64:
			lbls[k] = strconv.FormatUint(v, 10)
		case float32:
			lbls[k] = strconv.FormatFloat(float64(v), 'g', -1, 32)
		case float64:
			lbls[k] = strconv.FormatFloat(v, 'g', -1, 64)
		default:
			lbls[k] = fmt.Sprintf("%v", v)
		}
	}
	return lbls
}

func convertSpanKind(tags opentracing.Tags) pb.TraceSpan_SpanKind {
	switch tags[string(ext.SpanKind)] {
	case ext.SpanKindRPCServerEnum:
		return pb.TraceSpan_RPC_SERVER
	case ext.SpanKindRPCClientEnum:
		return pb.TraceSpan_RPC_CLIENT
	default:
		return pb.TraceSpan_SPAN_KIND_UNSPECIFIED
	}
}

var stackdriverLabelMap = map[string]string{
	string(ext.PeerHostname):   "trace.cloud.google.com/http/host",
	string(ext.HTTPMethod):     "trace.cloud.google.com/http/method",
	string(ext.HTTPStatusCode): "trace.cloud.google.com/http/status_code",
	string(ext.HTTPUrl):        "trace.cloud.google.com/http/url",
}

func transposeLabels(lbls map[string]string) {
	for k, dst := range stackdriverLabelMap {
		if v, ok := lbls[k]; ok {
			lbls[dst] = v
			delete(lbls, k)
		}
	}
}

func addLogs(target map[string]string, logs []opentracing.LogRecord) {
	for i, l := range logs {
		var buf strings.Builder
		buf.WriteString(l.Timestamp.String())
		for _, f := range l.Fields {
			buf.WriteByte(' ')
			buf.WriteString(f.Key())
			buf.WriteByte('=')
			fmt.Fprint(&buf, f.Value())
		}
		target[fmt.Sprintf("event_%d", i)] = buf.String()
	}
}
