// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package receive

import (
	"bytes"
	"context"
	goerrors "errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/atomic"
	"gopkg.in/yaml.v3"

	"github.com/alecthomas/units"
	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/jpillora/backoff"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	prometheusMetadata "github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/thanos-io/thanos/pkg/block"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/extkingpin"
	"github.com/thanos-io/thanos/pkg/logging"
	"github.com/thanos-io/thanos/pkg/receive/writecapnp"
	"github.com/thanos-io/thanos/pkg/runutil"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/thanos-io/thanos/pkg/store/storepb/prompb"
	writev2 "github.com/thanos-io/thanos/pkg/store/storepb/prompb/io/prometheus/write/v2"
	"github.com/thanos-io/thanos/pkg/tenancy"
)

type fakeTenantAppendable struct {
	f *fakeAppendable
}

func newFakeTenantAppendable(f *fakeAppendable) *fakeTenantAppendable {
	return &fakeTenantAppendable{f: f}
}

func (t *fakeTenantAppendable) TenantAppendable(_ string) (Appendable, error) {
	return t.f, nil
}

type fakeAppendable struct {
	appender    storage.Appender
	appenderErr func() error
}

var _ Appendable = &fakeAppendable{}

func nilErrFn() error {
	return nil
}

func (f *fakeAppendable) Appender(_ context.Context) (storage.Appender, error) {
	errf := f.appenderErr
	if errf == nil {
		errf = nilErrFn
	}
	return f.appender, errf()
}

type fakeAppender struct {
	sync.Mutex
	samples     map[storage.SeriesRef][]prompb.Sample
	exemplars   map[storage.SeriesRef][]exemplar.Exemplar
	appendErr   func() error
	commitErr   func() error
	rollbackErr func() error
}

var _ storage.Appender = &fakeAppender{}
var _ storage.GetRef = &fakeAppender{}

func newFakeAppender(appendErr, commitErr, rollbackErr func() error) *fakeAppender { //nolint:unparam
	if appendErr == nil {
		appendErr = nilErrFn
	}
	if commitErr == nil {
		commitErr = nilErrFn
	}
	if rollbackErr == nil {
		rollbackErr = nilErrFn
	}
	return &fakeAppender{
		samples:     make(map[storage.SeriesRef][]prompb.Sample),
		exemplars:   make(map[storage.SeriesRef][]exemplar.Exemplar),
		appendErr:   appendErr,
		commitErr:   commitErr,
		rollbackErr: rollbackErr,
	}
}

func (f *fakeAppender) SetOptions(opts *storage.AppendOptions) {}

func (f *fakeAppender) UpdateMetadata(storage.SeriesRef, labels.Labels, prometheusMetadata.Metadata) (storage.SeriesRef, error) {
	return 0, nil
}

func (f *fakeAppender) Get(l labels.Labels) []prompb.Sample {
	f.Lock()
	defer f.Unlock()
	s := f.samples[storage.SeriesRef(l.Hash())]
	res := make([]prompb.Sample, len(s))
	copy(res, s)
	return res
}

func (f *fakeAppender) Append(ref storage.SeriesRef, l labels.Labels, t int64, v float64) (storage.SeriesRef, error) {
	f.Lock()
	defer f.Unlock()
	if ref == 0 {
		ref = storage.SeriesRef(l.Hash())
	}
	f.samples[ref] = append(f.samples[ref], prompb.Sample{Timestamp: t, Value: v})
	return ref, f.appendErr()
}

func (f *fakeAppender) AppendExemplar(ref storage.SeriesRef, l labels.Labels, e exemplar.Exemplar) (storage.SeriesRef, error) {
	f.Lock()
	defer f.Unlock()
	if ref == 0 {
		ref = storage.SeriesRef(l.Hash())
	}
	f.exemplars[ref] = append(f.exemplars[ref], e)
	return ref, f.appendErr()
}

// TODO(rabenhorst): Needs to be implement for native histogram support.
func (f *fakeAppender) AppendHistogram(ref storage.SeriesRef, l labels.Labels, t int64, h *histogram.Histogram, fh *histogram.FloatHistogram) (storage.SeriesRef, error) {
	panic("not implemented")
}

// TODO(sungjin1212): Needs to be implement for native histogram support.
func (f *fakeAppender) AppendHistogramCTZeroSample(ref storage.SeriesRef, l labels.Labels, t, ct int64, h *histogram.Histogram, fh *histogram.FloatHistogram) (storage.SeriesRef, error) {
	panic("not implemented")
}

func (f *fakeAppender) AppendHistogramSTZeroSample(ref storage.SeriesRef, l labels.Labels, t, st int64, h *histogram.Histogram, fh *histogram.FloatHistogram) (storage.SeriesRef, error) {
	panic("not implemented")
}

func (f *fakeAppender) AppendSTZeroSample(ref storage.SeriesRef, l labels.Labels, t, st int64) (storage.SeriesRef, error) {
	panic("not implemented")
}

func (f *fakeAppender) GetRef(l labels.Labels, hash uint64) (storage.SeriesRef, labels.Labels) {
	return storage.SeriesRef(hash), l
}

func (f *fakeAppender) Commit() error {
	return f.commitErr()
}

func (f *fakeAppender) Rollback() error {
	return f.rollbackErr()
}

func (f *fakeAppender) AppendCTZeroSample(ref storage.SeriesRef, l labels.Labels, t, ct int64) (storage.SeriesRef, error) {
	panic("not implemented")
}

type fakePeersGroup struct {
	clients map[Endpoint]*peerWorker

	closeCalled map[Endpoint]bool
}

func (g *fakePeersGroup) Close() error {
	for _, c := range g.clients {
		c.wp.Close()
	}
	return nil
}

func (g *fakePeersGroup) markPeerUnavailable(s Endpoint) {
}

func (g *fakePeersGroup) markPeerAvailable(s Endpoint) {
}

func (g *fakePeersGroup) reset() {
}

func (g *fakePeersGroup) close(addr Endpoint) error {
	if g.closeCalled == nil {
		g.closeCalled = map[Endpoint]bool{}
	}
	g.closeCalled[addr] = true
	g.clients[addr].wp.Close()
	return nil
}

func (g *fakePeersGroup) getConnection(_ context.Context, endpoint Endpoint) (WriteableStoreAsyncClient, error) {
	c, ok := g.clients[endpoint]
	if !ok {
		return nil, fmt.Errorf("client %s not found", endpoint)
	}
	return c, nil
}

var _ = (peersContainer)(&fakePeersGroup{})

// localTestWriter mirrors production's localAsyncWriter (writes straight to the
// local TSDB, wrapping errors with errors.Wrap so conflict classification works)
// but resolves the handler's writer at call time. Some tests swap handler.writer
// after the harness is built (e.g. the MultiTSDB benchmark), and the old local
// write path read h.writer dynamically, so we preserve that behavior here.
type localTestWriter struct {
	h *Handler
}

func (w *localTestWriter) Close() error { return nil }

func (w *localTestWriter) RemoteWrite(ctx context.Context, in *storepb.WriteRequest, _ ...grpc.CallOption) (*storepb.WriteResponse, error) {
	if len(in.TimeseriesTenantData) == 0 {
		panic("BUG: localTestWriter.RemoteWrite called without TimeseriesTenantData")
	}

	for _, ts := range in.TimeseriesTenantData {
		if err := w.h.writer.Write(ctx, ts.Tenant, ts.Timeseries); err != nil {
			return nil, errors.Wrap(err, "writing locally")
		}
	}
	return &storepb.WriteResponse{}, nil
}

func newTestHandlerHashring(
	debugName string,
	appendables []*fakeAppendable,
	replicationFactor uint64,
	hashringAlgo HashringAlgorithm,
	capnpReplication bool,
) ([]*Handler, Hashring, func() error, error) {
	var (
		cfg      = []HashringConfig{{Hashring: "test"}}
		handlers []*Handler
		wOpts    = &WriterOptions{}
	)

	var (
		closers = make([]func() error, 0)

		logger, _  = logging.NewLogger("debug", "logfmt", debugName)
		limiter, _ = NewLimiter(extkingpin.NewNopConfig(), nil, RouterIngestor, log.NewNopLogger(), 1*time.Second)
	)

	// remoteClients models delivery of a write to the handler that owns an
	// endpoint. It is only ever used by *other* handlers: a handler's own
	// endpoint is served by a local writer below (mirroring production's
	// localAsyncWriter), so that local writes terminate at the TSDB instead of
	// looping back into the same handler's worker pool and deadlocking.
	endpoints := make([]Endpoint, len(appendables))
	remoteClients := make(map[Endpoint]*peerWorker, len(appendables))
	for i := range appendables {
		h := NewHandler(logger, &Options{
			TenantHeader:      tenancy.DefaultTenantHeader,
			ReplicaHeader:     DefaultReplicaHeader,
			ReplicationFactor: replicationFactor,
			ForwardTimeout:    5 * time.Minute,
			Writer:            NewWriter(log.NewNopLogger(), newFakeTenantAppendable(appendables[i]), wOpts),
			Limiter:           limiter,
		})
		handlers = append(handlers, h)
		endpoint := newUniqueEndpoint()
		h.options.Endpoint = endpoint.Address
		endpoints[i] = endpoint
		cfg[0].Endpoints = append(cfg[0].Endpoints, endpoint)

		var peer *peerWorker
		if capnpReplication {
			writer := NewCapNProtoWriter(logger, newFakeTenantAppendable(appendables[i]), nil)
			var (
				listener = bufconn.Listen(1024)
				handler  = NewCapNProtoHandler(prometheus.NewRegistry(), log.NewNopLogger(), writer, limiter)
			)
			srv := NewCapNProtoServer(listener, handler, log.NewNopLogger())
			client := writecapnp.NewRemoteWriteClient(listener, logger)
			peer = newPeerWorker(client, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0)
			closers = append(closers, func() error {
				srv.Shutdown()
				return goerrors.Join(listener.Close(), client.Close())
			})
			go func() { _ = srv.ListenAndServe() }()
		} else {
			peer = newPeerWorker(&fakeRemoteWriteGRPCServer{h: h}, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0)
		}
		remoteClients[endpoint] = peer
	}

	// Give each handler its own peers view: its own endpoint resolves to a local
	// writer, every other endpoint resolves to the shared remote-delivery worker.
	for i, h := range handlers {
		clients := make(map[Endpoint]*peerWorker, len(endpoints))
		for j, endpoint := range endpoints {
			if i == j {
				clients[endpoint] = newPeerWorker(&localTestWriter{h: h}, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0)
			} else {
				clients[endpoint] = remoteClients[endpoint]
			}
		}
		h.peers = &fakePeersGroup{clients: clients}
	}

	// Use hashmod as default.
	if hashringAlgo == "" {
		hashringAlgo = AlgorithmHashmod
	}

	hashring, err := NewMultiHashring(hashringAlgo, replicationFactor, cfg, prometheus.NewRegistry())
	if err != nil {
		return nil, nil, nil, err
	}
	for _, h := range handlers {
		h.Hashring(hashring)
	}
	closeFunc := func() error {
		errs := make([]error, 0, len(closers))
		for _, closeFunc := range closers {
			errs = append(errs, closeFunc())
		}
		return goerrors.Join(errs...)
	}
	return handlers, hashring, closeFunc, nil
}

func testReceiveQuorum(t *testing.T, hashringAlgo HashringAlgorithm, withConsistencyDelay, capnpReplication bool) {
	appenderErrFn := func() error { return errors.New("failed to get appender") }
	conflictErrFn := func() error { return storage.ErrOutOfBounds }
	tooOldSampleErrFn := func() error { return storage.ErrTooOldSample }
	commitErrFn := func() error { return errors.New("failed to commit") }
	wreq := &prompb.WriteRequest{
		Timeseries: makeSeriesWithValues(50),
	}

	for _, tc := range []struct {
		name              string
		status            int
		replicationFactor uint64
		wreq              *prompb.WriteRequest
		appendables       []*fakeAppendable
		randomNode        bool
	}{
		{
			name:              "size 1 success",
			status:            http.StatusOK,
			replicationFactor: 1,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 1 commit error",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 1,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
			},
		},
		{
			name:              "size 1 conflict",
			status:            http.StatusConflict,
			replicationFactor: 1,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
			},
		},
		{
			name:              "size 2 success",
			status:            http.StatusOK,
			replicationFactor: 1,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 3 success",
			status:            http.StatusOK,
			replicationFactor: 1,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 3 success with replication",
			status:            http.StatusOK,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 3 commit error",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 1,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
			},
		},
		{
			name:              "size 3 commit error with replication",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
			},
		},
		{
			name:              "size 3 appender error with replication",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender:    newFakeAppender(nil, nil, nil),
					appenderErr: appenderErrFn,
				},
				{
					appender:    newFakeAppender(nil, nil, nil),
					appenderErr: appenderErrFn,
				},
				{
					appender:    newFakeAppender(nil, nil, nil),
					appenderErr: appenderErrFn,
				},
			},
		},
		{
			name:              "size 3 conflict with replication",
			status:            http.StatusConflict,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
			},
		},
		{
			name:              "size 3 conflict and commit error with replication",
			status:            http.StatusConflict,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(conflictErrFn, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(conflictErrFn, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(conflictErrFn, commitErrFn, nil),
				},
			},
		},
		{
			name:              "size 3 conflict with replication and error is ErrTooOldSample",
			status:            http.StatusConflict,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(tooOldSampleErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(tooOldSampleErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(tooOldSampleErrFn, nil, nil),
				},
			},
		},
		{
			name:              "size 3 with replication and one faulty",
			status:            http.StatusOK,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(cycleErrors([]error{storage.ErrOutOfBounds, storage.ErrOutOfOrderSample, storage.ErrDuplicateSampleForTimestamp}), nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 3 with replication and one commit error",
			status:            http.StatusOK,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 3 with replication and two conflicts",
			status:            http.StatusConflict,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(cycleErrors([]error{storage.ErrOutOfBounds, storage.ErrOutOfOrderSample, storage.ErrDuplicateSampleForTimestamp}), nil, nil),
				},
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			// cce: two permanent conflicts + one generic error. Even if the
			// error node recovers, the best possible outcome is 1 success +
			// 2 conflicts which cannot reach quorum of 2. Must return 409.
			name:              "size 3 with replication two conflicts and one commit error",
			status:            http.StatusConflict,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(conflictErrFn, nil, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
			},
		},
		{
			name:              "size 3 with replication one conflict and one commit error",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(cycleErrors([]error{storage.ErrOutOfBounds, storage.ErrOutOfOrderSample, storage.ErrDuplicateSampleForTimestamp}), nil, nil),
				},
			},
		},
		{
			name:              "size 3 with replication two commit errors",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 6 with replication 3",
			status:            http.StatusOK,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 6 with replication 3 one commit and two conflict error",
			status:            http.StatusServiceUnavailable,
			replicationFactor: 3,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, conflictErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, conflictErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
		{
			name:              "size 6 with replication 5 two commit errors",
			status:            http.StatusOK,
			replicationFactor: 5,
			wreq:              wreq,
			appendables: []*fakeAppendable{
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, commitErrFn, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handlers, hashring, closeFunc, err := newTestHandlerHashring(tc.name, tc.appendables, tc.replicationFactor, hashringAlgo, capnpReplication)
			if err != nil {
				t.Fatalf("unable to create test handler: %v", err)
			}
			defer func() {
				testutil.Ok(t, closeFunc())
				// Wait a few milliseconds for peer workers to process the queue.
				time.AfterFunc(50*time.Millisecond, func() {
					for _, h := range handlers {
						h.Close()
					}
				})
			}()
			tenant := "test"

			if tc.randomNode {
				handler := handlers[0]
				rec, err := makeRequest(handler, tenant, tc.wreq)
				if err != nil {
					t.Fatalf("handler: unexpectedly failed making HTTP request: %v", err)
				}
				if rec.Code != tc.status {
					t.Errorf("handler: got unexpected HTTP status code: expected %d, got %d; body: %s", tc.status, rec.Code, rec.Body.String())
				}
			} else {
				// Test from the point of view of every node
				// so that we know status code does not depend
				// on which node is erroring and which node is receiving.
				for i, handler := range handlers {
					// Test that the correct status is returned.
					rec, err := makeRequest(handler, tenant, tc.wreq)
					if err != nil {
						t.Fatalf("handler %d: unexpectedly failed making HTTP request: %v", i+1, err)
					}
					if rec.Code != tc.status {
						t.Errorf("handler %d: got unexpected HTTP status code: expected %d, got %d; body: %s", i+1, tc.status, rec.Code, rec.Body.String())
					}
				}
			}

			// Replicas beyond quorum are written best-effort and land asynchronously
			// after the HTTP response returns, so poll until every fake DB holds the
			// expected number of samples rather than checking exactly once.
			verify := func() error {
				var errs []error
				for _, ts := range tc.wreq.Timeseries {
					lset := labelpb.ZLabelsToPromLabels(ts.Labels)
					for j, a := range tc.appendables {
						got := uint64(len(a.appender.(*fakeAppender).Get(lset)))
						hit := a.appenderErr == nil && endpointHit(t, hashring, tc.replicationFactor, handlers[j].options.Endpoint, tenant, &ts)
						if withConsistencyDelay && tc.status == http.StatusOK {
							var expected int
							if hit {
								// We have len(handlers) copies of each sample because the test case
								// is run once for each handler and they all use the same appender.
								expected = len(handlers) * len(ts.Samples)
							}
							if uint64(expected) != got {
								errs = append(errs, fmt.Errorf("handler: %d, labels %q: expected %d samples, got %d", j, lset.String(), expected, got))
							}
							continue
						}

						var expectedMin int
						if hit {
							expectedMin = int((tc.replicationFactor/2)+1) * len(ts.Samples)
							if tc.randomNode {
								expectedMin = len(ts.Samples)
							}
							// When the write fails, early failure quorum return may cancel
							// in-flight remote writes before they reach the appender, so
							// we can only guarantee at least one write landed.
							if tc.status != http.StatusOK {
								expectedMin = len(ts.Samples)
							}
						}
						if uint64(expectedMin) > got {
							errs = append(errs, fmt.Errorf("handler: %d, labels %q: expected minimum of %d samples, got %d", j, lset.String(), expectedMin, got))
						}
					}
				}
				return goerrors.Join(errs...)
			}

			verifyCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := runutil.Retry(50*time.Millisecond, verifyCtx.Done(), verify); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestReceiveQuorumHashmod(t *testing.T) {
	t.Parallel()

	for _, capnpReplication := range []bool{false, true} {
		t.Run(fmt.Sprintf("capnproto-replication=%t", capnpReplication), func(t *testing.T) {
			testReceiveQuorum(t, AlgorithmHashmod, false, capnpReplication)
		})
	}
}

func TestReceiveQuorumKetama(t *testing.T) {
	t.Parallel()

	for _, capnpReplication := range []bool{false, true} {
		t.Run(fmt.Sprintf("capnproto-replication=%t", capnpReplication), func(t *testing.T) {
			testReceiveQuorum(t, AlgorithmKetama, false, capnpReplication)
		})
	}
}

// TestReceiveSaturatedPoolRF2 verifies that with replication factor 2 (quorum=1)
// writes don't block when one peer's worker pool is saturated.
func TestReceiveSaturatedPoolRF2(t *testing.T) {
	t.Parallel()

	fakePeers := &fakePeersGroup{clients: map[Endpoint]*peerWorker{}}
	limiter, err := NewLimiter(extkingpin.NewNopConfig(), nil, RouterIngestor, log.NewNopLogger(), 1*time.Second)
	require.NoError(t, err)

	app := &fakeAppendable{
		appender: newFakeAppender(nil, nil, nil),
	}

	h := NewHandler(log.NewNopLogger(), &Options{
		ReplicationFactor: 2,
		ForwardTimeout:    100 * time.Second,
		Writer:            NewWriter(log.NewNopLogger(), newFakeTenantAppendable(app), &WriterOptions{}),
		Limiter:           limiter,
		Endpoint:          newUniqueEndpoint().String(),
	})

	endpoints := []Endpoint{
		{
			Address: newUniqueEndpoint().String(),
		},
		{
			Address: newUniqueEndpoint().String(),
		},
	}

	cfg := []HashringConfig{{
		Hashring:  "test",
		Endpoints: endpoints,
	}}

	hashring, err := NewMultiHashring(AlgorithmHashmod, 2, cfg, prometheus.NewRegistry())
	require.NoError(t, err)

	h.Hashring(hashring)
	h.peers = fakePeers

	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(func() { require.NoError(t, fakePeers.Close()) })

		fakePeers.clients[endpoints[0]] = newPeerWorker(
			&alwaysSucceedClient{},
			prometheus.NewHistogram(prometheus.HistogramOpts{}),
			1, 0,
		)

		fakePeers.clients[endpoints[1]] = newPeerWorker(
			&alwaysSucceedClient{},
			prometheus.NewHistogram(prometheus.HistogramOpts{}),
			1, 30*time.Second,
		)

		wreq := &storepb.WriteRequest{Timeseries: makeSeriesWithValues(1)}
		go func() {
			for range 500 {
				_, err := h.RemoteWrite(t.Context(), wreq)
				require.NoError(t, err)
			}
		}()

		_, err := h.RemoteWrite(t.Context(), wreq)
		require.NoError(t, err)

		time.Sleep(10 * time.Minute)
		synctest.Wait()

		// NOTE(GiedriusS): waiting until the best-effort writers are done
		// because the waiting is happening in a goroutine.
		require.NoError(t, runutil.Retry(10*time.Millisecond, t.Context().Done(), func() error {
			laggyPool := fakePeers.clients[endpoints[1]].wp

			r := laggyPool.TryGo(func() {})
			if !r {
				return fmt.Errorf("pool still busy")
			}

			return nil
		}))
	})

}

func TestReceiveWithConsistencyDelayHashmod(t *testing.T) {
	if testing.
		Short() {
		t.Skip("too slow for testing.Short")
	}

	t.Parallel()

	for _, capnpReplication := range []bool{false, true} {
		t.Run(fmt.Sprintf("capnproto-replication=%t", capnpReplication), func(t *testing.T) {
			testReceiveQuorum(t, AlgorithmHashmod, true, capnpReplication)
		})
	}
}

func TestReceiveWithConsistencyDelayKetama(t *testing.T) {
	if testing.
		Short() {
		t.Skip("too slow for testing.Short")
	}

	t.Parallel()

	for _, capnpReplication := range []bool{false, true} {
		t.Run(fmt.Sprintf("capnproto-replication=%t", capnpReplication), func(t *testing.T) {
			testReceiveQuorum(t, AlgorithmKetama, true, capnpReplication)
		})
	}
}

func TestReceiveWriteRequestLimits(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		status        int
		amountSeries  int
		amountSamples int
	}{
		{
			name:         "Request above limit of series",
			status:       http.StatusRequestEntityTooLarge,
			amountSeries: 21,
		},
		{
			name:         "Request under the limit of series",
			status:       http.StatusOK,
			amountSeries: 20,
		},
		{
			name:          "Request above limit of samples (series * samples)",
			status:        http.StatusRequestEntityTooLarge,
			amountSeries:  30,
			amountSamples: 15,
		},
		{
			name:          "Request under the limit of samples (series * samples)",
			status:        http.StatusOK,
			amountSeries:  10,
			amountSamples: 2,
		},
		{
			name:          "Request above body size limit",
			status:        http.StatusRequestEntityTooLarge,
			amountSeries:  300,
			amountSamples: 150,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.amountSamples == 0 {
				tc.amountSamples = 1
			}

			appendables := []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			}
			handlers, _, closeFunc, err := newTestHandlerHashring(tc.name, appendables, 3, AlgorithmHashmod, false)
			if err != nil {
				t.Fatalf("unable to create test handler: %v", err)
			}
			defer func() {
				testutil.Ok(t, closeFunc())
				// Wait a few milliseconds for peer workers to process the queue.
				time.AfterFunc(50*time.Millisecond, func() {
					for _, h := range handlers {
						h.Close()
					}
				})
			}()

			handler := handlers[0]

			tenant := "test"
			tenantConfig, err := yaml.Marshal(&RootLimitsConfig{
				WriteLimits: WriteLimitsConfig{
					TenantsLimits: TenantsWriteLimitsConfig{
						tenant: &WriteLimitConfig{
							RequestLimits: NewEmptyRequestLimitsConfig().
								SetSizeBytesLimit(int64(1 * units.Megabyte)).
								SetSeriesLimit(20).
								SetSamplesLimit(200),
						},
					},
				},
			})
			if err != nil {
				t.Fatal("handler: failed to generate limit configuration")
			}
			tmpLimitsPath := path.Join(t.TempDir(), "limits.yaml")
			testutil.Ok(t, os.WriteFile(tmpLimitsPath, tenantConfig, 0666))
			limitConfig, _ := extkingpin.NewStaticPathContent(tmpLimitsPath)
			handler.Limiter, _ = NewLimiter(
				limitConfig, nil, RouterIngestor, log.NewNopLogger(), 1*time.Second,
			)

			wreq := &prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{},
			}

			for i := 0; i < tc.amountSeries; i += 1 {
				label := labelpb.ZLabel{Name: "foo", Value: "bar"}
				series := prompb.TimeSeries{
					Labels: []labelpb.ZLabel{label},
				}
				for j := 0; j < tc.amountSamples; j += 1 {
					sample := prompb.Sample{Value: float64(j), Timestamp: int64(j)}
					series.Samples = append(series.Samples, sample)
				}
				wreq.Timeseries = append(wreq.Timeseries, series)
			}

			// Test that the correct status is returned.
			rec, err := makeRequest(handler, tenant, wreq)
			if err != nil {
				t.Fatalf("handler %d: unexpectedly failed making HTTP request: %v", tc.status, err)
			}
			if rec.Code != tc.status {
				t.Errorf("handler: got unexpected HTTP status code: expected %d, got %d; body: %s", tc.status, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestReceiveTenantValidation(t *testing.T) {
	t.Parallel()

	const tenantLabelName = "thanos_tenant_id"

	for _, tc := range []struct {
		name         string
		tenantHeader string
		tenantLabel  string
		status       int
	}{
		{
			name:         "Tenant from label validation fails",
			tenantHeader: "tenant-a",
			tenantLabel:  "../malicious",
			status:       http.StatusBadRequest,
		},
		{
			name:         "Tenant from header validation fails",
			tenantHeader: "../malicious",
			status:       http.StatusBadRequest,
		},
		{
			name:         "Valid tenant from header and label succeeds",
			tenantHeader: "tenant-a",
			tenantLabel:  "tenant-b",
			status:       http.StatusOK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {

			appendables := []*fakeAppendable{
				{
					appender: newFakeAppender(nil, nil, nil),
				},
			}

			handlers, _, closeFunc, err := newTestHandlerHashring(tc.name, appendables, 1, AlgorithmHashmod, false)
			if err != nil {
				t.Fatalf("unable to create test handler: %v", err)
			}
			defer func() {
				testutil.Ok(t, closeFunc())
				// Wait a few milliseconds for peer workers to process the queue.
				time.AfterFunc(50*time.Millisecond, func() {
					for _, h := range handlers {
						h.Close()
					}
				})
			}()

			h := handlers[0]
			h.splitTenantLabelName = tenantLabelName

			wreq := &prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{Name: "__name__", Value: "test_metric"},
							{Name: tenantLabelName, Value: tc.tenantLabel},
						},
						Samples: []prompb.Sample{
							{Value: 1, Timestamp: time.Now().UnixMilli()},
						},
					},
				},
			}

			rec, err := makeRequest(h, tc.tenantHeader, wreq)
			testutil.Ok(t, err)
			testutil.Equals(t, tc.status, rec.Code)
		})
	}
}

// endpointHit is a helper to determine if a given endpoint in a hashring would be selected
// for a given time series, tenant, and replication factor.
func endpointHit(t *testing.T, h Hashring, rf uint64, endpoint, tenant string, timeSeries *prompb.TimeSeries) bool {
	for i := range rf {
		e, err := h.GetN(tenant, timeSeries, i)
		if err != nil {
			t.Fatalf("got unexpected error querying hashring: %v", err)
		}
		if e.HasAddress(endpoint) {
			return true
		}
	}
	return false
}

type alwaysSucceedClient struct{}

func (a *alwaysSucceedClient) RemoteWrite(_ context.Context, _ *storepb.WriteRequest, _ ...grpc.CallOption) (*storepb.WriteResponse, error) {
	return &storepb.WriteResponse{}, nil
}

func (a *alwaysSucceedClient) Close() error { return nil }

// cycleErrors returns an error generator that cycles through every given error.
func cycleErrors(errs []error) func() error {
	var mu sync.Mutex
	var i int
	return func() error {
		mu.Lock()
		defer mu.Unlock()
		err := errs[i]
		i++
		if i >= len(errs) {
			i = 0
		}
		return err
	}
}

// makeRequest is a helper to make a correct request against a remote write endpoint given a request.
func makeRequest(h *Handler, tenant string, wreq *prompb.WriteRequest) (*httptest.ResponseRecorder, error) {
	buf, err := proto.Marshal(wreq)
	if err != nil {
		return nil, errors.Wrap(err, "marshal request")
	}
	req, err := http.NewRequest("POST", h.options.Endpoint, bytes.NewBuffer(snappy.Encode(nil, buf)))
	if err != nil {
		return nil, errors.Wrap(err, "create request")
	}
	req.Header.Add(h.options.TenantHeader, tenant)

	rec := httptest.NewRecorder()
	h.receiveHTTP(rec, req)
	rec.Flush()

	return rec, nil
}

var n atomic.Int64

func newUniqueEndpoint() Endpoint {
	cur := n.Inc()
	addr := fmt.Sprintf("http://node-%d:%d", cur, 12345+cur)
	return Endpoint{
		Address:          addr,
		CapNProtoAddress: addr,
	}
}

type fakeRemoteWriteGRPCServer struct {
	h storepb.WriteableStoreServer
}

func (f *fakeRemoteWriteGRPCServer) RemoteWrite(ctx context.Context, in *storepb.WriteRequest, opts ...grpc.CallOption) (*storepb.WriteResponse, error) {
	return f.h.RemoteWrite(ctx, in)
}

func (f *fakeRemoteWriteGRPCServer) RemoteWriteAsync(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) {
	_, err := f.h.RemoteWrite(ctx, in)
	responses <- writeResponse{
		er:        er,
		err:       err,
		seriesIDs: seriesIDs,
	}
	cb(err)
}

func (f *fakeRemoteWriteGRPCServer) TryRemoteWriteAsync(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) bool {
	f.RemoteWriteAsync(ctx, in, er, seriesIDs, responses, cb)
	return true
}

func (f *fakeRemoteWriteGRPCServer) Close() error { return nil }

func BenchmarkHandlerReceiveHTTP(b *testing.B) {
	benchmarkHandlerMultiTSDBReceiveRemoteWrite(testutil.NewTB(b))
}

func TestHandlerReceiveHTTP(t *testing.T) {
	if testing.
		Short() {
		t.Skip("too slow for testing.Short")
	}

	t.Parallel()

	benchmarkHandlerMultiTSDBReceiveRemoteWrite(testutil.NewTB(t))
}

// tsOverrideTenantStorage is storage that overrides timestamp to make it have consistent interval.
type tsOverrideTenantStorage struct {
	TenantStorage

	interval int64
}

func (s *tsOverrideTenantStorage) TenantAppendable(tenant string) (Appendable, error) {
	a, err := s.TenantStorage.TenantAppendable(tenant)
	return &tsOverrideAppendable{Appendable: a, interval: s.interval}, err
}

type tsOverrideAppendable struct {
	Appendable

	interval int64
}

func (a *tsOverrideAppendable) Appender(ctx context.Context) (storage.Appender, error) {
	ret, err := a.Appendable.Appender(ctx)
	return &tsOverrideAppender{Appender: ret, interval: a.interval}, err
}

type tsOverrideAppender struct {
	storage.Appender

	interval int64
}

var cnt int64

func (a *tsOverrideAppender) Append(ref storage.SeriesRef, l labels.Labels, _ int64, v float64) (storage.SeriesRef, error) {
	cnt += a.interval
	return a.Appender.Append(ref, l, cnt, v)
}

func (a *tsOverrideAppender) GetRef(lset labels.Labels, hash uint64) (storage.SeriesRef, labels.Labels) {
	return a.Appender.(storage.GetRef).GetRef(lset, hash)
}

// serializeSeriesWithOneSample returns marshaled and compressed remote write requests like it would
// be sent to Thanos receive.
// It has one sample and allow passing multiple series, in same manner as typical Prometheus would batch it.
func serializeSeriesWithOneSample(t testing.TB, series [][]labelpb.ZLabel) []byte {
	r := &prompb.WriteRequest{Timeseries: make([]prompb.TimeSeries, 0, len(series))}

	for _, s := range series {
		r.Timeseries = append(r.Timeseries, prompb.TimeSeries{
			Labels: s,
			// Timestamp does not matter, it will be overridden.
			Samples: []prompb.Sample{{Value: math.MaxFloat64, Timestamp: math.MinInt64}},
		})
	}
	body, err := proto.Marshal(r)
	testutil.Ok(t, err)
	return snappy.Encode(nil, body)
}

func makeSeriesWithValues(numSeries int) []prompb.TimeSeries {
	series := make([]prompb.TimeSeries, numSeries)
	for i := range numSeries {
		series[i] = prompb.TimeSeries{
			Labels: []labelpb.ZLabel{
				{
					Name:  fmt.Sprintf("pod-%d", i),
					Value: fmt.Sprintf("nginx-%d", i),
				},
			},
			Samples: []prompb.Sample{
				{
					Value:     float64(i),
					Timestamp: 10,
				},
			},
		}
	}
	return series
}

func benchmarkHandlerMultiTSDBReceiveRemoteWrite(b testutil.TB) {
	dir := b.TempDir()

	handlers, _, closeFunc, err := newTestHandlerHashring("benchmark_handler", []*fakeAppendable{nil}, 1, AlgorithmHashmod, false)
	if err != nil {
		b.Fatalf("unable to create test handler: %v", err)
	}
	defer func() {
		testutil.Ok(b, closeFunc())
		for _, h := range handlers {
			h.Close()
		}
	}()
	handler := handlers[0]

	reg := prometheus.NewRegistry()

	logger := log.NewNopLogger()
	m := NewMultiTSDB(
		openTestRoot(b, dir), logger, reg, &tsdb.Options{
			MinBlockDuration:  int64(2 * time.Hour / time.Millisecond),
			MaxBlockDuration:  int64(2 * time.Hour / time.Millisecond),
			RetentionDuration: int64(6 * time.Hour / time.Millisecond),
			NoLockfile:        true,
			StripeSize:        1, // Disable stripe pre allocation so we can have clear profiles.
		},
		labels.FromStrings("replica", "01"),
		"tenant_id",
		nil,
		false,
		false,
		metadata.NoneFunc,
	)
	b.Cleanup(func() {
		m.Close()
	})
	handler.writer = NewWriter(logger, m, &WriterOptions{})

	testutil.Ok(b, m.Flush())
	testutil.Ok(b, m.Open())

	for _, tcase := range []struct {
		name         string
		writeRequest []byte
	}{
		{
			name: "typical labels under 1KB, 500 of them",
			writeRequest: serializeSeriesWithOneSample(b, func() [][]labelpb.ZLabel {
				series := make([][]labelpb.ZLabel, 500)
				for s := range series {
					lbls := make([]labelpb.ZLabel, 10)
					for i := range lbls {
						// Label ~20B name, 50B value.
						lbls[i] = labelpb.ZLabel{Name: fmt.Sprintf("abcdefghijabcdefghijabcdefghij%d", i), Value: fmt.Sprintf("abcdefghijabcdefghijabcdefghijabcdefghijabcdefghij%d", i)}
					}
					series[s] = lbls
				}
				return series
			}()),
		},
		{
			name: "typical labels under 1KB, 5000 of them",
			writeRequest: serializeSeriesWithOneSample(b, func() [][]labelpb.ZLabel {
				series := make([][]labelpb.ZLabel, 5000)
				for s := range series {
					lbls := make([]labelpb.ZLabel, 10)
					for i := range lbls {
						// Label ~20B name, 50B value.
						lbls[i] = labelpb.ZLabel{Name: fmt.Sprintf("abcdefghijabcdefghijabcdefghij%d", i), Value: fmt.Sprintf("abcdefghijabcdefghijabcdefghijabcdefghijabcdefghij%d", i)}
					}
					series[s] = lbls
				}
				return series
			}()),
		},
		{
			name: "typical labels under 1KB, 20000 of them",
			writeRequest: serializeSeriesWithOneSample(b, func() [][]labelpb.ZLabel {
				series := make([][]labelpb.ZLabel, 20000)
				for s := range series {
					lbls := make([]labelpb.ZLabel, 10)
					for i := range lbls {
						// Label ~20B name, 50B value.
						lbls[i] = labelpb.ZLabel{Name: fmt.Sprintf("abcdefghijabcdefghijabcdefghij%d", i), Value: fmt.Sprintf("abcdefghijabcdefghijabcdefghijabcdefghijabcdefghij%d", i)}
					}
					series[s] = lbls
				}
				return series
			}()),
		},
		{
			name: "extremely large label value 10MB, 10 of them",
			writeRequest: serializeSeriesWithOneSample(b, func() [][]labelpb.ZLabel {
				series := make([][]labelpb.ZLabel, 10)
				for s := range series {
					lbl := &strings.Builder{}
					lbl.Grow(1024 * 1024 * 10) // 10MB.
					word := "abcdefghij"
					for i := 0; i < lbl.Cap()/len(word); i++ {
						_, _ = lbl.WriteString(word)
					}
					series[s] = []labelpb.ZLabel{{Name: "__name__", Value: lbl.String()}}
				}
				return series
			}()),
		},
	} {
		b.Run(tcase.name, func(b testutil.TB) {
			handler.options.DefaultTenantID = fmt.Sprintf("%v-ok", tcase.name)
			handler.writer.multiTSDB = &tsOverrideTenantStorage{TenantStorage: m, interval: 1}

			// It takes time to create new tenant, wait for it.
			{
				app, err := m.TenantAppendable(handler.options.DefaultTenantID)
				testutil.Ok(b, err)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				testutil.Ok(b, runutil.Retry(10*time.Millisecond, ctx.Done(), func() error {
					_, err = app.Appender(ctx)
					return err
				}))
			}

			b.Run("OK", func(b testutil.TB) {
				n := b.N()
				b.ResetTimer()
				for range n {
					r := httptest.NewRecorder()
					handler.receiveHTTP(r, &http.Request{ContentLength: int64(len(tcase.writeRequest)), Body: io.NopCloser(bytes.NewReader(tcase.writeRequest))})
					testutil.Equals(b, http.StatusOK, r.Code, "got non 200 error: %v", r.Body.String())
				}
			})

			handler.options.DefaultTenantID = fmt.Sprintf("%v-conflicting", tcase.name)
			handler.writer.multiTSDB = &tsOverrideTenantStorage{TenantStorage: m, interval: -1} // Timestamp can't go down, which will cause conflict error.

			// It takes time to create new tenant, wait for it.
			{
				app, err := m.TenantAppendable(handler.options.DefaultTenantID)
				testutil.Ok(b, err)

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				testutil.Ok(b, runutil.Retry(10*time.Millisecond, ctx.Done(), func() error {
					_, err = app.Appender(ctx)
					return err
				}))
			}

			// First request should be fine, since we don't change timestamp, rest is wrong.
			r := httptest.NewRecorder()
			handler.receiveHTTP(r, &http.Request{ContentLength: int64(len(tcase.writeRequest)), Body: io.NopCloser(bytes.NewReader(tcase.writeRequest))})
			testutil.Equals(b, http.StatusOK, r.Code, "got non 200 error: %v", r.Body.String())

			b.Run("conflict errors", func(b testutil.TB) {
				n := b.N()
				b.ResetTimer()
				for i := range n {
					r := httptest.NewRecorder()
					handler.receiveHTTP(r, &http.Request{ContentLength: int64(len(tcase.writeRequest)), Body: io.NopCloser(bytes.NewReader(tcase.writeRequest))})
					testutil.Equals(b, http.StatusConflict, r.Code, "%v-%s", i, func() string {
						b, _ := io.ReadAll(r.Body)
						return string(b)
					}())
				}
			})
		})
	}

	runtime.GC()
	// Take snapshot at the end to reveal how much memory we keep in TSDB.
	testutil.Ok(b, Heap("../../../_dev/thanos/2021/receive2"))

}

func Heap(dir string) (err error) {
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return err
	}

	f, err := os.Create(filepath.Join(dir, "errimpr1-go1.16.3.pprof"))
	if err != nil {
		return err
	}
	defer runutil.CloseWithErrCapture(&err, f, "close")
	return pprof.WriteHeapProfile(f)
}

func TestIsTenantValid(t *testing.T) {
	t.Parallel()

	for _, tcase := range []struct {
		name   string
		tenant string

		expectedErr error
	}{
		{
			name:        "test malicious tenant",
			tenant:      "/etc/foo",
			expectedErr: errors.New("tenant name not valid"),
		},
		{
			name:        "test malicious tenant going out of receiver directory",
			tenant:      "./../../hacker_dir",
			expectedErr: errors.New("tenant name not valid"),
		},
		{
			name:        "test slash-only tenant",
			tenant:      "///",
			expectedErr: errors.New("tenant name not valid"),
		},
		{
			name:   "test default tenant",
			tenant: "default-tenant",
		},
		{
			name:   "test tenant with uuid",
			tenant: "528d0490-8720-4478-aa29-819d90fc9a9f",
		},
		{
			name:   "test valid tenant",
			tenant: "foo",
		},
	} {
		t.Run(tcase.name, func(t *testing.T) {
			err := tenancy.IsTenantValid(tcase.tenant)
			if tcase.expectedErr != nil {
				testutil.NotOk(t, err)
				testutil.Equals(t, tcase.expectedErr.Error(), err.Error())
				return
			}
			testutil.Ok(t, err)
		})
	}
}

func TestRelabel(t *testing.T) {
	t.Parallel()

	for _, tcase := range []struct {
		name                 string
		relabel              []*relabel.Config
		writeRequest         prompb.WriteRequest
		expectedWriteRequest prompb.WriteRequest
	}{
		{
			name: "empty relabel configs",
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
		},
		{
			name: "has relabel configs but no relabelling applied",
			relabel: []*relabel.Config{
				{
					SourceLabels:         model.LabelNames{"zoo"},
					TargetLabel:          "bar",
					Regex:                relabel.MustNewRegexp("bar"),
					Action:               relabel.Replace,
					Replacement:          "baz",
					NameValidationScheme: model.UTF8Validation,
				},
			},
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
		},
		{
			name: "relabel rewrite existing labels",
			relabel: []*relabel.Config{
				{
					TargetLabel:          "foo",
					Action:               relabel.Replace,
					Regex:                relabel.MustNewRegexp(""),
					Replacement:          "test",
					NameValidationScheme: model.UTF8Validation,
				},
				{
					TargetLabel:          "__name__",
					Action:               relabel.Replace,
					Regex:                relabel.MustNewRegexp(""),
					Replacement:          "foo",
					NameValidationScheme: model.UTF8Validation,
				},
			},
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "foo",
							},
							{
								Name:  "foo",
								Value: "test",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
		},
		{
			name: "relabel drops label",
			relabel: []*relabel.Config{
				{
					Action:               relabel.LabelDrop,
					Regex:                relabel.MustNewRegexp("foo"),
					Separator:            relabel.DefaultRelabelConfig.Separator,
					Replacement:          relabel.DefaultRelabelConfig.Replacement,
					NameValidationScheme: model.UTF8Validation,
				},
			},
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
		},
		{
			name: "relabel drops time series",
			relabel: []*relabel.Config{
				{
					SourceLabels:         model.LabelNames{"foo"},
					Action:               relabel.Drop,
					Regex:                relabel.MustNewRegexp("bar"),
					NameValidationScheme: model.UTF8Validation,
				},
			},
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Samples: []prompb.Sample{
							{
								Timestamp: 0,
								Value:     1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{},
			},
		},
		{
			name: "relabel rewrite existing exemplar series labels",
			relabel: []*relabel.Config{
				{
					Action:               relabel.LabelDrop,
					Regex:                relabel.MustNewRegexp("foo"),
					Separator:            relabel.DefaultRelabelConfig.Separator,
					Replacement:          relabel.DefaultRelabelConfig.Replacement,
					NameValidationScheme: model.UTF8Validation,
				},
			},
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Exemplars: []prompb.Exemplar{
							{
								Labels: []labelpb.ZLabel{
									{
										Name:  "traceID",
										Value: "foo",
									},
								},
								Value:     1,
								Timestamp: 1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
						},
						Exemplars: []prompb.Exemplar{
							{
								Labels: []labelpb.ZLabel{
									{
										Name:  "traceID",
										Value: "foo",
									},
								},
								Value:     1,
								Timestamp: 1,
							},
						},
					},
				},
			},
		},
		{
			name: "relabel drops exemplars",
			relabel: []*relabel.Config{
				{
					SourceLabels:         model.LabelNames{"foo"},
					Action:               relabel.Drop,
					Regex:                relabel.MustNewRegexp("bar"),
					NameValidationScheme: model.UTF8Validation,
				},
			},
			writeRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{
					{
						Labels: []labelpb.ZLabel{
							{
								Name:  "__name__",
								Value: "test_metric",
							},
							{
								Name:  "foo",
								Value: "bar",
							},
						},
						Exemplars: []prompb.Exemplar{
							{
								Labels: []labelpb.ZLabel{
									{
										Name:  "traceID",
										Value: "foo",
									},
								},
								Value:     1,
								Timestamp: 1,
							},
						},
					},
				},
			},
			expectedWriteRequest: prompb.WriteRequest{
				Timeseries: []prompb.TimeSeries{},
			},
		},
	} {
		t.Run(tcase.name, func(t *testing.T) {
			relabelConfigs, err := block.NewRelabelConfigs(tcase.relabel, nil)
			testutil.Ok(t, err)
			h := NewHandler(nil, &Options{
				RelabelConfigs: map[string]block.RelabelConfigs{block.DefaultTenantRelabelConfigKey: relabelConfigs},
			})

			h.relabel(&tcase.writeRequest, "")
			testutil.Equals(t, tcase.expectedWriteRequest, tcase.writeRequest)
		})
	}
}

// TestRelabelWithUnsetValidationScheme verifies that relabel configs
// unmarshalled from YAML (which leaves NameValidationScheme as
// UnsetValidation) work correctly after Validate() is called.
// This is a regression test for a panic in relabel.Process() when
// NameValidationScheme is 0 (UnsetValidation).
func TestRelabelWithUnsetValidationScheme(t *testing.T) {
	t.Parallel()

	// Simulate the YAML unmarshal path: construct configs WITHOUT
	// setting NameValidationScheme (it defaults to 0 = UnsetValidation).
	cfgs := []*relabel.Config{
		{
			SourceLabels: model.LabelNames{"src_label"},
			TargetLabel:  "dst_label",
			Regex:        relabel.MustNewRegexp("(.+)"),
			Action:       relabel.Replace,
			Replacement:  "$1",
			// NOTE: NameValidationScheme intentionally NOT set, simulating YAML unmarshal.
		},
	}

	// This is what cmd/thanos/receive.go does after YAML unmarshal.
	// Without validation, relabel.Process() panics on UnsetValidation.
	relabelConfigs, err := block.NewRelabelConfigs(cfgs, nil)
	testutil.Ok(t, err)

	h := NewHandler(nil, &Options{
		RelabelConfigs: map[string]block.RelabelConfigs{block.DefaultTenantRelabelConfigKey: relabelConfigs},
	})

	wreq := prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels: []labelpb.ZLabel{
					{Name: "__name__", Value: "test_metric"},
					{Name: "src_label", Value: "hello"},
				},
				Samples: []prompb.Sample{
					{Timestamp: 0, Value: 1},
				},
			},
		},
	}

	// This would panic before the fix.
	h.relabel(&wreq, "")

	expected := prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels: []labelpb.ZLabel{
					{Name: "__name__", Value: "test_metric"},
					{Name: "dst_label", Value: "hello"},
					{Name: "src_label", Value: "hello"},
				},
				Samples: []prompb.Sample{
					{Timestamp: 0, Value: 1},
				},
			},
		},
	}
	testutil.Equals(t, expected, wreq)
}

func TestRelabelPerTenant(t *testing.T) {
	t.Parallel()

	dropMetric := func(regex string) block.RelabelConfigs {
		cfgs, err := block.NewRelabelConfigs([]*relabel.Config{{
			SourceLabels: model.LabelNames{"__name__"},
			Action:       relabel.Drop,
			Regex:        relabel.MustNewRegexp(regex),
		}}, nil)
		testutil.Ok(t, err)
		return cfgs
	}
	defaultDrop := dropMetric("default_drop_.*")
	tenantADrop := dropMetric("tenant_a_drop_.*")

	// listFormat is what the list format config is parsed into.
	listFormat := map[string]block.RelabelConfigs{
		block.DefaultTenantRelabelConfigKey: defaultDrop,
	}
	perTenantFormat := map[string]block.RelabelConfigs{
		"tenant-a":     tenantADrop,
		"tenant-empty": {},
	}
	perTenantWithDefaultFormat := map[string]block.RelabelConfigs{
		block.DefaultTenantRelabelConfigKey: defaultDrop,
		"tenant-a":                          tenantADrop,
		"tenant-empty":                      {},
	}

	for _, tcase := range []struct {
		name                string
		tenant              string
		relabel             map[string]block.RelabelConfigs
		inputMetricNames    []string
		expectedMetricNames []string
	}{
		{
			name:                "tenant with specific config uses it",
			tenant:              "tenant-a",
			relabel:             perTenantFormat,
			inputMetricNames:    []string{"tenant_a_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"keep_metric"},
		},
		{
			name:                "tenant with empty config is left untouched",
			tenant:              "tenant-empty",
			relabel:             perTenantFormat,
			inputMetricNames:    []string{"tenant_a_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"tenant_a_drop_metric", "keep_metric"},
		},
		{
			name:                "tenant without specific config is left untouched",
			tenant:              "tenant-b",
			relabel:             perTenantFormat,
			inputMetricNames:    []string{"tenant_a_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"tenant_a_drop_metric", "keep_metric"},
		},
		{
			name:                "list format config applies to any tenant",
			tenant:              "tenant-a",
			relabel:             listFormat,
			inputMetricNames:    []string{"default_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"keep_metric"},
		},
		{
			name:                "list format config applies to empty tenant",
			tenant:              "",
			relabel:             listFormat,
			inputMetricNames:    []string{"default_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"keep_metric"},
		},
		{
			name:                "no relabel configs",
			tenant:              "tenant-no-config",
			inputMetricNames:    []string{"any_metric"},
			expectedMetricNames: []string{"any_metric"},
		},
		{
			name:                "default config applies to tenant without specific config",
			tenant:              "tenant-b",
			relabel:             perTenantWithDefaultFormat,
			inputMetricNames:    []string{"default_drop_metric", "tenant_a_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"tenant_a_drop_metric", "keep_metric"},
		},
		{
			name:                "tenant specific config overrides default config",
			tenant:              "tenant-a",
			relabel:             perTenantWithDefaultFormat,
			inputMetricNames:    []string{"default_drop_metric", "tenant_a_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"default_drop_metric", "keep_metric"},
		},
		{
			name:                "tenant with empty config opts out of default config",
			tenant:              "tenant-empty",
			relabel:             perTenantWithDefaultFormat,
			inputMetricNames:    []string{"default_drop_metric", "keep_metric"},
			expectedMetricNames: []string{"default_drop_metric", "keep_metric"},
		},
	} {
		t.Run(tcase.name, func(t *testing.T) {
			h := NewHandler(nil, &Options{
				RelabelConfigs: tcase.relabel,
			})

			wreq := prompb.WriteRequest{}
			for _, name := range tcase.inputMetricNames {
				wreq.Timeseries = append(wreq.Timeseries, prompb.TimeSeries{
					Labels:  labelpb.ZLabelsFromPromLabels(labels.FromStrings("__name__", name)),
					Samples: []prompb.Sample{{Timestamp: 0, Value: 1}},
				})
			}

			h.relabel(&wreq, tcase.tenant)

			testutil.Equals(t, len(tcase.expectedMetricNames), len(wreq.Timeseries))
			for i, ts := range wreq.Timeseries {
				gotName := labelpb.ZLabelsToPromLabels(ts.Labels).Get("__name__")
				testutil.Equals(t, tcase.expectedMetricNames[i], gotName)
			}
		})
	}
}

func TestRelabelPerTenantWithSplitTenantLabel(t *testing.T) {
	t.Parallel()

	const tenantLabelName = "thanos_tenant_id"

	dropMetric := func(regex string) block.RelabelConfigs {
		cfgs, err := block.NewRelabelConfigs([]*relabel.Config{{
			SourceLabels: model.LabelNames{"__name__"},
			Action:       relabel.Drop,
			Regex:        relabel.MustNewRegexp(regex),
		}}, nil)
		testutil.Ok(t, err)
		return cfgs
	}

	h := NewHandler(nil, &Options{
		SplitTenantLabelName: tenantLabelName,
		RelabelConfigs: map[string]block.RelabelConfigs{
			"tenant-a":       dropMetric("tenant_a_drop"),
			"header-tenant":  dropMetric("header_drop"),
			"tenant-no-rule": {},
		},
	})

	series := func(name, tenant string) prompb.TimeSeries {
		lbls := labels.FromStrings("__name__", name)
		if tenant != "" {
			lbls = labels.FromStrings("__name__", name, tenantLabelName, tenant)
		}
		return prompb.TimeSeries{
			Labels:  labelpb.ZLabelsFromPromLabels(lbls),
			Samples: []prompb.Sample{{Timestamp: 0, Value: 1}},
		}
	}

	wreq := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{
		// Split label tenant rules apply, not the header tenant's.
		series("tenant_a_drop", "tenant-a"),
		series("header_drop", "tenant-a"),
		// No split label: header tenant rules apply.
		series("header_drop", ""),
		series("tenant_a_drop", ""),
		// Split label tenant without rules is left untouched.
		series("header_drop", "tenant-b"),
		// Split label tenant with empty rules is left untouched.
		series("tenant_a_drop", "tenant-no-rule"),
	}}

	h.relabel(&wreq, "header-tenant")

	var got []string
	for _, ts := range wreq.Timeseries {
		lbls := labelpb.ZLabelsToPromLabels(ts.Labels)
		got = append(got, lbls.Get("__name__")+"/"+lbls.Get(tenantLabelName))
	}
	testutil.Equals(t, []string{
		"header_drop/tenant-a",
		"tenant_a_drop/",
		"header_drop/tenant-b",
		"tenant_a_drop/tenant-no-rule",
	}, got)
}

func TestGetStatsLimitParameter(t *testing.T) {
	t.Parallel()

	t.Run("invalid limit parameter, not integer", func(t *testing.T) {
		r, err := http.NewRequest(http.MethodGet, "http://0:0", nil)
		testutil.Ok(t, err)

		q := r.URL.Query()
		q.Add(LimitStatsQueryParam, "abc")
		r.URL.RawQuery = q.Encode()

		_, err = getStatsLimitParameter(r)
		testutil.NotOk(t, err)
	})
	t.Run("invalid limit parameter, too large", func(t *testing.T) {
		r, err := http.NewRequest(http.MethodGet, "http://0:0", nil)
		testutil.Ok(t, err)

		q := r.URL.Query()
		q.Add(LimitStatsQueryParam, strconv.FormatUint(math.MaxInt+1, 10))
		r.URL.RawQuery = q.Encode()

		_, err = getStatsLimitParameter(r)
		testutil.NotOk(t, err)
	})
	t.Run("not present returns default", func(t *testing.T) {
		r, err := http.NewRequest(http.MethodGet, "http://0:0", nil)
		testutil.Ok(t, err)

		limit, err := getStatsLimitParameter(r)
		testutil.Ok(t, err)
		testutil.Equals(t, limit, DefaultStatsLimit)
	})
	t.Run("if present and valid, the parameter is returned", func(t *testing.T) {
		r, err := http.NewRequest(http.MethodGet, "http://0:0", nil)
		testutil.Ok(t, err)

		const givenLimit = 20

		q := r.URL.Query()
		q.Add(LimitStatsQueryParam, strconv.FormatUint(givenLimit, 10))
		r.URL.RawQuery = q.Encode()

		limit, err := getStatsLimitParameter(r)
		testutil.Ok(t, err)
		testutil.Equals(t, limit, givenLimit)
	})
}

func TestHashringChangeCallsClose(t *testing.T) {
	t.Parallel()

	appendables := []*fakeAppendable{
		{
			appender: newFakeAppender(nil, nil, nil),
		},
		{
			appender: newFakeAppender(nil, nil, nil),
		},
		{
			appender: newFakeAppender(nil, nil, nil),
		},
	}
	allHandlers, _, closeFunc, err := newTestHandlerHashring("hashring_change_calls_close", appendables, 3, AlgorithmHashmod, false)
	testutil.Ok(t, err)
	testutil.Ok(t, closeFunc())

	appendables = appendables[1:]

	_, smallHashring, closeFunc, err := newTestHandlerHashring("hashring_change_calls_close_small", appendables, 2, AlgorithmHashmod, false)
	testutil.Ok(t, err)
	testutil.Ok(t, closeFunc())

	allHandlers[0].Hashring(smallHashring)

	pg := allHandlers[0].peers.(*fakePeersGroup)
	testutil.Assert(t, len(pg.closeCalled) > 0)
}

func TestHandlerEarlyStop(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil, &Options{})
	h.Close()

	err := h.Run()
	testutil.NotOk(t, err)
	testutil.Equals(t, "http: Server closed", err.Error())
}

type hashringSeenTenants struct {
	Hashring

	seenTenants map[string]struct{}
}

func (h *hashringSeenTenants) GetN(tenant string, ts *prompb.TimeSeries, n uint64) (Endpoint, error) {
	if h.seenTenants == nil {
		h.seenTenants = map[string]struct{}{}
	}
	h.seenTenants[tenant] = struct{}{}
	return h.Hashring.GetN(tenant, ts, n)
}

func TestDistributeSeries(t *testing.T) {
	t.Parallel()

	const tenantIDLabelName = "thanos_tenant_id"
	h := NewHandler(nil, &Options{
		SplitTenantLabelName: tenantIDLabelName,
	})

	endpoint := Endpoint{Address: "http://localhost:9090", CapNProtoAddress: "http://localhost:19391"}
	hashring, err := newSimpleHashring([]Endpoint{endpoint})
	require.NoError(t, err)
	hr := &hashringSeenTenants{Hashring: hashring}
	h.Hashring(hr)

	writes, err := h.distributeTimeseriesToReplicas(
		[]uint64{0},
		[]wreqTenantTuple{
			{
				tenant: "foo",
				wreq: &prompb.WriteRequest{
					Timeseries: []prompb.TimeSeries{
						{
							Labels: labelpb.ZLabelsFromPromLabels(labels.FromStrings("a", "b", tenantIDLabelName, "bar")),
						},
						{
							Labels: labelpb.ZLabelsFromPromLabels(labels.FromStrings("b", "a", tenantIDLabelName, "boo")),
						},
					},
				},
			},
		},
	)
	require.NoError(t, err)
	require.Len(t, writes, 1)
	require.Len(t, writes[endpointReplica{endpoint: endpoint, replica: 0}]["bar"].timeSeries, 1)
	require.Len(t, writes[endpointReplica{endpoint: endpoint, replica: 0}]["boo"].timeSeries, 1)

	require.Equal(t, 1, labelpb.ZLabelsToPromLabels(writes[endpointReplica{endpoint: endpoint, replica: 0}]["bar"].timeSeries[0].Labels).Len())
	require.Equal(t, 1, labelpb.ZLabelsToPromLabels(writes[endpointReplica{endpoint: endpoint, replica: 0}]["boo"].timeSeries[0].Labels).Len())

	require.Equal(t, map[string]struct{}{"bar": {}, "boo": {}}, hr.seenTenants)
}

type nopPeerClient struct{}

func (nopPeerClient) RemoteWrite(context.Context, *storepb.WriteRequest, ...grpc.CallOption) (*storepb.WriteResponse, error) {
	return &storepb.WriteResponse{}, nil
}

func (nopPeerClient) Close() error { return nil }

func BenchmarkFanoutForward(b *testing.B) {
	h := NewHandler(nil, &Options{
		ReplicationFactor: 1,
		ForwardTimeout:    time.Minute,
	})
	b.Cleanup(h.Close)

	endpoint := Endpoint{Address: "http://localhost:9090"}
	hashring, err := newSimpleHashring([]Endpoint{endpoint})
	require.NoError(b, err)
	h.peers = &fakePeersGroup{clients: map[Endpoint]*peerWorker{
		endpoint: newPeerWorker(nopPeerClient{}, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0),
	}}
	h.Hashring(hashring)

	params := remoteWriteParams{
		data: []wreqTenantTuple{{
			tenant: "bench",
			wreq:   &prompb.WriteRequest{Timeseries: makeSeriesWithValues(1000)},
		}},
		replicas: []uint64{0},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_, err := h.fanoutForward(b.Context(), params)
		require.NoError(b, err)
	}
}

func TestHandlerSplitTenantLabelLocalWrite(t *testing.T) {
	t.Parallel()

	const tenantIDLabelName = "thanos_tenant_id"

	appendable := &fakeAppendable{
		appender: newFakeAppender(nil, nil, nil),
	}

	h := NewHandler(nil, &Options{
		Endpoint:             "localhost",
		SplitTenantLabelName: tenantIDLabelName,
		ReceiverMode:         RouterIngestor,
		ReplicationFactor:    1,
		ForwardTimeout:       1 * time.Second,
		Writer: NewWriter(
			log.NewNopLogger(),
			newFakeTenantAppendable(appendable),
			&WriterOptions{},
		),
	})
	// Local writes now flow through the peer worker pool, so the handler must be
	// closed to stop its workers.
	t.Cleanup(h.Close)

	// initialize hashring with a single local endpoint matching the handler endpoint to force
	// using local write
	hashring, err := newSimpleHashring([]Endpoint{
		{
			Address: h.options.Endpoint,
		},
	})
	require.NoError(t, err)
	hr := &hashringSeenTenants{Hashring: hashring}
	h.Hashring(hr)

	response, err := h.RemoteWrite(context.Background(), &storepb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels: labelpb.ZLabelsFromPromLabels(
					labels.FromStrings("a", "b", tenantIDLabelName, "bar"),
				),
			},
			{
				Labels: labelpb.ZLabelsFromPromLabels(
					labels.FromStrings("b", "a", tenantIDLabelName, "foo"),
				),
			},
		},
	})

	require.NoError(t, err)
	require.NotNil(t, response)
	require.Equal(t, map[string]struct{}{"bar": {}, "foo": {}}, hr.seenTenants)
}

func TestHandlerFlippingHashrings(t *testing.T) {
	t.Parallel()

	h := NewHandler(log.NewLogfmtLogger(os.Stderr), &Options{})
	t.Cleanup(h.Close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	h1, err := newSimpleHashring([]Endpoint{
		{
			Address: "http://localhost:9090",
		},
	})
	require.NoError(t, err)
	h2, err := newSimpleHashring([]Endpoint{
		{
			Address: "http://localhost:9091",
		},
	})
	require.NoError(t, err)

	h.Hashring(h1)

	var wg sync.WaitGroup

	wg.Add(2)
	go func() {
		defer wg.Done()

		for {
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				return
			}

			_, err := h.handleRequest(ctx, 0, []wreqTenantTuple{
				{
					tenant: "test",
					wreq: &prompb.WriteRequest{
						Timeseries: []prompb.TimeSeries{
							{
								Labels: labelpb.ZLabelsFromPromLabels(labels.FromStrings("foo", "bar")),
								Samples: []prompb.Sample{
									{
										Timestamp: time.Now().Unix(),
										Value:     123,
									},
								},
							},
						},
					},
				},
			})
			require.Error(t, err)
		}
	}()
	go func() {
		defer wg.Done()
		var flipper bool

		for {
			select {
			case <-time.After(200 * time.Millisecond):
			case <-ctx.Done():
				return
			}

			if flipper {
				h.Hashring(h2)
			} else {
				h.Hashring(h1)
			}
			flipper = !flipper
		}
	}()

	<-time.After(1 * time.Second)
	cancel()
	wg.Wait()
}

// TestPeerGroupResetRace exercises peerGroup.reset() (called on the hashring
// reload path under Handler.mtx) concurrently with the p.m-guarded accessors
// that in-flight forward callbacks use (markPeerUnavailable, markPeerAvailable,
// isPeerUp). reset() must take p.m or it races the peerStates map and
// expBackoff. Run with -race to catch the regression.
func TestPeerGroupResetRace(t *testing.T) {
	t.Parallel()

	endpoint := Endpoint{Address: "http://localhost:9090"}
	p := &peerGroup{
		peerStates: make(map[Endpoint]*retryState),
		expBackoff: backoff.Backoff{
			Factor: 2,
			Min:    100 * time.Millisecond,
			Max:    30 * time.Second,
			Jitter: true,
		},
	}

	var wg sync.WaitGroup
	wg.Add(4)

	go func() {
		defer wg.Done()
		for range 1000 {
			p.reset()
		}
	}()
	go func() {
		defer wg.Done()
		for range 1000 {
			p.markPeerUnavailable(endpoint)
		}
	}()
	go func() {
		defer wg.Done()
		for range 1000 {
			p.markPeerAvailable(endpoint)
		}
	}()
	go func() {
		defer wg.Done()
		for range 1000 {
			p.isPeerUp(endpoint)
		}
	}()

	wg.Wait()
}

// fakeAlwaysOverLimitSeriesLimiter is a headSeriesLimiter that always reports the tenant as over limit.
type fakeAlwaysOverLimitSeriesLimiter struct{}

func (f *fakeAlwaysOverLimitSeriesLimiter) QueryMetaMonitoring(_ context.Context) error { return nil }
func (f *fakeAlwaysOverLimitSeriesLimiter) isUnderLimit(_ string) (bool, error)         { return false, nil }

// fakeUnavailableRemoteWriteClient is a WriteableStoreAsyncClient that always returns codes.Unavailable.
type fakeUnavailableRemoteWriteClient struct{}

func (f *fakeUnavailableRemoteWriteClient) RemoteWrite(_ context.Context, _ *storepb.WriteRequest, _ ...grpc.CallOption) (*storepb.WriteResponse, error) {
	return nil, status.Error(codes.Unavailable, "peer unavailable")
}

func (f *fakeUnavailableRemoteWriteClient) RemoteWriteAsync(_ context.Context, _ *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) {
	err := status.Error(codes.Unavailable, "peer unavailable")
	responses <- writeResponse{er: er, err: err, seriesIDs: seriesIDs}
	cb(err)
}

func (f *fakeUnavailableRemoteWriteClient) Close() error { return nil }

// TestRetryAfterHeaderOnActiveSeriesLimitExceeded verifies that the Retry-After header is set
// when a tenant exceeds the active-series limit (429 Too Many Requests).
// synctest.Test controls fake time so t.Parallel() is not used.
func TestRetryAfterHeaderOnActiveSeriesLimitExceeded(t *testing.T) {
	const backoff = 10 * time.Second

	appendable := &fakeAppendable{appender: newFakeAppender(nil, nil, nil)}
	limiter, err := NewLimiter(extkingpin.NewNopConfig(), nil, RouterIngestor, log.NewNopLogger(), 1*time.Second)
	require.NoError(t, err)

	h := NewHandler(log.NewNopLogger(), &Options{
		TenantHeader:      tenancy.DefaultTenantHeader,
		ReplicaHeader:     DefaultReplicaHeader,
		ReplicationFactor: 1,
		ForwardTimeout:    5 * time.Second,
		Writer:            NewWriter(log.NewNopLogger(), newFakeTenantAppendable(appendable), &WriterOptions{}),
		Limiter:           limiter,
		RetryAfterBackoff: backoff,
		RetryAfterJitter:  0,
	})

	// Replace the head series limiter with one that always reports over-limit.
	h.Limiter.headSeriesLimiterMtx.Lock()
	h.Limiter.headSeriesLimiter = &fakeAlwaysOverLimitSeriesLimiter{}
	h.Limiter.headSeriesLimiterMtx.Unlock()

	hashring, err := newSimpleHashring([]Endpoint{{Address: "http://localhost:12345"}})
	require.NoError(t, err)
	h.Hashring(hashring)
	h.options.Endpoint = "http://localhost:12345"

	wreq := &prompb.WriteRequest{Timeseries: makeSeriesWithValues(1)}

	synctest.Test(t, func(t *testing.T) {
		rec, reqErr := makeRequest(h, "test-tenant", wreq)
		require.NoError(t, reqErr)

		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		require.Equal(t, time.Now().UTC().Add(backoff).Format(http.TimeFormat), rec.Header().Get("Retry-After"))
	})
}

// TestRetryAfterHeaderOnQuorumUnavailable verifies that the Retry-After header is set
// when a write fails due to quorum being unavailable (503 Service Unavailable).
// synctest.Test controls fake time so t.Parallel() is not used.
func TestRetryAfterHeaderOnQuorumUnavailable(t *testing.T) {
	const backoff = 10 * time.Second

	appendables := []*fakeAppendable{
		{appender: newFakeAppender(nil, nil, nil)},
		{appender: newFakeAppender(nil, nil, nil)},
		{appender: newFakeAppender(nil, nil, nil)},
	}

	handlers, _, closeFunc, err := newTestHandlerHashring("retry_after_quorum_unavailable", appendables, 3, AlgorithmHashmod, false)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, closeFunc())
		for _, hh := range handlers {
			hh.Close()
		}
	}()

	for _, hh := range handlers {
		hh.options.RetryAfterBackoff = backoff
		hh.options.RetryAfterJitter = 0
	}

	wreq := &prompb.WriteRequest{Timeseries: makeSeriesWithValues(1)}

	synctest.Test(t, func(t *testing.T) {
		// The peer workers must be created and closed inside the bubble: their
		// goroutines only exit on Close(), and they pass work over channels that
		// cannot cross the bubble boundary.
		unavailableClient := newPeerWorker(&fakeUnavailableRemoteWriteClient{}, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0)
		t.Cleanup(unavailableClient.wp.Close)

		// Replace every peer connection with a client that always returns codes.Unavailable,
		// so that quorum (2 out of 3) can never be reached when replicating.
		for _, hh := range handlers {
			pg := hh.peers.(*fakePeersGroup)
			for endpoint := range pg.clients {
				pg.clients[endpoint] = unavailableClient
			}
		}

		for i, hh := range handlers {
			rec, reqErr := makeRequest(hh, "test-tenant", wreq)
			require.NoError(t, reqErr)

			if rec.Code != http.StatusServiceUnavailable {
				// Not all nodes will necessarily return 503 (depends on hashing), skip those that don't.
				continue
			}

			require.Equalf(t, time.Now().UTC().Add(backoff).Format(http.TimeFormat), rec.Header().Get("Retry-After"), "handler %d", i)
		}
	})
}

func TestDetermineRWVersion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		contentType string
		rwVersion   string
		wantVer     int
		wantMode    string
		wantErr     bool
	}{
		{
			name:    "empty headers defaults to v1",
			wantVer: 1,
		},
		{
			name:        "v1 content-type without proto",
			contentType: "application/x-protobuf",
			wantVer:     1,
		},
		{
			name:        "v1 content-type with proto",
			contentType: "application/x-protobuf;proto=prometheus.WriteRequest",
			wantVer:     1,
		},
		{
			name:        "v2 default mode",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request",
			wantVer:     2,
		},
		{
			name:        "v2 explicit mode=none",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=none",
			wantVer:     2,
			wantMode:    "none",
		},
		{
			name:        "v2 mode=stateless",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless",
			wantVer:     2,
			wantMode:    "stateless",
		},
		{
			name:        "v2 mode=stateless-st",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless-st",
			wantVer:     2,
			wantMode:    "stateless-st",
		},
		{
			name:        "v2 RFC 9110 whitespace, uppercase params, quoted values, reordered",
			contentType: `application/x-protobuf; MODE="stateless-st"; PROTO="io.prometheus.write.v2.Request"`,
			wantVer:     2,
			wantMode:    "stateless-st",
		},
		{
			name:      "v2 version header without content-type fails",
			rwVersion: "2.0.0",
			wantErr:   true,
		},
		{
			name:        "unsupported media type",
			contentType: "application/json",
			wantErr:     true,
		},
		{
			name:        "unsupported proto",
			contentType: "application/x-protobuf;proto=unsupported.Message",
			wantErr:     true,
		},
		{
			name:        "empty proto",
			contentType: "application/x-protobuf;proto=",
			wantErr:     true,
		},
		{
			name:        "unsupported mode",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=unknown",
			wantErr:     true,
		},
		{
			name:        "empty mode",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=",
			wantErr:     true,
		},
		{
			name:        "mode on v1 rejected",
			contentType: "application/x-protobuf;proto=prometheus.WriteRequest;mode=stateless",
			wantErr:     true,
		},
		{
			name:        "mode without proto rejected",
			contentType: "application/x-protobuf;mode=stateless",
			wantErr:     true,
		},
		{
			name:        "unknown parameter rejected",
			contentType: "application/x-protobuf;proto=io.prometheus.write.v2.Request;unknown=param",
			wantErr:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/receive", nil)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			if tc.rwVersion != "" {
				req.Header.Set("X-Prometheus-Remote-Write-Version", tc.rwVersion)
			}
			gotVer, gotMode, err := determineRWVersion(req)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantVer, gotVer)
			require.Equal(t, tc.wantMode, gotMode)
		})
	}
}

func TestReceiveHTTP_RW2NegotiationAndStatus(t *testing.T) {
	t.Parallel()

	validV2Req := &writev2.Request{
		Symbols: []string{"", "__name__", "test_metric"},
		Timeseries: []writev2.TimeSeries{
			{
				LabelsRefs: []uint32{1, 2},
				Samples:    []writev2.Sample{{Timestamp: 100, Value: 1.5}},
			},
		},
	}
	rawV2, err := proto.Marshal(validV2Req)
	require.NoError(t, err)
	compressedV2 := snappy.Encode(nil, rawV2)

	t.Run("unsupported content-encoding returns 415 with Accept-Encoding", func(t *testing.T) {
		appendables := []*fakeAppendable{{appender: newFakeAppender(nil, nil, nil)}}
		handlers, _, closeFunc, err := newTestHandlerHashring("rw2_encoding", appendables, 1, AlgorithmHashmod, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, closeFunc())
			for _, hh := range handlers {
				hh.Close()
			}
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/receive", bytes.NewReader([]byte("corrupt")))
		req.Header.Set(handlers[0].options.TenantHeader, "test-tenant")
		req.Header.Set("Content-Encoding", "gzip")
		req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")

		rec := httptest.NewRecorder()
		handlers[0].receiveHTTP(rec, req)
		require.Equal(t, http.StatusUnsupportedMediaType, rec.Code)
		require.Equal(t, "snappy", rec.Header().Get("Accept-Encoding"))
	})

	t.Run("unsupported content-type returns 415 with Accept", func(t *testing.T) {
		appendables := []*fakeAppendable{{appender: newFakeAppender(nil, nil, nil)}}
		handlers, _, closeFunc, err := newTestHandlerHashring("rw2_ct", appendables, 1, AlgorithmHashmod, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, closeFunc())
			for _, hh := range handlers {
				hh.Close()
			}
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/receive", bytes.NewReader(compressedV2))
		req.Header.Set(handlers[0].options.TenantHeader, "test-tenant")
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=unknown")

		rec := httptest.NewRecorder()
		handlers[0].receiveHTTP(rec, req)
		require.Equal(t, http.StatusUnsupportedMediaType, rec.Code)
		require.Contains(t, rec.Header().Get("Accept"), "application/x-protobuf;proto=io.prometheus.write.v2.Request")
	})

	t.Run("valid v2 write returns 204 and written headers", func(t *testing.T) {
		appendables := []*fakeAppendable{{appender: newFakeAppender(nil, nil, nil)}}
		handlers, _, closeFunc, err := newTestHandlerHashring("rw2_204", appendables, 1, AlgorithmHashmod, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, closeFunc())
			for _, hh := range handlers {
				hh.Close()
			}
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/receive", bytes.NewReader(compressedV2))
		req.Header.Set(handlers[0].options.TenantHeader, "test-tenant")
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")

		rec := httptest.NewRecorder()
		handlers[0].receiveHTTP(rec, req)
		require.Equal(t, http.StatusNoContent, rec.Code)
		stats, err := remote.ParseWriteResponseStats(rec.Result())
		require.NoError(t, err)
		require.Equal(t, remote.WriteResponseStats{Samples: 1, Confirmed: true}, stats)
	})

	t.Run("v2 conflict error returns 400 and zero written headers", func(t *testing.T) {
		conflictErrFn := func() error { return storage.ErrOutOfOrderSample }
		appendables := []*fakeAppendable{{appender: newFakeAppender(conflictErrFn, nil, nil)}}
		handlers, _, closeFunc, err := newTestHandlerHashring("rw2_conflict_400", appendables, 1, AlgorithmHashmod, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, closeFunc())
			for _, hh := range handlers {
				hh.Close()
			}
		})

		req := httptest.NewRequest(http.MethodPost, "/api/v1/receive", bytes.NewReader(compressedV2))
		req.Header.Set(handlers[0].options.TenantHeader, "test-tenant")
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")

		rec := httptest.NewRecorder()
		handlers[0].receiveHTTP(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		stats, err := remote.ParseWriteResponseStats(rec.Result())
		require.NoError(t, err)
		require.Equal(t, remote.WriteResponseStats{Confirmed: true}, stats)
	})
}

func TestTranslateV2ToV1Validation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		mode    string
		req     writev2.Request
		wantErr string
	}{
		{
			name: "valid sample request",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "http_requests_total", "job", "api"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2, 3, 4},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 42}},
					},
				},
			},
		},
		{
			name: "empty symbols table with timeseries rejected",
			req: writev2.Request{
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{0, 1},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
					},
				},
			},
			wantErr: "symbol table must start with an empty string",
		},
		{
			name: "invalid UTF-8 symbol rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "bad\xffname"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
					},
				},
			},
			wantErr: "invalid UTF-8 in symbol table",
		},
		{
			name: "odd labels_refs rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2, 1},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
					},
				},
			},
			wantErr: "invalid labels_refs length",
		},
		{
			name: "out-of-bounds metadata ref rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Metadata:   writev2.Metadata{HelpRef: 99},
					},
				},
			},
			wantErr: "metadata symbol reference out of bounds",
		},
		{
			name: "out-of-bounds label ref rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 99},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
					},
				},
			},
			wantErr: "label symbol reference out of bounds",
		},
		{
			name: "missing __name__ label rejected",
			req: writev2.Request{
				Symbols: []string{"", "job", "api"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
					},
				},
			},
			wantErr: "time series missing __name__ label",
		},
		{
			name: "metadata-only timeseries rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_GAUGE},
					},
				},
			},
			wantErr: "time series must contain at least one sample, histogram, or exemplar",
		},
		{
			name: "mixed float samples and histograms rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Histograms: []writev2.Histogram{{Timestamp: 1000}},
					},
				},
			},
			wantErr: "time series cannot contain both float samples and histograms",
		},
		{
			name: "exemplar-only timeseries allowed in default mode",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up", "trace_id", "abc"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Exemplars:  []writev2.Exemplar{{LabelsRefs: []uint32{3, 4}, Timestamp: 1000, Value: 1}},
					},
				},
			},
		},
		{
			name: "exemplar-only timeseries rejected in stateless mode",
			mode: rwModeStateless,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up", "trace_id", "abc"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Exemplars:  []writev2.Exemplar{{LabelsRefs: []uint32{3, 4}, Timestamp: 1000, Value: 1}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_COUNTER},
					},
				},
			},
			wantErr: "time series must contain at least one sample or histogram in stateless mode",
		},
		{
			name: "untyped metadata rejected in stateless mode",
			mode: rwModeStateless,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_UNSPECIFIED},
					},
				},
			},
			wantErr: "metadata metric type must be specified in stateless mode",
		},
		{
			name: "float samples with histogram metadata rejected in stateless mode",
			mode: rwModeStateless,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "hist_bucket"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_HISTOGRAM},
					},
				},
			},
			wantErr: "classic histogram float samples are not allowed with histogram metadata in stateless mode",
		},
		{
			name: "histograms with non-histogram metadata rejected in stateless mode",
			mode: rwModeStateless,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "hist"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Histograms: []writev2.Histogram{{Timestamp: 1000}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_GAUGE},
					},
				},
			},
			wantErr: "histograms require histogram or gaugehistogram metadata in stateless mode",
		},
		{
			name: "counter without start_timestamp rejected in stateless-st mode",
			mode: rwModeStatelessST,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "requests_total"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_COUNTER},
					},
				},
			},
			wantErr: "sample missing start_timestamp in stateless-st mode",
		},
		{
			name: "summary _sum without start_timestamp rejected in stateless-st mode",
			mode: rwModeStatelessST,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "rpc_duration_seconds_sum"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_SUMMARY},
					},
				},
			},
			wantErr: "sample missing start_timestamp in stateless-st mode",
		},
		{
			name: "histogram without start_timestamp rejected in stateless-st mode",
			mode: rwModeStatelessST,
			req: writev2.Request{
				Symbols: []string{"", "__name__", "hist"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Histograms: []writev2.Histogram{{Sum: 1, Timestamp: 1000}},
						Metadata:   writev2.Metadata{Type: writev2.Metadata_METRIC_TYPE_HISTOGRAM},
					},
				},
			},
			wantErr: "histogram sample missing start_timestamp in stateless-st mode",
		},
		{
			name: "invalid exemplar labels rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "up", "trace_id", "abc"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Samples:    []writev2.Sample{{Timestamp: 1000, Value: 1}},
						Exemplars:  []writev2.Exemplar{{LabelsRefs: []uint32{3, 4, 3, 4}, Timestamp: 1000, Value: 1}},
					},
				},
			},
			wantErr: "invalid exemplar labels",
		},
		{
			name: "invalid histogram count mismatch rejected",
			req: writev2.Request{
				Symbols: []string{"", "__name__", "hist"},
				Timeseries: []writev2.TimeSeries{
					{
						LabelsRefs: []uint32{1, 2},
						Histograms: []writev2.Histogram{
							{
								Count:          &writev2.Histogram_CountInt{CountInt: 999},
								Sum:            10,
								Schema:         0,
								PositiveSpans:  []writev2.BucketSpan{{Offset: 0, Length: 1}},
								PositiveDeltas: []int64{1},
								Timestamp:      1000,
							},
						},
					},
				},
			},
			wantErr: "invalid histogram",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := translateV2ToV1(tc.req, tc.mode)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// Recommended CLI invocation:
//
//	export bench=translateV2ToV1 && go test -tags=slicelabels ./pkg/receive/... \
//		-run '^$' -bench '^BenchmarkTranslateV2ToV1$' \
//		-benchtime 1s -count 6 -cpu 2 -timeout 999m -benchmem \
//		| tee ${bench}.txt
func BenchmarkTranslateV2ToV1(b *testing.B) {
	symbols := []string{"", "__name__", "http_requests_total", "help text", "requests", "trace_id", "abc123def456"}
	baseRefs := []uint32{1, 2}
	for i := range 9 {
		symbols = append(symbols, fmt.Sprintf("label_name_%d", i), fmt.Sprintf("label_value_%d", i))
		baseRefs = append(baseRefs, uint32(len(symbols)-2), uint32(len(symbols)-1))
	}

	ts := make([]writev2.TimeSeries, 500)
	for i := range ts {
		ts[i] = writev2.TimeSeries{
			LabelsRefs: baseRefs,
			Samples:    []writev2.Sample{{StartTimestamp: 100, Timestamp: 1000, Value: float64(i)}},
			Exemplars:  []writev2.Exemplar{{LabelsRefs: []uint32{5, 6}, Timestamp: 1000, Value: 1}},
			Metadata: writev2.Metadata{
				Type:    writev2.Metadata_METRIC_TYPE_COUNTER,
				HelpRef: 3,
				UnitRef: 4,
			},
		}
	}
	req := writev2.Request{
		Symbols:    symbols,
		Timeseries: ts,
	}

	for _, mode := range []string{rwModeNone, rwModeStatelessST} {
		b.Run("mode="+mode, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				_, err := translateV2ToV1(req, mode)
				require.NoError(b, err)
			}
		})
	}
}
