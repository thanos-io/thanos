// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package receive

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/thanos-io/thanos/pkg/extkingpin"
	"github.com/thanos-io/thanos/pkg/receive/writecapnp"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/thanos-io/thanos/pkg/store/storepb/prompb"
	"github.com/thanos-io/thanos/pkg/tenancy"
)

// newLocalWriteHandler builds a Handler backed by the *real* peerGroup (not the
// fakePeersGroup used elsewhere in the tests) so that the local write path goes
// through localAsyncWriter.
func newLocalWriteHandler(t *testing.T, endpoints []Endpoint, apps []*fakeAppendable) *Handler {
	t.Helper()
	require.Len(t, apps, 1, "only the local appendable is wired; remote nodes are not dialable in this test")

	logger := log.NewNopLogger()
	limiter, err := NewLimiter(extkingpin.NewNopConfig(), nil, RouterIngestor, log.NewNopLogger(), 1*time.Second)
	require.NoError(t, err)

	h := NewHandler(logger, &Options{
		TenantHeader:        tenancy.DefaultTenantHeader,
		ReplicaHeader:       DefaultReplicaHeader,
		ReplicationFactor:   1,
		ForwardTimeout:      5 * time.Minute,
		Endpoint:            endpoints[0].Address,
		Writer:              NewWriter(logger, newFakeTenantAppendable(apps[0]), &WriterOptions{}),
		Limiter:             limiter,
		ReplicationProtocol: ProtobufReplication,
	})

	cfg := []HashringConfig{{Hashring: "test", Endpoints: endpoints}}
	hashring, err := NewMultiHashring(AlgorithmHashmod, 1, cfg, prometheus.NewRegistry())
	require.NoError(t, err)
	h.Hashring(hashring)

	return h
}

// TestLocalAsyncWriterRemoteWritePersists ensures localAsyncWriter actually
// writes the request to the underlying TSDB.
func TestLocalAsyncWriterRemoteWritePersists(t *testing.T) {
	t.Parallel()

	fa := newFakeAppender(nil, nil, nil)
	app := &fakeAppendable{appender: fa}
	w := NewWriter(log.NewNopLogger(), newFakeTenantAppendable(app), &WriterOptions{})
	lw := &localAsyncWriter{w: w}

	series := makeSeriesWithValues(5)
	resp, err := lw.RemoteWrite(context.Background(), &storepb.WriteRequest{
		TimeseriesTenantData: []storepb.TimeSeriesTenantTuple{
			{Tenant: "tenant-a", Timeseries: series},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, resp, "RemoteWrite must return a non-nil response on success")

	for _, ts := range series {
		lset := labelpb.ZLabelsToPromLabels(ts.Labels)
		require.Lenf(t, fa.Get(lset), len(ts.Samples), "series %s was not persisted locally", lset.String())
	}
}

// TestLocalAsyncWriterRemoteWritePropagatesError ensures a local write failure
// surfaces as an error to the caller. A no-op RemoteWrite would mask backend
// errors and make the handler return a success code while losing data.
func TestLocalAsyncWriterRemoteWritePropagatesError(t *testing.T) {
	t.Parallel()

	app := &fakeAppendable{
		appender:    newFakeAppender(nil, nil, nil),
		appenderErr: func() error { return errors.New("appender unavailable") },
	}
	w := NewWriter(log.NewNopLogger(), newFakeTenantAppendable(app), &WriterOptions{})
	lw := &localAsyncWriter{w: w}

	_, err := lw.RemoteWrite(context.Background(), &storepb.WriteRequest{
		TimeseriesTenantData: []storepb.TimeSeriesTenantTuple{
			{Tenant: "tenant-a", Timeseries: makeSeriesWithValues(1)},
		},
	})
	require.Error(t, err)
}

// TestReceiveLocalWritePersistsEndToEnd drives a full HTTP remote-write request
// through a single-node receiver whose only hashring member is itself. This is
// the real local-write path (peerGroup.getConnection -> localAsyncWriter) that
// the existing test harness mocks away.
func TestReceiveLocalWritePersistsEndToEnd(t *testing.T) {
	t.Parallel()

	fa := newFakeAppender(nil, nil, nil)
	app := &fakeAppendable{appender: fa}
	h := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{app})
	defer h.Close()

	series := makeSeriesWithValues(10)
	rec, err := makeRequest(h, "tenant-a", &prompb.WriteRequest{Timeseries: series})
	require.NoError(t, err)
	require.Equalf(t, http.StatusOK, rec.Code, "unexpected status; body: %s", rec.Body.String())

	for _, ts := range series {
		lset := labelpb.ZLabelsToPromLabels(ts.Labels)
		require.Lenf(t, fa.Get(lset), len(ts.Samples), "series %s was not persisted locally", lset.String())
	}
}

// TestReceiveLocalWriteReportsFailureWhenLocalWriteFails verifies the headline
// promise of the commit: when the local write fails the handler must return a
// non-2xx status instead of pretending the write succeeded.
func TestReceiveLocalWriteReportsFailureWhenLocalWriteFails(t *testing.T) {
	t.Parallel()

	app := &fakeAppendable{
		appender:    newFakeAppender(nil, nil, nil),
		appenderErr: func() error { return errors.New("appender unavailable") },
	}
	h := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{app})
	defer h.Close()

	rec, err := makeRequest(h, "tenant-a", &prompb.WriteRequest{Timeseries: makeSeriesWithValues(3)})
	require.NoError(t, err)
	require.NotEqualf(t, http.StatusOK, rec.Code, "local write failed but handler returned OK; body: %s", rec.Body.String())
}

// TestReceiveLocalWriteConflictReturns409 verifies a conflict from the local TSDB
// (e.g. an out-of-bounds sample) is surfaced as HTTP 409, not 503. localAsyncWriter
// wraps the writer error with fmt.Errorf("writing locally: %w", err); the status
// classifier resolves the cause with errors.Cause (github.com/pkg/errors), which
// follows Cause() but NOT the %w chain of fmt.Errorf, so the conflict sentinel is
// lost and the handler degrades the response to 503. Wrapping with errors.Wrap
// instead preserves the Cause() chain that writeErrors/isConflict rely on.
func TestReceiveLocalWriteConflictReturns409(t *testing.T) {
	t.Parallel()

	app := &fakeAppendable{
		appender: newFakeAppender(func() error { return storage.ErrOutOfBounds }, nil, nil),
	}
	h := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{app})
	defer h.Close()

	rec, err := makeRequest(h, "tenant-a", &prompb.WriteRequest{Timeseries: makeSeriesWithValues(3)})
	require.NoError(t, err)
	require.Equalf(t, http.StatusConflict, rec.Code, "local conflict should map to 409; body: %s", rec.Body.String())
}

// recordingWriteClient wraps a localAsyncWriter and records every WriteRequest it
// receives, so a test can assert how many writes the fanout collapsed into and
// which tenant data each carried.
type recordingWriteClient struct {
	lw   *localAsyncWriter
	mu   sync.Mutex
	reqs []*storepb.WriteRequest
}

func (c *recordingWriteClient) RemoteWrite(ctx context.Context, in *storepb.WriteRequest, opts ...grpc.CallOption) (*storepb.WriteResponse, error) {
	c.mu.Lock()
	c.reqs = append(c.reqs, in)
	c.mu.Unlock()
	return c.lw.RemoteWrite(ctx, in, opts...)
}

func (c *recordingWriteClient) RemoteWriteAsync(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) {
	_, err := c.RemoteWrite(ctx, in)
	responses <- writeResponse{er: er, err: err, seriesIDs: seriesIDs}
	cb(err)
}

func (c *recordingWriteClient) TryRemoteWriteAsync(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) bool {
	c.RemoteWriteAsync(ctx, in, er, seriesIDs, responses, cb)
	return true
}

func (c *recordingWriteClient) Close() error { return nil }

// singleClientPeers is a peersContainer that hands the same client to every
// endpoint, letting a test observe the writes a handler emits.
type singleClientPeers struct{ c WriteableStoreAsyncClient }

func (p *singleClientPeers) getConnection(context.Context, Endpoint) (WriteableStoreAsyncClient, error) {
	return p.c, nil
}
func (p *singleClientPeers) close(Endpoint) error         { return nil }
func (p *singleClientPeers) markPeerUnavailable(Endpoint) {}
func (p *singleClientPeers) markPeerAvailable(Endpoint)   {}
func (p *singleClientPeers) reset()                       {}
func (p *singleClientPeers) Close() error                 { return nil }

// TestReceiveMultiTenantSplitWritesOnce drives a single remote-write request
// whose series belong to two tenants (resolved via the split-tenant label)
// through the handler with multi-tenant writes enabled and asserts the fanout splits the data per tenant but
// emits exactly one write to the destination carrying both tenants.
func TestReceiveMultiTenantSplitWritesOnce(t *testing.T) {
	t.Parallel()

	const tenantLabel = "thanos_tenant_id"

	fa := newFakeAppender(nil, nil, nil)
	app := &fakeAppendable{appender: fa}
	h := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{app})
	defer h.Close()

	h.splitTenantLabelName = tenantLabel
	h.options.MultiTenantWrites = true
	rec := &recordingWriteClient{lw: &localAsyncWriter{w: h.writer}}
	h.peers = &singleClientPeers{c: rec}

	mkSeries := func(tenant, metric string, val float64) prompb.TimeSeries {
		return prompb.TimeSeries{
			Labels:  labelpb.ZLabelsFromPromLabels(labels.FromStrings("__name__", metric, tenantLabel, tenant)),
			Samples: []prompb.Sample{{Value: val, Timestamp: 10}},
		}
	}

	wreq := &prompb.WriteRequest{Timeseries: []prompb.TimeSeries{
		mkSeries("tenant-a", "metric_a", 1),
		mkSeries("tenant-b", "metric_b", 2),
		mkSeries("tenant-a", "metric_c", 3),
	}}

	httpRec, err := makeRequest(h, "default", wreq)
	require.NoError(t, err)
	require.Equalf(t, http.StatusOK, httpRec.Code, "unexpected status; body: %s", httpRec.Body.String())

	require.Len(t, rec.reqs, 1)

	gotByTenant := map[string][]string{}
	for _, tup := range rec.reqs[0].TimeseriesTenantData {
		for _, ts := range tup.Timeseries {
			lset := labelpb.ZLabelsToPromLabels(ts.Labels)
			require.Empty(t, lset.Get(tenantLabel), "split tenant label must be stripped from forwarded series")
			gotByTenant[tup.Tenant] = append(gotByTenant[tup.Tenant], lset.Get("__name__"))
		}
	}
	require.Len(t, gotByTenant, 2)
	require.ElementsMatch(t, []string{"metric_a", "metric_c"}, gotByTenant["tenant-a"])
	require.ElementsMatch(t, []string{"metric_b"}, gotByTenant["tenant-b"])

	for _, metric := range []string{"metric_a", "metric_b", "metric_c"} {
		require.Lenf(t, fa.Get(labels.FromStrings("__name__", metric)), 1, "series %s was not persisted exactly once", metric)
	}
}

// tenantAppendables is a TenantStorage with a separate appendable for each tenant.
type tenantAppendables map[string]*fakeAppendable

func (t tenantAppendables) TenantAppendable(tenant string) (Appendable, error) {
	app, ok := t[tenant]
	if !ok {
		return nil, errors.Errorf("unexpected tenant %q", tenant)
	}
	return app, nil
}

// legacyWriteClient behaves like a Receiver up to v0.42: it only knows the single-tenant
// fields of the request and ignores the multi-tenant one.
type legacyWriteClient struct {
	recordingWriteClient
	w *Writer
	// saturated makes the client accept only the first non-blocking write.
	saturated bool
	// blocking is the number of writes that were submitted through RemoteWriteAsync.
	blocking int
}

func (c *legacyWriteClient) write(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) {
	c.reqs = append(c.reqs, in)

	err := c.w.Write(ctx, in.Tenant, in.Timeseries)
	responses <- writeResponse{er: er, err: err, seriesIDs: seriesIDs}
	cb(err)
}

func (c *legacyWriteClient) RemoteWriteAsync(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.blocking++
	c.write(ctx, in, er, seriesIDs, responses, cb)
}

func (c *legacyWriteClient) TryRemoteWriteAsync(ctx context.Context, in *storepb.WriteRequest, er endpointReplica, seriesIDs []int, responses chan writeResponse, cb func(error)) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.saturated && len(c.reqs) > 0 {
		return false
	}
	c.write(ctx, in, er, seriesIDs, responses, cb)
	return true
}

// TestReceiveForwardsToLegacyReceivers ensures that Receivers which do not know the
// multi-tenant request field store all forwarded series, so rolling upgrades are safe.
func TestReceiveForwardsToLegacyReceivers(t *testing.T) {
	t.Parallel()

	const tenantLabel = "thanos_tenant_id"

	for _, tc := range []struct {
		name              string
		multiTenantWrites bool
		saturated         bool
		tenants           []string
		expBlocking       int
	}{
		{name: "single tenant", tenants: []string{"tenant-a"}},
		{name: "single tenant with multi-tenant writes enabled", multiTenantWrites: true, tenants: []string{"tenant-a"}},
		{name: "multiple tenants", tenants: []string{"tenant-a", "tenant-b", "tenant-c"}},
		{name: "multiple tenants with a saturated peer", saturated: true, tenants: []string{"tenant-a", "tenant-b", "tenant-c"}, expBlocking: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			apps := tenantAppendables{}
			wreq := &prompb.WriteRequest{}
			for _, tenant := range tc.tenants {
				apps[tenant] = &fakeAppendable{appender: newFakeAppender(nil, nil, nil)}
				wreq.Timeseries = append(wreq.Timeseries, prompb.TimeSeries{
					Labels:  labelpb.ZLabelsFromPromLabels(labels.FromStrings("__name__", "metric", tenantLabel, tenant)),
					Samples: []prompb.Sample{{Value: 1, Timestamp: 10}},
				})
			}

			h := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{{}})
			defer h.Close()
			h.splitTenantLabelName = tenantLabel
			h.options.MultiTenantWrites = tc.multiTenantWrites
			legacy := &legacyWriteClient{w: NewWriter(log.NewNopLogger(), apps, &WriterOptions{}), saturated: tc.saturated}
			h.peers = &singleClientPeers{c: legacy}

			rec, err := makeRequest(h, "default", wreq)
			require.NoError(t, err)
			require.Equalf(t, http.StatusOK, rec.Code, "unexpected status; body: %s", rec.Body.String())

			require.Len(t, legacy.reqs, len(tc.tenants))
			require.Equal(t, tc.expBlocking, legacy.blocking)
			for _, req := range legacy.reqs {
				// The Cap'n Proto client switches to the multi-tenant wire format if this is set.
				require.Empty(t, req.TimeseriesTenantData)
			}
			for tenant, app := range apps {
				require.Lenf(t, app.appender.(*fakeAppender).Get(labels.FromStrings("__name__", "metric")), 1, "series of %s was lost", tenant)
			}
		})
	}
}

// newCapNProtoTestClient returns a client connected to a Cap'n Proto server that writes to the given storage.
func newCapNProtoTestClient(t *testing.T, storage TenantStorage) peerClient {
	t.Helper()

	logger := log.NewNopLogger()
	listener := bufconn.Listen(1024)
	srv := NewCapNProtoServer(listener, NewCapNProtoHandler(prometheus.NewRegistry(), logger, NewCapNProtoWriter(logger, storage, nil), newNopLimiter(t)), logger)
	go func() { _ = srv.ListenAndServe() }()
	client := writecapnp.NewRemoteWriteClient(listener, logger)
	t.Cleanup(func() {
		require.NoError(t, client.Close())
		require.NoError(t, listener.Close())
		srv.Shutdown()
	})
	return client
}

// newProtobufTestClient returns a client connected to a gRPC server that serves the given store.
func newProtobufTestClient(t *testing.T, store storepb.WriteableStoreServer) peerClient {
	t.Helper()

	listener := bufconn.Listen(1024)
	srv := grpc.NewServer()
	storepb.RegisterWriteableStoreServer(srv, store)
	go func() { _ = srv.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	require.NoError(t, err)
	client := newProtobufPeer(conn)
	t.Cleanup(func() {
		require.NoError(t, client.Close())
		srv.Stop()
	})
	return client
}

// recordingPeerClient records the requests sent through the wrapped client.
type recordingPeerClient struct {
	peerClient
	mu   sync.Mutex
	reqs []*storepb.WriteRequest
}

func (c *recordingPeerClient) RemoteWrite(ctx context.Context, in *storepb.WriteRequest, opts ...grpc.CallOption) (*storepb.WriteResponse, error) {
	c.mu.Lock()
	c.reqs = append(c.reqs, in)
	c.mu.Unlock()
	return c.peerClient.RemoteWrite(ctx, in, opts...)
}

// TestReceiveForwardsMultiTenantWrites ensures that the data of multiple tenants forwarded in a
// single request over the wire is stored under the right tenants, for both replication protocols.
func TestReceiveForwardsMultiTenantWrites(t *testing.T) {
	t.Parallel()

	const tenantLabel = "thanos_tenant_id"

	for _, protocol := range []ReplicationProtocol{ProtobufReplication, CapNProtoReplication} {
		t.Run(string(protocol), func(t *testing.T) {
			t.Parallel()

			tenants := []string{"tenant-a", "tenant-b", "tenant-c"}
			apps := tenantAppendables{}
			wreq := &prompb.WriteRequest{}
			for _, tenant := range tenants {
				apps[tenant] = &fakeAppendable{appender: newFakeAppender(nil, nil, nil)}
				wreq.Timeseries = append(wreq.Timeseries, prompb.TimeSeries{
					Labels:  labelpb.ZLabelsFromPromLabels(labels.FromStrings("__name__", "metric_of_"+tenant, tenantLabel, tenant)),
					Samples: []prompb.Sample{{Value: 1, Timestamp: 10}},
				})
			}

			var client peerClient
			if protocol == CapNProtoReplication {
				client = newCapNProtoTestClient(t, apps)
			} else {
				receiver := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{{}})
				t.Cleanup(receiver.Close)
				receiver.receiverMode = RouterIngestor
				local := newPeerWorker(&localAsyncWriter{w: NewWriter(log.NewNopLogger(), apps, &WriterOptions{})}, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0)
				t.Cleanup(local.wp.Close)
				receiver.peers = &singleClientPeers{c: local}
				client = newProtobufTestClient(t, receiver)
			}

			router := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{{}})
			t.Cleanup(router.Close)
			router.splitTenantLabelName = tenantLabel
			router.options.MultiTenantWrites = true
			recorder := &recordingPeerClient{peerClient: client}
			peer := newPeerWorker(recorder, prometheus.NewHistogram(prometheus.HistogramOpts{}), 1, 0)
			t.Cleanup(peer.wp.Close)
			router.peers = &singleClientPeers{c: peer}

			rec, err := makeRequest(router, "default", wreq)
			require.NoError(t, err)
			require.Equalf(t, http.StatusOK, rec.Code, "unexpected status; body: %s", rec.Body.String())

			require.Len(t, recorder.reqs, 1)
			require.Len(t, recorder.reqs[0].TimeseriesTenantData, len(tenants))
			for _, tenant := range tenants {
				for _, other := range tenants {
					expSamples := 0
					if tenant == other {
						expSamples = 1
					}
					got := apps[tenant].appender.(*fakeAppender).Get(labels.FromStrings("__name__", "metric_of_"+other))
					require.Lenf(t, got, expSamples, "series of %s stored under %s", other, tenant)
				}
			}
		})
	}
}

// TestMultiTenantWriteIsolatesTenants ensures that a failing tenant neither prevents the data of
// the other tenants from being written nor hides that another tenant's write has to be retried.
func TestMultiTenantWriteIsolatesTenants(t *testing.T) {
	t.Parallel()

	conflict := func() *fakeAppendable {
		return &fakeAppendable{appender: newFakeAppender(func() error { return storage.ErrOutOfBounds }, nil, nil)}
	}
	notReady := func() *fakeAppendable {
		// Use the error of the actual storage, as that is what an unready tenant returns in production.
		return &fakeAppendable{appenderErr: func() error {
			_, err := (&ReadyStorage{}).Appender(context.Background())
			return err
		}}
	}
	errCommit := errors.New("failed to commit")
	internal := func() *fakeAppendable {
		return &fakeAppendable{appender: newFakeAppender(nil, func() error { return errCommit }, nil)}
	}
	conflictAndInternal := func() *fakeAppendable {
		return &fakeAppendable{appender: newFakeAppender(func() error { return storage.ErrOutOfBounds }, func() error { return errCommit }, nil)}
	}

	for _, tc := range []struct {
		name     string
		failing  []*fakeAppendable
		expCause error
		expCode  codes.Code
	}{
		{name: "conflict", failing: []*fakeAppendable{conflict()}, expCause: errConflict, expCode: codes.AlreadyExists},
		{name: "not ready", failing: []*fakeAppendable{notReady()}, expCause: errNotReady, expCode: codes.Unavailable},
		{name: "internal", failing: []*fakeAppendable{internal()}, expCause: errCommit, expCode: codes.Internal},
		{name: "conflict and internal of the same tenant", failing: []*fakeAppendable{conflictAndInternal()}, expCause: errConflict, expCode: codes.AlreadyExists},
		{name: "conflict before internal", failing: []*fakeAppendable{conflict(), internal()}, expCause: errCommit, expCode: codes.Internal},
		{name: "internal before conflict", failing: []*fakeAppendable{internal(), conflict()}, expCause: errCommit, expCode: codes.Internal},
		{name: "conflict before not ready", failing: []*fakeAppendable{conflict(), notReady()}, expCause: errNotReady, expCode: codes.Unavailable},
		{name: "not ready before conflict", failing: []*fakeAppendable{notReady(), conflict()}, expCause: errNotReady, expCode: codes.Unavailable},
	} {
		for _, path := range []string{"local", "ingestor", "capnproto"} {
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				healthy := newFakeAppender(nil, nil, nil)
				apps := tenantAppendables{"healthy": {appender: healthy}}
				req := &storepb.WriteRequest{}
				for i, app := range tc.failing {
					tenant := string(rune('a' + i))
					apps[tenant] = app
					req.TimeseriesTenantData = append(req.TimeseriesTenantData, storepb.TimeSeriesTenantTuple{Tenant: tenant, Timeseries: makeSeriesWithValues(1)})
				}
				series := makeSeriesWithValues(1)
				req.TimeseriesTenantData = append(req.TimeseriesTenantData, storepb.TimeSeriesTenantTuple{Tenant: "healthy", Timeseries: series})
				w := NewWriter(log.NewNopLogger(), apps, &WriterOptions{})

				switch path {
				case "local":
					_, err := (&localAsyncWriter{w: w}).RemoteWrite(t.Context(), req)
					require.Equal(t, tc.expCause, errors.Cause(err))
				case "capnproto":
					expCode := tc.expCode
					if expCode == codes.Internal {
						// The client reports internal errors of the peer as unavailable.
						expCode = codes.Unavailable
					}
					_, err := newCapNProtoTestClient(t, apps).RemoteWrite(t.Context(), req)
					require.Equal(t, expCode, status.Code(err))
				case "ingestor":
					h := newLocalWriteHandler(t, []Endpoint{newUniqueEndpoint()}, []*fakeAppendable{{}})
					defer h.Close()
					h.receiverMode = IngestorOnly
					h.writer = w
					_, err := h.RemoteWrite(t.Context(), req)
					require.Equal(t, tc.expCode, status.Code(err))
				}

				lset := labelpb.ZLabelsToPromLabels(series[0].Labels)
				require.Len(t, healthy.Get(lset), len(series[0].Samples), "data of the healthy tenant was lost")
			})
		}
	}
}
