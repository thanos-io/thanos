// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/golang/snappy"
	"github.com/opentracing/opentracing-go"
	"github.com/prometheus/client_golang/exp/api/remote"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	prommetadata "github.com/prometheus/prometheus/model/metadata"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/agent"
	"github.com/prometheus/prometheus/util/annotations"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/thanos-io/thanos/pkg/component"
	"github.com/thanos-io/thanos/pkg/extpromql"
	"github.com/thanos-io/thanos/pkg/prober"
	grpcserver "github.com/thanos-io/thanos/pkg/server/grpc"
)

func Test_parseFlagLabels(t *testing.T) {
	var tData = []struct {
		s         []string
		expectErr bool
	}{
		{
			s:         []string{`labelName="LabelVal"`, `_label_Name="LabelVal"`, `label_name="LabelVal"`, `LAb_el_Name="LabelValue"`, `lab3l_Nam3="LabelValue"`},
			expectErr: false,
		},
		{
			s:         []string{`label_Name"LabelVal"`}, // Missing "=" separator.
			expectErr: true,
		},
		{
			s:         []string{`label_Name= "LabelVal"`}, // Whitespace invalid syntax.
			expectErr: true,
		},
		{
			s:         []string{`label_name=LabelVal`}, // Missing quotes invalid syntax.
			expectErr: true,
		},
	}
	for _, td := range tData {
		_, err := parseFlagLabels(td.s)
		testutil.Equals(t, err != nil, td.expectErr)
	}
}

func Test_parseAlertQueryTemplate(t *testing.T) {
	tData := []struct {
		template  string
		expectErr bool
	}{
		{
			template:  `/graph?g0.expr={{.Expr}}&g0.tab=1`,
			expectErr: false,
		},
		{
			template:  `/graph?g0.expr={{.Expr`,
			expectErr: true,
		},
		{
			template:  `/graph?g0.expr={{.Expression}}&g0.tab=1`,
			expectErr: true,
		},
		{
			template:  `another template includes {{.Expr}}`,
			expectErr: false,
		},
		{
			template:  `/monitoring/metrics-explorer;endTime={{.FiredAt.UTC.Format "2006-01-02T15:04:05Z07:00"}};startTime={{(addDuration .FiredAt "-1h").UTC.Format "2006-01-02T15:04:05Z07:00"}}?project=p&pageState={{printf "{\"xyChart\":{\"dataSets\":[{\"prometheusQuery\":%s}]}}" (toJson .RawExpr) | urlquery}}`,
			expectErr: false,
		},
		{
			template:  `{{addDuration .FiredAt "not-a-duration"}}`,
			expectErr: true,
		},
	}
	for _, td := range tData {
		_, err := parseAlertQueryTemplate(td.template)
		testutil.Equals(t, err != nil, td.expectErr)
	}
}

func Test_executeAlertQueryTemplate(t *testing.T) {
	firedAt := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	tData := []struct {
		template  string
		expr      string
		firedAt   time.Time
		expectStr string
	}{
		{
			template:  `/graph?g0.expr={{.Expr}}&g0.tab=1`,
			expr:      `up{app="foo"}`,
			expectStr: `/graph?g0.expr=up%7Bapp%3D%22foo%22%7D&g0.tab=1`,
		},
		{
			template:  `/graph?g0.expr={{.Expr}}&g0.tab=1`,
			expr:      `up{app="foo yoo"}`,
			expectStr: `/graph?g0.expr=up%7Bapp%3D%22foo+yoo%22%7D&g0.tab=1`,
		},
		{
			template:  `another template includes {{.Expr}}`,
			expr:      "test_expr",
			expectStr: `another template includes test_expr`,
		},
		{
			template:  `/monitoring/metrics-explorer;endTime={{.FiredAt.UTC.Format "2006-01-02T15:04:05Z07:00"}};startTime={{(addDuration .FiredAt "-1h").UTC.Format "2006-01-02T15:04:05Z07:00"}}?project=my-project&pageState={{printf "{\"xyChart\":{\"dataSets\":[{\"prometheusQuery\":%s}]}}" (toJson .RawExpr) | urlquery}}`,
			expr:      `up{job="foo bar"} > 0`,
			firedAt:   firedAt,
			expectStr: `/monitoring/metrics-explorer;endTime=2026-12-11T08:00:00Z;startTime=2026-12-11T07:00:00Z?project=my-project&pageState=%7B%22xyChart%22%3A%7B%22dataSets%22%3A%5B%7B%22prometheusQuery%22%3A%22up%7Bjob%3D%5C%22foo+bar%5C%22%7D+%3E+0%22%7D%5D%7D%7D`,
		},
		{
			template:  `{{toJson .RawExpr}}`,
			expr:      `a < 1 && b > 2`,
			expectStr: `"a < 1 && b > 2"`,
		},
	}
	for _, td := range tData {
		tmpl, err := parseAlertQueryTemplate(td.template)
		testutil.Ok(t, err)
		resStr, err := executeAlertQueryTemplate(tmpl, td.expr, td.firedAt)
		testutil.Ok(t, err)
		testutil.Equals(t, resStr, td.expectStr)
	}
}

func TestFilterOutPromQLWarnings(t *testing.T) {
	logger := log.NewNopLogger()
	query := "foo"
	expr, err := extpromql.ParseExpr(`rate(prometheus_build_info[5m])`)
	testutil.Ok(t, err)
	possibleCounterInfo := annotations.NewPossibleNonCounterInfo("foo", expr.PositionRange())
	badBucketLabelWarning := annotations.NewBadBucketLabelWarning("foo", "0.99", expr.PositionRange())
	for _, tc := range []struct {
		name     string
		warnings []string
		expected []string
	}{
		{
			name:     "nil warning",
			expected: make([]string, 0),
		},
		{
			name:     "empty warning",
			warnings: make([]string, 0),
			expected: make([]string, 0),
		},
		{
			name: "no PromQL warning",
			warnings: []string{
				"some_warning_message",
			},
			expected: []string{
				"some_warning_message",
			},
		},
		{
			name: "PromQL warning",
			warnings: []string{
				possibleCounterInfo.Error(),
			},
			expected: make([]string, 0),
		},
		{
			name: "filter out all PromQL warnings",
			warnings: []string{
				possibleCounterInfo.Error(),
				badBucketLabelWarning.Error(),
				"some_warning_message",
			},
			expected: []string{
				"some_warning_message",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := filterOutPromQLWarnings(tc.warnings, logger, query)
			testutil.Equals(t, tc.expected, output)
		})
	}
}

func TestParseRemoteWriteConfig(t *testing.T) {
	extLabels := labels.FromStrings("replica", "0")

	for _, tc := range []struct {
		name      string
		yaml      string
		expectErr bool
	}{
		{
			name: "valid rw2 config with replace relabeling",
			yaml: `remote_write:
  - name: rw2-default
    url: http://127.0.0.1:9090/api/v1/write
    protobuf_message: io.prometheus.write.v2.Request
    write_relabel_configs:
      - source_labels: [__tmp_name]
        target_label: __name__
        action: replace
`,
		},
		{
			name: "duplicate queue name",
			yaml: `remote_write:
  - name: dup
    url: http://127.0.0.1:9090/api/v1/write
  - name: dup
    url: http://127.0.0.1:9091/api/v1/write
`,
			expectErr: true,
		},
		{
			name: "null remote write entry",
			yaml: `remote_write:
  - null
`,
			expectErr: true,
		},
		{
			name: "empty remote write list",
			yaml: `remote_write: []
`,
			expectErr: true,
		},
		{
			name: "invalid write_relabel_configs missing target_label",
			yaml: `remote_write:
  - url: http://127.0.0.1:9090/api/v1/write
    write_relabel_configs:
      - source_labels: [__tmp_name]
        action: replace
`,
			expectErr: true,
		},
		{
			name: "unknown top-level field",
			yaml: `unknown_field: true
remote_write:
  - url: http://127.0.0.1:9090/api/v1/write
`,
			expectErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseRemoteWriteConfig([]byte(tc.yaml), extLabels)
			if tc.expectErr {
				testutil.NotOk(t, err)
				return
			}
			testutil.Ok(t, err)
			testutil.Equals(t, model.UTF8Validation, cfg.GlobalConfig.MetricNameValidationScheme)
			testutil.Equals(t, extLabels, cfg.GlobalConfig.ExternalLabels)
			testutil.Equals(t, 1, len(cfg.RemoteWriteConfigs))
			testutil.Equals(t, remote.WriteV2MessageType, cfg.RemoteWriteConfigs[0].ProtobufMessage)
			testutil.Equals(t, 1, len(cfg.RemoteWriteConfigs[0].WriteRelabelConfigs))
			testutil.Equals(t, model.UTF8Validation, cfg.RemoteWriteConfigs[0].WriteRelabelConfigs[0].NameValidationScheme)
		})
	}
}

func TestOpenStatelessRuleStorage_RemoteWriteV2(t *testing.T) {
	reqCh := make(chan *writev2.Request, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compressed, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, err := snappy.Decode(nil, compressed)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req writev2.Request
		if err := req.Unmarshal(raw); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var writtenSamples int
		for _, ts := range req.Timeseries {
			writtenSamples += len(ts.Samples)
		}
		w.Header().Set("X-Prometheus-Remote-Write-Written-Samples", strconv.Itoa(writtenSamples))
		w.Header().Set("X-Prometheus-Remote-Write-Written-Histograms", "0")
		w.Header().Set("X-Prometheus-Remote-Write-Written-Exemplars", "0")
		w.WriteHeader(http.StatusNoContent)
		select {
		case reqCh <- &req:
		default:
		}
	}))
	t.Cleanup(srv.Close)

	rwCfgYAML := fmt.Sprintf(`remote_write:
  - url: %s
    protobuf_message: %s
    queue_config:
      batch_send_deadline: 50ms
    write_relabel_configs:
      - source_labels: [__tmp_name]
        target_label: __name__
        action: replace
      - regex: __tmp_name
        action: labeldrop
`, srv.URL, remote.WriteV2MessageType)

	dataDir := t.TempDir()
	extLabels := labels.FromStrings("replica", "0")

	// Duplicate unnamed remote_write configs pass parseRemoteWriteConfig but fail
	// duplicate hash detection in remoteStore.ApplyConfig; verify agentDB and
	// remoteStore are closed on error so reusing dataDir succeeds without a lock error.
	dupCfgYAML := fmt.Sprintf("remote_write:\n  - url: %s\n  - url: %s\n", srv.URL, srv.URL)
	_, err := openStatelessRuleStorage(log.NewNopLogger(), prometheus.NewRegistry(), dataDir, []byte(dupCfgYAML), extLabels, nil, false)
	testutil.NotOk(t, err)

	for i, tc := range []struct {
		name                     string
		enableMetadataWALRecords bool
		enableTypeAndUnitLabels  bool
		appendLabels             labels.Labels
		appendMeta               prommetadata.Metadata
		expLabels                labels.Labels
		expType                  writev2.Metadata_MetricType
		expUnit                  string
		expHelp                  string
	}{
		{
			name:                     "metadata-wal-records=false,type-and-unit-labels=false",
			enableMetadataWALRecords: false,
			enableTypeAndUnitLabels:  false,
			appendLabels:             labels.FromStrings("__name__", "rule:placeholder", "__tmp_name", "rule:evaluated_total", "env", "prod"),
			appendMeta: prommetadata.Metadata{
				Type: model.MetricTypeCounter,
				Unit: "requests",
				Help: "Total evaluated requests.",
			},
			expLabels: labels.FromStrings("__name__", "rule:evaluated_total", "env", "prod", "replica", "0"),
			expType:   writev2.Metadata_METRIC_TYPE_UNSPECIFIED,
			expUnit:   "",
			expHelp:   "",
		},
		{
			name:                     "metadata-wal-records=true,type-and-unit-labels=false",
			enableMetadataWALRecords: true,
			enableTypeAndUnitLabels:  false,
			appendLabels:             labels.FromStrings("__name__", "rule:placeholder", "__tmp_name", "rule:evaluated_total", "env", "prod"),
			appendMeta: prommetadata.Metadata{
				Type: model.MetricTypeCounter,
				Unit: "requests",
				Help: "Total evaluated requests.",
			},
			expLabels: labels.FromStrings("__name__", "rule:evaluated_total", "env", "prod", "replica", "0"),
			expType:   writev2.Metadata_METRIC_TYPE_COUNTER,
			expUnit:   "requests",
			expHelp:   "Total evaluated requests.",
		},
		{
			name:                     "metadata-wal-records=false,type-and-unit-labels=true",
			enableMetadataWALRecords: false,
			enableTypeAndUnitLabels:  true,
			appendLabels:             labels.FromStrings("__name__", "rule:placeholder", "__tmp_name", "rule:evaluated_total", "__type__", "counter", "__unit__", "requests", "env", "prod"),
			appendMeta: prommetadata.Metadata{
				Help: "Total evaluated requests.",
			},
			expLabels: labels.FromStrings("__name__", "rule:evaluated_total", "__type__", "counter", "__unit__", "requests", "env", "prod", "replica", "0"),
			expType:   writev2.Metadata_METRIC_TYPE_COUNTER,
			expUnit:   "requests",
			expHelp:   "",
		},
		{
			name:                     "metadata-wal-records=true,type-and-unit-labels=true",
			enableMetadataWALRecords: true,
			enableTypeAndUnitLabels:  true,
			appendLabels:             labels.FromStrings("__name__", "rule:placeholder", "__tmp_name", "rule:evaluated_total", "__type__", "counter", "__unit__", "requests", "env", "prod"),
			appendMeta: prommetadata.Metadata{
				Help: "Total evaluated requests.",
			},
			expLabels: labels.FromStrings("__name__", "rule:evaluated_total", "__type__", "counter", "__unit__", "requests", "env", "prod", "replica", "0"),
			expType:   writev2.Metadata_METRIC_TYPE_COUNTER,
			expUnit:   "requests",
			expHelp:   "Total evaluated requests.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Drain any buffered request from previous subtest.
			for len(reqCh) > 0 {
				<-reqCh
			}

			subDataDir := dataDir
			if i > 0 {
				subDataDir = t.TempDir()
			}
			agentOpts := agent.DefaultOptions()
			agentOpts.EnableMetadataWALRecords = tc.enableMetadataWALRecords
			store, err := openStatelessRuleStorage(
				log.NewNopLogger(),
				prometheus.NewRegistry(),
				subDataDir,
				[]byte(rwCfgYAML),
				extLabels,
				agentOpts,
				tc.enableTypeAndUnitLabels,
			)
			testutil.Ok(t, err)
			t.Cleanup(func() {
				testutil.Ok(t, store.Close())
			})

			var (
				req      *writev2.Request
				ts       = time.Now().Add(time.Second).UnixMilli()
				deadline = time.After(3 * time.Second)
				ticker   = time.NewTicker(50 * time.Millisecond)
			)
			defer ticker.Stop()

			for req == nil {
				app := store.AppenderV2(t.Context())
				_, err := app.Append(
					0,
					tc.appendLabels,
					0,
					ts,
					42,
					nil,
					nil,
					storage.AOptions{
						Metadata: tc.appendMeta,
					},
				)
				testutil.Ok(t, err)
				testutil.Ok(t, app.Commit())
				ts++

				select {
				case req = <-reqCh:
				case <-ticker.C:
				case <-deadline:
					t.Fatal("timed out waiting for remote write v2 request")
				}
			}

			testutil.Assert(t, len(req.Timeseries) > 0, "expected at least one timeseries")
			gotLabels, err := req.Timeseries[0].ToLabels(&labels.ScratchBuilder{}, req.Symbols)
			testutil.Ok(t, err)
			testutil.Equals(t, tc.expLabels, gotLabels)
			testutil.Assert(t, len(req.Timeseries[0].Samples) > 0, "expected at least one sample")
			testutil.Equals(t, 42.0, req.Timeseries[0].Samples[0].Value)
			testutil.Equals(t, tc.expType, req.Timeseries[0].Metadata.Type)
			testutil.Assert(t, int(req.Timeseries[0].Metadata.UnitRef) < len(req.Symbols), "UnitRef out of symbol table bounds")
			testutil.Assert(t, int(req.Timeseries[0].Metadata.HelpRef) < len(req.Symbols), "HelpRef out of symbol table bounds")
			testutil.Equals(t, tc.expUnit, req.Symbols[req.Timeseries[0].Metadata.UnitRef])
			testutil.Equals(t, tc.expHelp, req.Symbols[req.Timeseries[0].Metadata.HelpRef])
		})
	}
}

func TestOpenStatelessRuleStorage_RemoteWriteV2StatelessST(t *testing.T) {
	reqCh := make(chan *writev2.Request, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compressed, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, err := snappy.Decode(nil, compressed)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req writev2.Request
		if err := req.Unmarshal(raw); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var writtenSamples int
		for _, ts := range req.Timeseries {
			writtenSamples += len(ts.Samples)
		}
		w.Header().Set("X-Prometheus-Remote-Write-Written-Samples", strconv.Itoa(writtenSamples))
		w.Header().Set("X-Prometheus-Remote-Write-Written-Histograms", "0")
		w.Header().Set("X-Prometheus-Remote-Write-Written-Exemplars", "0")
		w.WriteHeader(http.StatusNoContent)
		select {
		case reqCh <- &req:
		default:
		}
	}))
	t.Cleanup(srv.Close)

	rwCfgYAML := fmt.Sprintf(`remote_write:
  - url: %s
    protobuf_message: %s
    mode: stateless-st
    queue_config:
      batch_send_deadline: 50ms
`, srv.URL, remote.WriteV2MessageType)

	dataDir := t.TempDir()
	extLabels := labels.FromStrings("replica", "0")

	// Without st-storage enabled, stateless-st mode must be rejected and release dataDir.
	disabledOpts := agent.DefaultOptions()
	disabledOpts.EnableMetadataWALRecords = true
	_, err := openStatelessRuleStorage(log.NewNopLogger(), prometheus.NewRegistry(), dataDir, []byte(rwCfgYAML), extLabels, disabledOpts, false)
	testutil.NotOk(t, err)

	// With st-storage enabled, stateless-st mode starts cleanly and propagates start timestamps.
	enabledOpts := agent.DefaultOptions()
	enabledOpts.EnableMetadataWALRecords = true
	enabledOpts.EnableSTStorage = true
	store, err := openStatelessRuleStorage(log.NewNopLogger(), prometheus.NewRegistry(), dataDir, []byte(rwCfgYAML), extLabels, enabledOpts, false)
	testutil.Ok(t, err)
	t.Cleanup(func() {
		testutil.Ok(t, store.Close())
	})

	var (
		req      *writev2.Request
		st       = time.Now().Add(-time.Minute).UnixMilli()
		ts       = time.Now().Add(time.Second).UnixMilli()
		deadline = time.After(3 * time.Second)
		ticker   = time.NewTicker(50 * time.Millisecond)
	)
	defer ticker.Stop()

	for req == nil {
		app := store.AppenderV2(t.Context())
		_, err := app.Append(
			0,
			labels.FromStrings("__name__", "rule:requests_total"),
			st,
			ts,
			7,
			nil,
			nil,
			storage.AOptions{
				Metadata: prommetadata.Metadata{Type: model.MetricTypeCounter},
			},
		)
		testutil.Ok(t, err)
		testutil.Ok(t, app.Commit())
		ts++

		select {
		case req = <-reqCh:
		case <-ticker.C:
		case <-deadline:
			t.Fatal("timed out waiting for remote write v2 stateless-st request")
		}
	}

	testutil.Assert(t, len(req.Timeseries) > 0, "expected at least one timeseries")
	testutil.Assert(t, len(req.Timeseries[0].Samples) > 0, "expected at least one sample")
	testutil.Equals(t, st, req.Timeseries[0].Samples[0].StartTimestamp)
	testutil.Equals(t, 7.0, req.Timeseries[0].Samples[0].Value)
}

func startTestRuleGRPCServer(t *testing.T, conf grpcConfig) (*grpc.ClientConn, func()) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	testutil.Ok(t, err)
	addr := ln.Addr().String()
	testutil.Ok(t, ln.Close())
	conf.bindAddress = addr

	probe := prober.NewGRPC()
	probe.Healthy()
	probe.Ready()

	srv := grpcserver.New(
		log.NewNopLogger(),
		prometheus.NewRegistry(),
		opentracing.NoopTracer{},
		nil,
		nil,
		component.Rule,
		probe,
		ruleGRPCServerOptions(conf, nil)...,
	)

	serveDone := make(chan struct{})
	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			srv.Shutdown(nil)
			<-serveDone
		})
	}

	go func() {
		defer close(serveDone)
		_ = srv.ListenAndServe()
	}()
	t.Cleanup(shutdown)

	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  10 * time.Millisecond,
				Multiplier: 1.5,
				MaxDelay:   50 * time.Millisecond,
			},
		}),
	)
	testutil.Ok(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
	})

	healthClient := healthpb.NewHealthClient(conn)
	deadline := time.Now().Add(5 * time.Second)
	for {
		checkCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		resp, err := healthClient.Check(checkCtx, &healthpb.HealthCheckRequest{})
		cancel()
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for rule gRPC test server on %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	return conn, shutdown
}

func TestRuleGRPCServerOptions(t *testing.T) {
	t.Run("gracePeriod is not overwritten by maxConnectionAge", func(t *testing.T) {
		conn, shutdown := startTestRuleGRPCServer(t, grpcConfig{
			gracePeriod:      50 * time.Millisecond,
			maxConnectionAge: 10 * time.Second,
		})

		watchCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream, err := healthpb.NewHealthClient(conn).Watch(watchCtx, &healthpb.HealthCheckRequest{})
		testutil.Ok(t, err)
		resp, err := stream.Recv()
		testutil.Ok(t, err)
		testutil.Equals(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())

		start := time.Now()
		shutdown()
		elapsed := time.Since(start)
		testutil.Assert(t, elapsed < 2*time.Second, "expected shutdown to respect gracePeriod (50ms), not maxConnectionAge (10s); took %v", elapsed)
	})

	t.Run("maxConnectionAge is applied", func(t *testing.T) {
		conn, _ := startTestRuleGRPCServer(t, grpcConfig{
			gracePeriod:      5 * time.Second,
			maxConnectionAge: 100 * time.Millisecond,
		})

		waitCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		changed := conn.WaitForStateChange(waitCtx, connectivity.Ready)
		testutil.Assert(t, changed, "expected idle connection to leave Ready state when maxConnectionAge (100ms) elapses")
	})
}
