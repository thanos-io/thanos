// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/golang/snappy"
	"github.com/oklog/run"
	"github.com/opentracing/opentracing-go"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/exp/api/remote"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	prommetadata "github.com/prometheus/prometheus/model/metadata"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/agent"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/thanos-io/thanos/pkg/clientconfig"
	"github.com/thanos-io/thanos/pkg/component"
	"github.com/thanos-io/thanos/pkg/discovery/dns"
	"github.com/thanos-io/thanos/pkg/extprom"
	"github.com/thanos-io/thanos/pkg/extpromql"
	"github.com/thanos-io/thanos/pkg/promclient"
	"github.com/thanos-io/thanos/pkg/runutil"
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

func TestReloadableQueryClients(t *testing.T) {
	logger := log.NewNopLogger()
	provider := dns.NewProvider(logger, prometheus.NewRegistry(), dns.GolangResolverType)

	newClient := func(addr string) (*clientconfig.HTTPClient, *promclient.Client) {
		qc, err := clientconfig.NewClient(logger, clientconfig.HTTPEndpointsConfig{
			Scheme:          "http",
			StaticAddresses: []string{addr},
		}, http.DefaultClient, provider.Clone())
		testutil.Ok(t, err)
		return qc, promclient.NewClient(qc, logger, "thanos-rule")
	}

	qc1, pc1 := newClient("127.0.0.1:19091")
	qc2, pc2 := newClient("127.0.0.1:19092")

	holder := newReloadableQueryClients(logger, 50*time.Millisecond)
	t.Cleanup(holder.Close)

	holder.Swap([]*clientconfig.HTTPClient{qc1}, []*promclient.Client{pc1})
	qcs, pcs := holder.Get()
	testutil.Equals(t, 1, len(qcs))
	testutil.Equals(t, 1, len(pcs))
	testutil.Equals(t, "http://127.0.0.1:19091/", qcs[0].Endpoints()[0].String())

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 10 {
			holder.Swap([]*clientconfig.HTTPClient{qc1}, []*promclient.Client{pc1})
			holder.Swap([]*clientconfig.HTTPClient{qc2}, []*promclient.Client{pc2})
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			gotQ, gotP := holder.Get()
			if len(gotQ) != 1 || len(gotP) != 1 {
				t.Errorf("unexpected client count: %d / %d", len(gotQ), len(gotP))
			}
		}
	}()
	wg.Wait()

	holder.Swap([]*clientconfig.HTTPClient{qc2}, []*promclient.Client{pc2})
	qcs, _ = holder.Get()
	testutil.Equals(t, "http://127.0.0.1:19092/", qcs[0].Endpoints()[0].String())
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	testutil.Ok(t, err)
	addr := ln.Addr().String()
	testutil.Ok(t, ln.Close())
	return addr
}

type capturedAlert struct {
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	GeneratorURL string            `json:"generatorURL"`
}

func TestRunRule_ConfigFileReload(t *testing.T) {
	newQueryServer := func(t *testing.T, queryCount *atomic.Int64) (*httptest.Server, string) {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			queryCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if strings.HasSuffix(r.URL.Path, "/query_range") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				return
			}
			now := strconv.FormatFloat(float64(time.Now().Unix()), 'f', -1, 64)
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","tenant":"explicit"},"value":[` + now + `,"1"]}]}}`))
		}))
		t.Cleanup(srv.Close)
		u, err := url.Parse(srv.URL)
		testutil.Ok(t, err)
		return srv, u.Host
	}

	newRemoteWriteServer := func(t *testing.T) (*httptest.Server, func(name string) (labels.Labels, bool)) {
		t.Helper()
		var (
			mu     sync.Mutex
			series = make(map[string]labels.Labels)
		)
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
			mu.Lock()
			for _, ts := range req.Timeseries {
				writtenSamples += len(ts.Samples)
				lset, err := ts.ToLabels(&labels.ScratchBuilder{}, req.Symbols)
				if err == nil {
					series[lset.Get(labels.MetricName)] = lset.Copy()
				}
			}
			mu.Unlock()
			w.Header().Set("X-Prometheus-Remote-Write-Written-Samples", strconv.Itoa(writtenSamples))
			w.Header().Set("X-Prometheus-Remote-Write-Written-Histograms", "0")
			w.Header().Set("X-Prometheus-Remote-Write-Written-Exemplars", "0")
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)
		getSeries := func(name string) (labels.Labels, bool) {
			mu.Lock()
			defer mu.Unlock()
			ls, ok := series[name]
			return ls, ok
		}
		return srv, getSeries
	}

	newAlertmanagerServer := func(t *testing.T) (*httptest.Server, string, func(alertName string) (capturedAlert, bool)) {
		t.Helper()
		var (
			mu     sync.Mutex
			alerts = make(map[string]capturedAlert)
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v2/alerts" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			var batch []capturedAlert
			if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			for _, a := range batch {
				alerts[a.Labels["alertname"]] = a
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)
		u, err := url.Parse(srv.URL)
		testutil.Ok(t, err)
		getAlert := func(alertName string) (capturedAlert, bool) {
			mu.Lock()
			defer mu.Unlock()
			a, ok := alerts[alertName]
			return a, ok
		}
		return srv, u.Host, getAlert
	}

	var q1Count, q2Count atomic.Int64
	_, q1Host := newQueryServer(t, &q1Count)
	_, q2Host := newQueryServer(t, &q2Count)
	rw1Srv, rw1Series := newRemoteWriteServer(t)
	rw2Srv, rw2Series := newRemoteWriteServer(t)
	_, am1Host, am1Alert := newAlertmanagerServer(t)
	_, am2Host, am2Alert := newAlertmanagerServer(t)

	dir := t.TempDir()
	rulesDir1 := filepath.Join(dir, "rules_v1")
	rulesDir2 := filepath.Join(dir, "rules_v2")
	testutil.Ok(t, os.MkdirAll(rulesDir1, 0700))
	testutil.Ok(t, os.MkdirAll(rulesDir2, 0700))

	testutil.Ok(t, os.WriteFile(filepath.Join(rulesDir1, "v1.yaml"), []byte(`groups:
- name: group_v1
  rules:
  - record: rec_v1
    expr: up
  - alert: AlertV1
    expr: up == 1
`), 0600))
	testutil.Ok(t, os.WriteFile(filepath.Join(rulesDir2, "v2.yaml"), []byte(`groups:
- name: group_v2
  rules:
  - record: rec_v2
    expr: up
  - alert: AlertV2
    expr: up == 1
`), 0600))

	cfgPath := filepath.Join(dir, "config.yaml")
	writeConfig := func(extV, rulesGlob, rwURL, amHost, qHost, alertURL, alertTmpl string) {
		cfg := fmt.Sprintf(`global:
  evaluation_interval: 50ms
  external_labels:
    ext_v: %q
    tenant: default
    replica: "0"
rule_files:
  - %q
remote_write:
  - url: %q
    protobuf_message: %s
    queue_config:
      batch_send_deadline: 50ms
alerting:
  alert_relabel_configs:
    - regex: replica
      action: labeldrop
  alertmanagers:
    - scheme: http
      static_configs:
        - targets: [%q]
thanos:
  alert_query_url: %q
  alert_query_template: %q
  query:
    - scheme: http
      static_configs: [%q]
`, extV, rulesGlob, rwURL, remote.WriteV2MessageType, amHost, alertURL, alertTmpl, qHost)
		testutil.Ok(t, os.WriteFile(cfgPath, []byte(cfg), 0600))
	}

	writeConfig("v1", filepath.Join(rulesDir1, "*.yaml"), rw1Srv.URL, am1Host, q1Host, "https://console-v1.example.com", "/v1?q={{.Expr}}")

	httpAddr := freeLocalAddr(t)
	grpcAddr := freeLocalAddr(t)

	reg := prometheus.NewRegistry()
	var g run.Group
	reloadCh := make(chan struct{}, 1)
	stopCh := make(chan struct{})
	g.Add(func() error {
		<-stopCh
		return nil
	}, func(error) {})

	conf := ruleConfig{
		configFile:        cfgPath,
		dataDir:           t.TempDir(),
		resendDelay:       50 * time.Millisecond,
		evalInterval:      time.Minute,
		outageTolerance:   time.Hour,
		forGracePeriod:    10 * time.Minute,
		ruleQueueCapacity: 1000,
		http: httpConfig{
			bindAddress: httpAddr,
			gracePeriod: model.Duration(time.Second),
		},
		grpc: grpcConfig{
			bindAddress:      grpcAddr,
			gracePeriod:      time.Second,
			maxConnectionAge: time.Minute,
		},
		query: queryConfig{
			httpMethod:    http.MethodPost,
			dnsSDResolver: string(dns.GolangResolverType),
			dnsSDInterval: time.Second,
			step:          time.Second,
		},
	}

	err := runRule(
		&g,
		log.NewNopLogger(),
		reg,
		opentracing.NoopTracer{},
		component.Rule,
		conf,
		reloadCh,
		map[string]string{},
		nil,
		nil,
		nil,
		nil,
		agent.DefaultOptions(),
	)
	testutil.Ok(t, err)

	runDone := make(chan error, 1)
	go func() {
		runDone <- g.Run()
	}()
	t.Cleanup(func() {
		close(stopCh)
		<-runDone
	})

	waitUntil := func(t *testing.T, fn func() error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		testutil.Ok(t, runutil.Retry(50*time.Millisecond, ctx.Done(), fn))
	}

	// Wait for initial v1 evaluation: Q1 queried, RW1 receives rec_v1{ext_v="v1"},
	// and AM1 receives AlertV1 with Prometheus external_labels precedence and v1 generatorURL.
	waitUntil(t, func() error {
		if q1Count.Load() == 0 {
			return errors.New("waiting for Q1 query")
		}
		ls, ok := rw1Series("rec_v1")
		if !ok {
			return errors.New("waiting for rec_v1 on RW1")
		}
		if ls.Get("ext_v") != "v1" {
			return errors.Errorf("want rec_v1 ext_v=v1, got %s", ls.String())
		}
		alrt, ok := am1Alert("AlertV1")
		if !ok {
			return errors.New("waiting for AlertV1 on AM1")
		}
		if alrt.Labels["ext_v"] != "v1" {
			return errors.Errorf("want AlertV1 ext_v=v1, got %v", alrt.Labels)
		}
		// Prometheus notifier preserves alert's existing label instead of overwriting with external_labels.
		if alrt.Labels["tenant"] != "explicit" {
			return errors.Errorf("want AlertV1 tenant=explicit, got %v", alrt.Labels)
		}
		if _, hasReplica := alrt.Labels["replica"]; hasReplica {
			return errors.Errorf("expected alert_relabel_configs to drop replica, got %v", alrt.Labels)
		}
		if !strings.HasPrefix(alrt.GeneratorURL, "https://console-v1.example.com/v1?q=") {
			return errors.Errorf("unexpected v1 generatorURL: %q", alrt.GeneratorURL)
		}
		return nil
	})

	postReload := func(t *testing.T) *http.Response {
		t.Helper()
		resp, err := http.Post("http://"+httpAddr+"/-/reload", "", nil)
		testutil.Ok(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	// Invalid reload with unsupported Prometheus section fails atomically and sets reload gauge to 0.
	testutil.Ok(t, os.WriteFile(cfgPath, []byte("scrape_configs: []\n"), 0600))
	resp := postReload(t)
	testutil.Equals(t, http.StatusInternalServerError, resp.StatusCode)
	testutil.Equals(t, map[string]float64{"thanos_rule_config_last_reload_successful{}": 0}, extprom.CurrentGaugeValuesFor(t, reg, "thanos_rule_config_last_reload_successful"))

	// Attempting to disable remote_write (stateless -> TSDB mode switch) on reload is rejected.
	testutil.Ok(t, os.WriteFile(cfgPath, []byte(fmt.Sprintf("thanos:\n  query:\n    - static_configs: [%q]\n", q1Host)), 0600))
	resp = postReload(t)
	testutil.Equals(t, http.StatusInternalServerError, resp.StatusCode)

	// Verify Q1 is still actively queried after rejected reloads.
	q1Before := q1Count.Load()
	waitUntil(t, func() error {
		if q1Count.Load() <= q1Before {
			return errors.New("waiting for Q1 to keep evaluating after rejected reloads")
		}
		return nil
	})

	// Valid reload switches Q2, RW2, AM2, external_labels, alert_query_url/template, and rule_files live.
	writeConfig("v2", filepath.Join(rulesDir2, "*.yaml"), rw2Srv.URL, am2Host, q2Host, "https://console-v2.example.com", "/v2?q={{.Expr}}")
	resp = postReload(t)
	testutil.Equals(t, http.StatusOK, resp.StatusCode)
	testutil.Equals(t, map[string]float64{"thanos_rule_config_last_reload_successful{}": 1}, extprom.CurrentGaugeValuesFor(t, reg, "thanos_rule_config_last_reload_successful"))

	waitUntil(t, func() error {
		if q2Count.Load() == 0 {
			return errors.New("waiting for Q2 query")
		}
		ls, ok := rw2Series("rec_v2")
		if !ok {
			return errors.New("waiting for rec_v2 on RW2")
		}
		if ls.Get("ext_v") != "v2" {
			return errors.Errorf("want rec_v2 ext_v=v2, got %s", ls.String())
		}
		alrt, ok := am2Alert("AlertV2")
		if !ok {
			return errors.New("waiting for AlertV2 on AM2")
		}
		if alrt.Labels["ext_v"] != "v2" {
			return errors.Errorf("want AlertV2 ext_v=v2, got %v", alrt.Labels)
		}
		if alrt.Labels["tenant"] != "explicit" {
			return errors.Errorf("want AlertV2 tenant=explicit, got %v", alrt.Labels)
		}
		if !strings.HasPrefix(alrt.GeneratorURL, "https://console-v2.example.com/v2?q=") {
			return errors.Errorf("unexpected v2 generatorURL: %q", alrt.GeneratorURL)
		}
		return nil
	})
}
