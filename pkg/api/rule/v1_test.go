// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package v1

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/opentracing/opentracing-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/route"
	"github.com/prometheus/prometheus/model/labels"

	extpromhttp "github.com/thanos-io/thanos/pkg/extprom/http"
	"github.com/thanos-io/thanos/pkg/logging"
	"github.com/thanos-io/thanos/pkg/rules/rulespb"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
)

type fakeAlerts struct {
	alerts []*rulespb.AlertInstance
}

func (f fakeAlerts) Active() []*rulespb.AlertInstance { return f.alerts }

// newTestServer wires the ruler API the same way cmd/thanos/rule.go does.
func newTestServer(t *testing.T, alerts []*rulespb.AlertInstance) *httptest.Server {
	t.Helper()

	logger := log.NewNopLogger()
	api := NewRuleAPI(
		logger,
		prometheus.NewRegistry(),
		nil,
		fakeAlerts{alerts: alerts},
		false,
		map[string]string{},
	)

	router := route.New()
	api.Register(
		router.WithPrefix("/api/v1"),
		&opentracing.NoopTracer{},
		logger,
		extpromhttp.NewNopInstrumentationMiddleware(),
		logging.NewHTTPServerMiddleware(logger),
	)

	return httptest.NewServer(router)
}

func getAlerts(t *testing.T, srv *httptest.Server) (data map[string]json.RawMessage) {
	t.Helper()

	resp, err := http.Get(srv.URL + "/api/v1/alerts")
	if err != nil {
		t.Fatalf("request failed: %s", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading body failed: %s", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}

	var envelope struct {
		Status string                     `json:"status"`
		Data   map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("unmarshalling %q: %s", body, err)
	}
	if envelope.Status != "success" {
		t.Fatalf("expected success status, got %q", envelope.Status)
	}
	return envelope.Data
}

// TestAlertsKeyMatchesPrometheus guards against the ruler's /api/v1/alerts
// response using a capitalised "Alerts" key, which breaks compatibility with
// clients that also talk to Prometheus.
func TestAlertsKeyMatchesPrometheus(t *testing.T) {
	activeAt := time.Date(2026, 11, 27, 10, 34, 38, 0, time.UTC)
	srv := newTestServer(t, []*rulespb.AlertInstance{
		{
			Labels: labelpb.ZLabelSet{Labels: labelpb.ZLabelsFromPromLabels(
				labels.FromStrings("alertname", "Watchdog", "severity", "none"),
			)},
			State:    rulespb.AlertState_FIRING,
			ActiveAt: &activeAt,
			Value:    "1e+00",
		},
	})
	defer srv.Close()

	data := getAlerts(t, srv)

	if _, ok := data["Alerts"]; ok {
		t.Fatal(`response data still uses the non-standard "Alerts" key`)
	}
	raw, ok := data["alerts"]
	if !ok {
		t.Fatalf("response data is missing the %q key, got keys %v", "alerts", keys(data))
	}

	var alerts []rulespb.AlertInstance
	if err := json.Unmarshal(raw, &alerts); err != nil {
		t.Fatalf("unmarshalling alerts: %s", err)
	}
	if len(alerts) != 1 {
		t.Fatalf("expected 1 alert, got %d", len(alerts))
	}
	if got := alerts[0].Value; got != "1e+00" {
		t.Fatalf("expected value %q, got %q", "1e+00", got)
	}
}

// TestAlertsEmptyIsArray guards against the ruler returning null instead of an
// empty array when no alert is active, which differs from Prometheus.
func TestAlertsEmptyIsArray(t *testing.T) {
	srv := newTestServer(t, nil)
	defer srv.Close()

	data := getAlerts(t, srv)

	raw, ok := data["alerts"]
	if !ok {
		t.Fatalf("response data is missing the %q key, got keys %v", "alerts", keys(data))
	}
	if got := strings.TrimSpace(string(raw)); got != "[]" {
		t.Fatalf("expected empty alerts to encode as [], got %s", got)
	}
}

func keys(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
