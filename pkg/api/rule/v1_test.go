// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package v1

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/opentracing/opentracing-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/route"

	extpromhttp "github.com/thanos-io/thanos/pkg/extprom/http"
	"github.com/thanos-io/thanos/pkg/logging"
	"github.com/thanos-io/thanos/pkg/rules/rulespb"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
)

type fakeAlertsRetriever struct {
	alerts []*rulespb.AlertInstance
}

func (f fakeAlertsRetriever) Active() []*rulespb.AlertInstance {
	return f.alerts
}

func TestRuleAPIAlertsJSON(t *testing.T) {
	testCases := []struct {
		name      string
		active    []*rulespb.AlertInstance
		wantCount int
	}{
		{
			name:      "nil alerts serializes as empty JSON array",
			active:    nil,
			wantCount: 0,
		},
		{
			name: "non-empty alerts uses lowercase alerts key",
			active: []*rulespb.AlertInstance{
				{
					Labels: labelpb.ZLabelSet{
						Labels: []labelpb.ZLabel{{Name: "alertname", Value: "HighErrorRate"}},
					},
					State: rulespb.AlertState_FIRING,
					Value: "1",
				},
			},
			wantCount: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			logger := log.NewNopLogger()
			rapi := NewRuleAPI(logger, reg, nil, fakeAlertsRetriever{alerts: tc.active}, false, nil)

			router := route.New()
			ins := extpromhttp.NewInstrumentationMiddleware(reg, nil)
			rapi.Register(router.WithPrefix("/api/v1"), opentracing.NoopTracer{}, logger, ins, logging.NewHTTPServerMiddleware(logger))

			req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts", nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			testutil.Equals(t, http.StatusOK, rec.Code)

			var envelope struct {
				Status string                     `json:"status"`
				Data   map[string]json.RawMessage `json:"data"`
			}
			testutil.Ok(t, json.Unmarshal(rec.Body.Bytes(), &envelope))
			testutil.Equals(t, "success", envelope.Status)

			// Verify exact lowercase key and absence of capitalized "Alerts".
			_, hasUpper := envelope.Data["Alerts"]
			testutil.Assert(t, !hasUpper, "response data must not contain capitalized Alerts key: %s", rec.Body.String())

			rawAlerts, hasLower := envelope.Data["alerts"]
			testutil.Assert(t, hasLower, "response data must contain lowercase alerts key: %s", rec.Body.String())
			testutil.Assert(t, string(rawAlerts) != "null", "alerts field must be a JSON array, not null")

			var alerts []json.RawMessage
			testutil.Ok(t, json.Unmarshal(rawAlerts, &alerts))
			testutil.Equals(t, tc.wantCount, len(alerts))
		})
	}
}
