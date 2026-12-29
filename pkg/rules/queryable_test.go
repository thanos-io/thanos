// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package rules

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/thanos-io/thanos/pkg/clientconfig"
	"github.com/thanos-io/thanos/pkg/promclient"
)

type staticAddressProvider struct {
	addrs []string
}

func (p staticAddressProvider) Resolve(context.Context, []string, bool) error { return nil }
func (p staticAddressProvider) Addresses() []string                           { return p.addrs }

func TestPromClientsQueryable_DoNotAddThanosParams(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		doNotAddThanosParams bool
		wantThanosParams     bool
	}{
		{
			name:                 "default includes Thanos params",
			doNotAddThanosParams: false,
			wantThanosParams:     true,
		},
		{
			name:                 "only-prometheus-params omits Thanos params",
			doNotAddThanosParams: true,
			wantThanosParams:     false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery url.Values
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotQuery = r.URL.Query()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"ALERTS_FOR_STATE","alertname":"HighLoad","project_id":"p1"},"values":[[1700000000,"1700000000"]]}]}}`))
			}))
			t.Cleanup(srv.Close)

			u, err := url.Parse(srv.URL)
			testutil.Ok(t, err)

			logger := log.NewNopLogger()
			qc, err := clientconfig.NewClient(logger, clientconfig.HTTPEndpointsConfig{
				Scheme: u.Scheme,
			}, srv.Client(), staticAddressProvider{addrs: []string{u.Host}})
			testutil.Ok(t, err)
			pc := promclient.NewClient(qc, logger, "thanos-rule")

			queryable := NewPromClientsQueryable(
				logger,
				[]*clientconfig.HTTPClient{qc},
				[]*promclient.Client{pc},
				http.MethodPost,
				time.Minute,
				[]string{"project_id"},
				tc.doNotAddThanosParams,
			)

			querier, err := queryable.Querier(1700000000*1000, 1700003600*1000)
			testutil.Ok(t, err)
			t.Cleanup(func() { testutil.Ok(t, querier.Close()) })

			ss := querier.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "ALERTS_FOR_STATE"))
			testutil.Equals(t, true, ss.Next())
			testutil.Equals(t, labels.FromStrings(labels.MetricName, "ALERTS_FOR_STATE", "alertname", "HighLoad"), ss.At().Labels())
			testutil.Equals(t, false, ss.Next())
			testutil.Ok(t, ss.Err())

			testutil.Equals(t, tc.wantThanosParams, gotQuery.Has("dedup"))
			testutil.Equals(t, tc.wantThanosParams, gotQuery.Has("partial_response"))
		})
	}
}

func TestPromClientsQueryable_RestoreIgnoreLabelsRespectsMatchers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"ALERTS_FOR_STATE","alertname":"HighLoad","project_id":"p1","cluster":"c1","location":"us-central1","ruler_replica":"0"},"values":[[1700000000,"1700000000"]]}]}}`))
	}))
	t.Cleanup(srv.Close)

	u, err := url.Parse(srv.URL)
	testutil.Ok(t, err)

	logger := log.NewNopLogger()
	qc, err := clientconfig.NewClient(logger, clientconfig.HTTPEndpointsConfig{
		Scheme: u.Scheme,
	}, srv.Client(), staticAddressProvider{addrs: []string{u.Host}})
	testutil.Ok(t, err)
	pc := promclient.NewClient(qc, logger, "thanos-rule")

	queryable := NewPromClientsQueryable(
		logger,
		[]*clientconfig.HTTPClient{qc},
		[]*promclient.Client{pc},
		http.MethodPost,
		time.Minute,
		[]string{"project_id", "cluster", "location", "ruler_replica"},
		true,
	)

	testCases := []struct {
		name     string
		matchers []*labels.Matcher
		want     labels.Labels
	}{
		{
			name: "strips all ignored labels when not in matchers",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "ALERTS_FOR_STATE"),
				labels.MustNewMatcher(labels.MatchEqual, "alertname", "HighLoad"),
			},
			want: labels.FromStrings(labels.MetricName, "ALERTS_FOR_STATE", "alertname", "HighLoad"),
		},
		{
			name: "preserves ignored labels explicitly required by matchers",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "ALERTS_FOR_STATE"),
				labels.MustNewMatcher(labels.MatchEqual, "alertname", "HighLoad"),
				labels.MustNewMatcher(labels.MatchEqual, "project_id", "p1"),
				labels.MustNewMatcher(labels.MatchEqual, "cluster", "c1"),
			},
			want: labels.FromStrings(
				labels.MetricName, "ALERTS_FOR_STATE",
				"alertname", "HighLoad",
				"cluster", "c1",
				"project_id", "p1",
			),
		},
		{
			name: "strips ignored label matched as empty",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "ALERTS_FOR_STATE"),
				labels.MustNewMatcher(labels.MatchEqual, "project_id", ""),
			},
			want: labels.FromStrings(labels.MetricName, "ALERTS_FOR_STATE", "alertname", "HighLoad"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			querier, err := queryable.Querier(1700000000*1000, 1700003600*1000)
			testutil.Ok(t, err)
			t.Cleanup(func() { testutil.Ok(t, querier.Close()) })

			ss := querier.Select(t.Context(), false, nil, tc.matchers...)
			testutil.Equals(t, true, ss.Next())
			testutil.Equals(t, tc.want, ss.At().Labels())
			testutil.Equals(t, false, ss.Next())
			testutil.Ok(t, ss.Err())
		})
	}
}
