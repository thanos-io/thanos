// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package promclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/efficientgo/core/testutil"
)

func TestLowestTimestampMetrics(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		want    int64
		wantErr bool
	}{
		{name: "metric missing", body: "# TYPE up gauge\nup 1\n", wantErr: true},
		{name: "header only", body: "# TYPE prometheus_tsdb_lowest_timestamp_seconds gauge\n", wantErr: true},
		{name: "zero sample", body: "# TYPE prometheus_tsdb_lowest_timestamp_seconds gauge\nprometheus_tsdb_lowest_timestamp_seconds 0\n", want: 0},
		{name: "regular sample", body: "# TYPE prometheus_tsdb_lowest_timestamp_seconds gauge\nprometheus_tsdb_lowest_timestamp_seconds 42\n", want: 42000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			u, err := url.Parse(srv.URL)
			testutil.Ok(t, err)

			got, err := NewDefaultClient().LowestTimestamp(context.Background(), u)
			if tc.wantErr {
				testutil.NotOk(t, err)
				return
			}
			testutil.Ok(t, err)
			testutil.Equals(t, tc.want, got)
		})
	}
}
