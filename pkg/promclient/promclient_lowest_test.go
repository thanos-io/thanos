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

func TestLowestTimestampMissingMetric(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("# TYPE up gauge\nup 1\n"))
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	testutil.Ok(t, err)

	_, err = NewDefaultClient().LowestTimestamp(context.Background(), u)
	testutil.NotOk(t, err)
}
