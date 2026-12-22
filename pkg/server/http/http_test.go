// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package http

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"google.golang.org/grpc/test/bufconn"
)

// synctest.Test controls fake time so t.Parallel() is not used.
func TestShutdown(t *testing.T) {
	const gracePeriod = 5 * time.Second

	for _, tc := range []struct {
		name        string
		gracePeriod time.Duration
		requestTime time.Duration
		expElapsed  time.Duration
		expErr      bool
	}{
		{name: "no grace period", gracePeriod: 0, requestTime: 2 * time.Second, expElapsed: 0, expErr: true},
		{name: "request finishes", gracePeriod: gracePeriod, requestTime: 2 * time.Second},
		{name: "request is cut off", gracePeriod: gracePeriod, requestTime: 10 * time.Second, expElapsed: gracePeriod, expErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				handlerDone := make(chan struct{})
				srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					defer close(handlerDone)
					time.Sleep(tc.requestTime)
					w.WriteHeader(http.StatusOK)
				})}

				listener := bufconn.Listen(1024)
				serveErr := make(chan error, 1)
				go func() { serveErr <- srv.Serve(listener) }()

				client := &http.Client{Transport: &http.Transport{
					DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return listener.DialContext(ctx) },
				}}
				respErr := make(chan error, 1)
				go func() {
					resp, err := client.Get("http://server/")
					if err == nil {
						_ = resp.Body.Close()
						if resp.StatusCode != http.StatusOK {
							err = errors.New(resp.Status)
						}
					}
					respErr <- err
				}()
				synctest.Wait()

				start := time.Now()
				Shutdown(log.NewNopLogger(), srv, tc.gracePeriod, nil)
				elapsed := time.Since(start)
				srvErr, reqErr := <-serveErr, <-respErr
				<-handlerDone

				testutil.Equals(t, http.ErrServerClosed, srvErr)
				if tc.expErr {
					testutil.Equals(t, tc.expElapsed, elapsed)
					testutil.NotOk(t, reqErr)
				} else {
					testutil.Assert(t, elapsed >= tc.requestTime && elapsed < tc.gracePeriod, "shutdown took %v", elapsed)
					testutil.Ok(t, reqErr)
				}
			})
		})
	}
}

// The shutdown reason can come from another server in the same run.Group.
func TestShutdownClosesServerForAnyReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := &http.Server{}
		listener := bufconn.Listen(1024)
		serveErr := make(chan error, 1)
		go func() { serveErr <- srv.Serve(listener) }()
		synctest.Wait()

		Shutdown(log.NewNopLogger(), srv, time.Minute, http.ErrServerClosed)
		testutil.Equals(t, http.ErrServerClosed, <-serveErr)
	})
}
