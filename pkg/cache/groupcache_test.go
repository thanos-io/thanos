// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package cache

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/route"
	"github.com/thanos-io/objstore"
	galaxyhttp "github.com/vimeo/galaxycache/http"

	"github.com/efficientgo/core/testutil"
	"github.com/thanos-io/thanos/pkg/component"
	"github.com/thanos-io/thanos/pkg/discovery/dns"
	"github.com/thanos-io/thanos/pkg/model"
	"github.com/thanos-io/thanos/pkg/prober"
	httpserver "github.com/thanos-io/thanos/pkg/server/http"
	"github.com/thanos-io/thanos/pkg/store/cache/cachekey"
)

const basePath = `/_groupcache/`
const groupName = `groupName`
const selfURLH1 = "http://localhost:12345"
const selfURLH2C = "http://localhost:12346"

func TestMain(m *testing.M) {
	reg := prometheus.NewRegistry()
	router := route.New()

	bkt := objstore.NewInMemBucket()
	defer bkt.Close()

	payload := strings.Repeat("foobar", 16*1024/6)

	if err := bkt.Upload(context.Background(), "test", strings.NewReader(payload)); err != nil {
		fmt.Printf("failed to upload: %s\n", err.Error())
		os.Exit(1)
	}

	httpServer := httpserver.New(log.NewNopLogger(), nil, component.Bucket, &prober.HTTPProbe{},
		httpserver.WithListen("0.0.0.0:12345"))
	httpServer.Handle("/", router)
	httpServerH2C := httpserver.New(log.NewNopLogger(), nil, component.Bucket, &prober.HTTPProbe{},
		httpserver.WithListen("0.0.0.0:12346"), httpserver.WithEnableH2C(true))
	httpServerH2C.Handle("/", router)

	cachingBucketConfig := NewCachingBucketConfig()
	cachingBucketConfig.CacheGet("test", nil, func(s string) bool {
		return true
	}, 16*1024, 0*time.Second, 0*time.Second, 0*time.Second)

	groupCache, err := NewGroupcacheWithConfig(
		log.NewJSONLogger(os.Stderr),
		reg,
		GroupcacheConfig{
			Peers:           []string{selfURLH1},
			SelfURL:         selfURLH1,
			GroupcacheGroup: groupName,
			DNSSDResolver:   dns.MiekgdnsResolverType,
			DNSInterval:     30 * time.Second,
			MaxSize:         model.Bytes(16 * 1024),
		},
		basePath,
		router,
		bkt,
		cachingBucketConfig,
	)
	if err != nil {
		fmt.Printf("failed creating group cache: %s\n", err.Error())
		os.Exit(1)
	}

	go func() {
		if err = httpServer.ListenAndServe(); err != nil {
			fmt.Printf("failed to listen: %s\n", err.Error())
			os.Exit(1)
		}
	}()
	go func() {
		if err = httpServerH2C.ListenAndServe(); err != nil {
			fmt.Printf("failed to listen: %s\n", err.Error())
			os.Exit(1)
		}
	}()

	defer httpServer.Shutdown(nil)
	defer httpServerH2C.Shutdown(nil)

	cachingBucketConfig.SetCacheImplementation(groupCache)

	exitVal := m.Run()

	os.Exit(exitVal)
}

type failingGetBucket struct {
	objstore.Bucket
}

func (failingGetBucket) Get(context.Context, string) (io.ReadCloser, error) {
	return nil, errors.New("backend unavailable")
}

func TestGroupcacheBucketFailureMetrics(t *testing.T) {
	const name = "block/deletion-mark.json"

	for _, tc := range []struct {
		testName           string
		bkt                objstore.Bucket
		verb               cachekey.VerbType
		getFailures        int
		attributesFailures int
	}{
		{
			testName: "missing content is expected",
			bkt:      objstore.NewInMemBucket(),
			verb:     cachekey.ContentVerb,
		},
		{
			testName:    "other content errors are counted",
			bkt:         failingGetBucket{objstore.NewInMemBucket()},
			verb:        cachekey.ContentVerb,
			getFailures: 1,
		},
		{
			testName:           "missing attributes are counted",
			bkt:                objstore.NewInMemBucket(),
			verb:               cachekey.AttributesVerb,
			attributesFailures: 1,
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			matchAll := func(string) bool { return true }

			cfg := NewCachingBucketConfig()
			cfg.CacheGet("test", nil, matchAll, 1024, time.Minute, time.Minute, time.Minute)
			cfg.CacheAttributes("test", nil, matchAll, time.Minute)

			g, err := NewGroupcacheWithConfig(
				log.NewNopLogger(),
				reg,
				GroupcacheConfig{
					Peers:           []string{selfURLH1},
					SelfURL:         selfURLH1,
					GroupcacheGroup: groupName,
					DNSSDResolver:   dns.MiekgdnsResolverType,
					DNSInterval:     time.Hour,
					MaxSize:         1024,
				},
				basePath,
				route.New(),
				objstore.WrapWithMetrics(tc.bkt, reg, "test"),
				cfg,
			)
			testutil.Ok(t, err)

			key := cachekey.BucketCacheKey{Verb: tc.verb, Name: name}.String()
			testutil.Equals(t, map[string][]byte{}, g.Fetch(context.Background(), []string{key}))
			testutil.Equals(t, int64(1), g.galaxy.Stats.BackendLoadErrors.Get())

			testutil.Ok(t, promtest.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
# HELP objstore_bucket_operation_failures_total Total number of operations against a bucket that failed, but were not expected to fail in certain way from caller perspective. Those errors have to be investigated.
# TYPE objstore_bucket_operation_failures_total counter
objstore_bucket_operation_failures_total{bucket="test",operation="attributes"} %d
objstore_bucket_operation_failures_total{bucket="test",operation="delete"} 0
objstore_bucket_operation_failures_total{bucket="test",operation="exists"} 0
objstore_bucket_operation_failures_total{bucket="test",operation="get"} %d
objstore_bucket_operation_failures_total{bucket="test",operation="get_range"} 0
objstore_bucket_operation_failures_total{bucket="test",operation="iter"} 0
objstore_bucket_operation_failures_total{bucket="test",operation="upload"} 0
`, tc.attributesFailures, tc.getFailures)), "objstore_bucket_operation_failures_total"))
		})
	}
}

// Benchmark retrieval of one key from one groupcache node.
func BenchmarkGroupcacheRetrieval(b *testing.B) {
	b.Run("h2c", func(b *testing.B) {
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		fetcher := galaxyhttp.NewHTTPFetchProtocol(&galaxyhttp.HTTPOptions{
			Transport: &http.Transport{
				Protocols: &protocols,
			},
			BasePath: basePath,
		})

		f, err := fetcher.NewFetcher(selfURLH2C)
		testutil.Ok(b, err)

		b.Run("seq", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			for b.Loop() {
				_, _, err = f.Fetch(context.Background(), groupName, cachekey.BucketCacheKey{Verb: "content", Name: "test"}.String())
				testutil.Ok(b, err)
			}
		})
		b.Run("parallel=500", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			ch := make(chan struct{})

			for range 500 {
				go func() {
					for range ch {
						_, _, err = f.Fetch(context.Background(), groupName, cachekey.BucketCacheKey{Verb: "content", Name: "test"}.String())
						testutil.Ok(b, err)
					}
				}()
			}

			for b.Loop() {
				ch <- struct{}{}
			}
			close(ch)
		})
	})
	b.Run("h1, max one TCP connection", func(b *testing.B) {
		fetcher := galaxyhttp.NewHTTPFetchProtocol(&galaxyhttp.HTTPOptions{
			BasePath: basePath,
			Transport: &http.Transport{
				MaxConnsPerHost:     1,
				MaxIdleConnsPerHost: 1,
			},
		})

		f, err := fetcher.NewFetcher(selfURLH1)
		testutil.Ok(b, err)

		b.Run("seq", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			for b.Loop() {
				_, _, err = f.Fetch(context.Background(), groupName, cachekey.BucketCacheKey{Verb: "content", Name: "test"}.String())
				testutil.Ok(b, err)
			}
		})

		b.Run("parallel=500", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			ch := make(chan struct{})

			for range 500 {
				go func() {
					for range ch {
						_, _, err = f.Fetch(context.Background(), groupName, cachekey.BucketCacheKey{Verb: "content", Name: "test"}.String())
						testutil.Ok(b, err)
					}
				}()
			}

			for b.Loop() {
				ch <- struct{}{}
			}
			close(ch)
		})
	})
	b.Run("h1, unlimited TCP connections", func(b *testing.B) {
		fetcher := galaxyhttp.NewHTTPFetchProtocol(&galaxyhttp.HTTPOptions{
			BasePath:  basePath,
			Transport: &http.Transport{},
		})

		f, err := fetcher.NewFetcher(selfURLH1)
		testutil.Ok(b, err)

		b.Run("seq", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			for b.Loop() {
				_, _, err = f.Fetch(context.Background(), groupName, cachekey.BucketCacheKey{Verb: "content", Name: "test"}.String())
				testutil.Ok(b, err)
			}
		})

		b.Run("parallel=500", func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()

			ch := make(chan struct{})

			for range 500 {
				go func() {
					for range ch {
						_, _, err = f.Fetch(context.Background(), groupName, cachekey.BucketCacheKey{Verb: "content", Name: "test"}.String())
						testutil.Ok(b, err)
					}
				}()
			}

			for b.Loop() {
				ch <- struct{}{}
			}
			close(ch)
		})
	})

}
