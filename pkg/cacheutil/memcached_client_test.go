// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package cacheutil

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	prom_testutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sony/gobreaker"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/thanos-io/thanos/pkg/gate"
	"github.com/thanos-io/thanos/pkg/model"
)

func TestMemcachedClientConfig_validate(t *testing.T) {
	tests := map[string]struct {
		config   MemcachedClientConfig
		expected error
	}{
		"should pass on valid config": {
			config: MemcachedClientConfig{
				Addresses:                 []string{"127.0.0.1:11211"},
				MaxAsyncConcurrency:       1,
				DNSProviderUpdateInterval: time.Second,
			},
			expected: nil,
		},
		"should fail on no addresses": {
			config: MemcachedClientConfig{
				Addresses:                 []string{},
				MaxAsyncConcurrency:       1,
				DNSProviderUpdateInterval: time.Second,
			},
			expected: errMemcachedConfigNoAddrs,
		},
		"should fail on max_async_concurrency <= 0": {
			config: MemcachedClientConfig{
				Addresses:                 []string{"127.0.0.1:11211"},
				MaxAsyncConcurrency:       0,
				DNSProviderUpdateInterval: time.Second,
			},
			expected: errMemcachedMaxAsyncConcurrencyNotPositive,
		},
		"should fail on dns_provider_update_interval <= 0": {
			config: MemcachedClientConfig{
				Addresses:           []string{"127.0.0.1:11211"},
				MaxAsyncConcurrency: 1,
			},
			expected: errMemcachedDNSUpdateIntervalNotPositive,
		},
		"should fail on circuit_breaker_consecutive_failures = 0": {
			config: MemcachedClientConfig{
				Addresses:                 []string{"127.0.0.1:11211"},
				MaxAsyncConcurrency:       1,
				DNSProviderUpdateInterval: time.Second,
				SetAsyncCircuitBreaker: CircuitBreakerConfig{
					Enabled:             true,
					ConsecutiveFailures: 0,
				},
			},
			expected: errCircuitBreakerConsecutiveFailuresNotPositive,
		},
		"should fail on circuit_breaker_failure_percent <= 0": {
			config: MemcachedClientConfig{
				Addresses:                 []string{"127.0.0.1:11211"},
				MaxAsyncConcurrency:       1,
				DNSProviderUpdateInterval: time.Second,
				SetAsyncCircuitBreaker: CircuitBreakerConfig{
					Enabled:             true,
					ConsecutiveFailures: 1,
					FailurePercent:      0,
				},
			},
			expected: errCircuitBreakerFailurePercentInvalid,
		},
		"should fail on circuit_breaker_failure_percent >= 1": {
			config: MemcachedClientConfig{
				Addresses:                 []string{"127.0.0.1:11211"},
				MaxAsyncConcurrency:       1,
				DNSProviderUpdateInterval: time.Second,
				SetAsyncCircuitBreaker: CircuitBreakerConfig{
					Enabled:             true,
					ConsecutiveFailures: 1,
					FailurePercent:      1.1,
				},
			},
			expected: errCircuitBreakerFailurePercentInvalid,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			testutil.Equals(t, testData.expected, testData.config.validate())
		})
	}
}

func TestNewMemcachedClient(t *testing.T) {
	// Should return error on empty YAML config.
	conf := []byte{}
	cache, err := NewMemcachedClient(log.NewNopLogger(), "test", conf, nil)
	testutil.NotOk(t, err)
	testutil.Equals(t, (*memcachedClient)(nil), cache)

	// Should return error on invalid YAML config.
	conf = []byte("invalid")
	cache, err = NewMemcachedClient(log.NewNopLogger(), "test", conf, nil)
	testutil.NotOk(t, err)
	testutil.Equals(t, (*memcachedClient)(nil), cache)

	// Should instance a memcached client with minimum YAML config.
	conf = []byte(`
addresses:
  - 127.0.0.1:11211
  - 127.0.0.2:11211
`)
	cache, err = NewMemcachedClient(log.NewNopLogger(), "test", conf, nil)
	testutil.Ok(t, err)
	defer cache.Stop()

	testutil.Equals(t, []string{"127.0.0.1:11211", "127.0.0.2:11211"}, cache.config.Addresses)
	testutil.Equals(t, defaultMemcachedClientConfig.Timeout, cache.config.Timeout)
	testutil.Equals(t, defaultMemcachedClientConfig.MaxIdleConnections, cache.config.MaxIdleConnections)
	testutil.Equals(t, defaultMemcachedClientConfig.MaxAsyncConcurrency, cache.config.MaxAsyncConcurrency)
	testutil.Equals(t, defaultMemcachedClientConfig.MaxAsyncBufferSize, cache.config.MaxAsyncBufferSize)
	testutil.Equals(t, defaultMemcachedClientConfig.DNSProviderUpdateInterval, cache.config.DNSProviderUpdateInterval)
	testutil.Equals(t, defaultMemcachedClientConfig.MaxGetMultiConcurrency, cache.config.MaxGetMultiConcurrency)
	testutil.Equals(t, defaultMemcachedClientConfig.MaxGetMultiBatchSize, cache.config.MaxGetMultiBatchSize)
	testutil.Equals(t, defaultMemcachedClientConfig.MaxItemSize, cache.config.MaxItemSize)

	// Should instance a memcached client with configured YAML config.
	conf = []byte(`
addresses:
  - 127.0.0.1:11211
  - 127.0.0.2:11211
timeout: 1s
max_idle_connections: 1
max_async_concurrency: 1
max_async_buffer_size: 1
max_get_multi_concurrency: 1
max_item_size: 1MiB
max_get_multi_batch_size: 1
dns_provider_update_interval: 1s
`)
	cache, err = NewMemcachedClient(log.NewNopLogger(), "test", conf, nil)
	testutil.Ok(t, err)
	defer cache.Stop()

	testutil.Equals(t, []string{"127.0.0.1:11211", "127.0.0.2:11211"}, cache.config.Addresses)
	testutil.Equals(t, 1*time.Second, cache.config.Timeout)
	testutil.Equals(t, 1, cache.config.MaxIdleConnections)
	testutil.Equals(t, 1, cache.config.MaxAsyncConcurrency)
	testutil.Equals(t, 1, cache.config.MaxAsyncBufferSize)
	testutil.Equals(t, 1*time.Second, cache.config.DNSProviderUpdateInterval)
	testutil.Equals(t, 1, cache.config.MaxGetMultiConcurrency)
	testutil.Equals(t, 1, cache.config.MaxGetMultiBatchSize)
	testutil.Equals(t, model.Bytes(1024*1024), cache.config.MaxItemSize)
}

func TestMemcachedClient_SetAsync(t *testing.T) {
	ctx := context.Background()
	config := defaultMemcachedClientConfig
	config.Addresses = []string{"127.0.0.1:11211"}
	backendMock := newMemcachedClientBackendMock()

	client, err := prepare(config, backendMock)
	testutil.Ok(t, err)
	defer client.Stop()

	testutil.Ok(t, client.SetAsync("key-1", []byte("value-1"), time.Second))
	testutil.Ok(t, client.SetAsync("key-2", []byte("value-2"), time.Second))
	testutil.Ok(t, backendMock.waitItems(2))

	actual, err := client.getMultiSingle(ctx, []string{"key-1", "key-2"})
	testutil.Ok(t, err)
	testutil.Equals(t, []byte("value-1"), actual["key-1"].Value)
	testutil.Equals(t, []byte("value-2"), actual["key-2"].Value)

	testutil.Equals(t, 2.0, prom_testutil.ToFloat64(client.operations.WithLabelValues(opSet)))
	testutil.Equals(t, 1.0, prom_testutil.ToFloat64(client.operations.WithLabelValues(opGetMulti)))
	testutil.Equals(t, 0.0, prom_testutil.ToFloat64(client.failures.WithLabelValues(opSet, reasonOther)))
	testutil.Equals(t, 0.0, prom_testutil.ToFloat64(client.skipped.WithLabelValues(opSet, reasonMaxItemSize)))
}

func TestMemcachedClient_SetAsyncWithCustomMaxItemSize(t *testing.T) {
	ctx := context.Background()
	config := defaultMemcachedClientConfig
	config.Addresses = []string{"127.0.0.1:11211"}
	config.MaxItemSize = model.Bytes(10)
	backendMock := newMemcachedClientBackendMock()

	client, err := prepare(config, backendMock)
	testutil.Ok(t, err)
	defer client.Stop()

	testutil.Ok(t, client.SetAsync("key-1", []byte("value-1"), time.Second))
	testutil.Ok(t, client.SetAsync("key-2", []byte("value-2-too-long-to-be-stored"), time.Second))
	testutil.Ok(t, backendMock.waitItems(1))

	actual, err := client.getMultiSingle(ctx, []string{"key-1", "key-2"})
	testutil.Ok(t, err)
	testutil.Equals(t, []byte("value-1"), actual["key-1"].Value)
	testutil.Equals(t, (*memcache.Item)(nil), actual["key-2"])

	testutil.Equals(t, 1.0, prom_testutil.ToFloat64(client.operations.WithLabelValues(opSet)))
	testutil.Equals(t, 1.0, prom_testutil.ToFloat64(client.operations.WithLabelValues(opGetMulti)))
	testutil.Equals(t, 0.0, prom_testutil.ToFloat64(client.failures.WithLabelValues(opSet, reasonOther)))
	testutil.Equals(t, 1.0, prom_testutil.ToFloat64(client.skipped.WithLabelValues(opSet, reasonMaxItemSize)))
}

func TestMemcachedClient_GetMulti(t *testing.T) {
	tests := map[string]struct {
		maxBatchSize           int
		maxConcurrency         int
		mockedGetMultiErrors   int
		initialItems           []memcache.Item
		getKeys                []string
		expectedHits           map[string][]byte
		expectedGetMultiCount  int
		expectedGateStartCount int
	}{
		"should fetch keys in a single batch if the input keys is <= the max batch size": {
			maxBatchSize:   2,
			maxConcurrency: 5,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
			},
			getKeys: []string{"key-1", "key-2"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
			},
			expectedGetMultiCount:  1,
			expectedGateStartCount: 1,
		},
		"should fetch keys in multiple batches if the input keys is > the max batch size": {
			maxBatchSize:   2,
			maxConcurrency: 5,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
			},
			getKeys: []string{"key-1", "key-2", "key-3"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
				"key-3": []byte("value-3"),
			},
			expectedGetMultiCount:  2,
			expectedGateStartCount: 2,
		},
		"should fetch keys in multiple batches on input keys exact multiple of batch size": {
			maxBatchSize:   2,
			maxConcurrency: 5,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
				{Key: "key-4", Value: []byte("value-4")},
			},
			getKeys: []string{"key-1", "key-2", "key-3", "key-4"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
				"key-3": []byte("value-3"),
				"key-4": []byte("value-4"),
			},
			expectedGetMultiCount:  2,
			expectedGateStartCount: 2,
		},
		"should fetch keys in multiple batches on input keys exact multiple of batch size with max concurrency disabled (0)": {
			maxBatchSize:   2,
			maxConcurrency: 0,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
				{Key: "key-4", Value: []byte("value-4")},
			},
			getKeys: []string{"key-1", "key-2", "key-3", "key-4"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
				"key-3": []byte("value-3"),
				"key-4": []byte("value-4"),
			},
			expectedGetMultiCount:  2,
			expectedGateStartCount: 0,
		},
		"should fetch keys in multiple batches on input keys exact multiple of batch size with max concurrency lower than the batches": {
			maxBatchSize:   1,
			maxConcurrency: 1,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
				{Key: "key-4", Value: []byte("value-4")},
			},
			getKeys: []string{"key-1", "key-2", "key-3", "key-4"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
				"key-3": []byte("value-3"),
				"key-4": []byte("value-4"),
			},
			expectedGetMultiCount:  4,
			expectedGateStartCount: 4,
		},
		"should fetch keys in a single batch if max batch size is disabled (0)": {
			maxBatchSize:   0,
			maxConcurrency: 5,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
				{Key: "key-4", Value: []byte("value-4")},
			},
			getKeys: []string{"key-1", "key-2", "key-3", "key-4"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
				"key-3": []byte("value-3"),
				"key-4": []byte("value-4"),
			},
			expectedGetMultiCount:  1,
			expectedGateStartCount: 1,
		},
		"should fetch keys in a single batch if max batch size is disabled (0) and max concurrency is disabled (0)": {
			maxBatchSize:   0,
			maxConcurrency: 0,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
				{Key: "key-4", Value: []byte("value-4")},
			},
			getKeys: []string{"key-1", "key-2", "key-3", "key-4"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
				"key-3": []byte("value-3"),
				"key-4": []byte("value-4"),
			},
			expectedGetMultiCount:  1,
			expectedGateStartCount: 0,
		},
		"should return no hits on all keys missing": {
			maxBatchSize:   2,
			maxConcurrency: 5,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
			},
			getKeys: []string{"key-1", "key-2", "key-3", "key-4"},
			expectedHits: map[string][]byte{
				"key-1": []byte("value-1"),
				"key-2": []byte("value-2"),
			},
			expectedGetMultiCount:  2,
			expectedGateStartCount: 2,
		},
		"should return no hits on partial errors while fetching batches and no items found": {
			maxBatchSize:         2,
			maxConcurrency:       5,
			mockedGetMultiErrors: 1,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
			},
			getKeys:                []string{"key-5", "key-6", "key-7"},
			expectedHits:           map[string][]byte{},
			expectedGetMultiCount:  2,
			expectedGateStartCount: 2,
		},
		"should return no hits on all errors while fetching batches": {
			maxBatchSize:         2,
			maxConcurrency:       5,
			mockedGetMultiErrors: 2,
			initialItems: []memcache.Item{
				{Key: "key-1", Value: []byte("value-1")},
				{Key: "key-2", Value: []byte("value-2")},
				{Key: "key-3", Value: []byte("value-3")},
			},
			getKeys:                []string{"key-5", "key-6", "key-7"},
			expectedHits:           nil,
			expectedGetMultiCount:  2,
			expectedGateStartCount: 2,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			ctx := context.Background()
			config := defaultMemcachedClientConfig
			config.Addresses = []string{"127.0.0.1:11211"}
			config.MaxGetMultiBatchSize = testData.maxBatchSize
			config.MaxGetMultiConcurrency = testData.maxConcurrency

			backendMock := newMemcachedClientBackendMock()
			backendMock.getMultiErrors = testData.mockedGetMultiErrors

			client, err := prepare(config, backendMock)
			testutil.Ok(t, err)
			defer client.Stop()

			// Replace the default gate with a counting version to allow checking the number of calls.
			client.getMultiGate = newCountingGate(client.getMultiGate)

			// Populate memcached with the initial items.
			for _, item := range testData.initialItems {
				testutil.Ok(t, client.SetAsync(item.Key, item.Value, time.Second))
			}

			// Wait until initial items have been added.
			testutil.Ok(t, backendMock.waitItems(len(testData.initialItems)))

			// Read back the items.
			testutil.Equals(t, testData.expectedHits, client.GetMulti(ctx, testData.getKeys))

			// Ensure the client has interacted with the backend as expected.
			backendMock.lock.Lock()
			defer backendMock.lock.Unlock()
			testutil.Equals(t, testData.expectedGetMultiCount, backendMock.getMultiCount)

			// Ensure the client has interacted with the gate as expected.
			testutil.Equals(t, uint32(testData.expectedGateStartCount), client.getMultiGate.(*countingGate).Count())

			// Ensure metrics are tracked.
			testutil.Equals(t, float64(testData.expectedGetMultiCount), prom_testutil.ToFloat64(client.operations.WithLabelValues(opGetMulti)))
			testutil.Equals(t, float64(testData.mockedGetMultiErrors), prom_testutil.ToFloat64(client.failures.WithLabelValues(opGetMulti, reasonOther)))
		})
	}
}

func TestMemcachedClient_GetMulti_PartialResults(t *testing.T) {
	tests := map[string]struct {
		maxBatchSize          int
		expectedGetMultiCount int
	}{
		"single batch": {
			maxBatchSize:          0,
			expectedGetMultiCount: 1,
		},
		"multiple batches": {
			maxBatchSize:          2,
			expectedGetMultiCount: 2,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			config := defaultMemcachedClientConfig
			config.Addresses = []string{"127.0.0.1:11211"}
			config.MaxGetMultiBatchSize = testData.maxBatchSize

			backendMock := newMemcachedClientBackendMock()
			backendMock.getMultiFailingKeys = map[string]struct{}{"key-2": {}}

			client, err := prepare(config, backendMock)
			testutil.Ok(t, err)
			defer client.Stop()

			for _, key := range []string{"key-1", "key-2", "key-3"} {
				testutil.Ok(t, client.SetAsync(key, []byte("value-"+key), time.Second))
			}
			testutil.Ok(t, backendMock.waitItems(3))

			hits := client.GetMulti(context.Background(), []string{"key-1", "key-2", "key-3"})
			testutil.Equals(t, map[string][]byte{
				"key-1": []byte("value-key-1"),
				"key-3": []byte("value-key-3"),
			}, hits)

			backendMock.lock.Lock()
			defer backendMock.lock.Unlock()
			testutil.Equals(t, testData.expectedGetMultiCount, backendMock.getMultiCount)
			testutil.Equals(t, float64(testData.expectedGetMultiCount), prom_testutil.ToFloat64(client.operations.WithLabelValues(opGetMulti)))
			testutil.Equals(t, 1.0, prom_testutil.ToFloat64(client.failures.WithLabelValues(opGetMulti, reasonOther)))
		})
	}
}

func TestMemcachedClient_sortKeysByServer(t *testing.T) {
	config := defaultMemcachedClientConfig
	config.Addresses = []string{"127.0.0.1:11211", "127.0.0.2:11211"}
	backendMock := newMemcachedClientBackendMock()
	selector := &mockServerSelector{
		resp: map[string][]string{
			"127.0.0.1:11211": {"key1", "key2", "key4"},
			"127.0.0.2:11211": {"key5", "key3", "key6"},
		},
	}

	client, err := newMemcachedClient(log.NewNopLogger(), backendMock, selector, config, nil, "test")
	testutil.Ok(t, err)
	defer client.Stop()

	keys := []string{
		"key1",
		"key2",
		"key3",
		"key4",
		"key5",
		"key6",
	}

	sorted := client.sortKeysByServer(keys)
	testutil.ContainsStringSlice(t, sorted, []string{"key1", "key2", "key4"})
	testutil.ContainsStringSlice(t, sorted, []string{"key5", "key3", "key6"})

	// 1 server no need to sort.
	client.selector = &mockServerSelector{
		resp: map[string][]string{
			"127.0.0.1:11211": {},
		},
	}
	sorted = client.sortKeysByServer(keys)
	testutil.ContainsStringSlice(t, sorted, []string{"key1", "key2", "key3", "key4", "key5", "key6"})

	// 0 server no need to sort.
	client.selector = &mockServerSelector{
		resp: map[string][]string{},
		err:  memcache.ErrCacheMiss,
	}
	sorted = client.sortKeysByServer(keys)
	testutil.ContainsStringSlice(t, sorted, []string{"key1", "key2", "key3", "key4", "key5", "key6"})
}

type mockServerSelector struct {
	resp map[string][]string
	err  error
}

// PickServer is not used here.
func (m *mockServerSelector) PickServer(key string) (net.Addr, error) {
	panic(fmt.Sprintf("unmapped key: %s", key))
}

// Each is not used here.
func (m *mockServerSelector) Each(f func(net.Addr) error) error {
	panic("not implemented")
}

func (m *mockServerSelector) PickServerForKeys(keys []string) (map[string][]string, error) {
	return m.resp, m.err
}

func (m *mockServerSelector) SetServers(...string) error {
	return nil
}

func prepare(config MemcachedClientConfig, backendMock *memcachedClientBackendMock) (*memcachedClient, error) {
	logger := log.NewNopLogger()
	selector := &MemcachedJumpHashSelector{}
	client, err := newMemcachedClient(logger, backendMock, selector, config, nil, "test")

	return client, err
}

type memcachedClientBackendMock struct {
	lock           sync.Mutex
	items          map[string]*memcache.Item
	getMultiCount  int
	getMultiErrors int
	// Keys simulated to be stored on a failing memcached server.
	getMultiFailingKeys map[string]struct{}

	setCount  int
	setErrors int
}

func newMemcachedClientBackendMock() *memcachedClientBackendMock {
	return &memcachedClientBackendMock{
		items: map[string]*memcache.Item{},
	}
}

func (c *memcachedClientBackendMock) GetMulti(keys []string) (map[string]*memcache.Item, error) {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.getMultiCount++
	if c.getMultiCount <= c.getMultiErrors {
		return nil, errors.New("mocked GetMulti error")
	}

	var err error
	items := make(map[string]*memcache.Item)
	for _, key := range keys {
		if _, ok := c.getMultiFailingKeys[key]; ok {
			err = errors.New("mocked GetMulti server error")
			continue
		}
		if item, ok := c.items[key]; ok {
			items[key] = item
		}
	}

	return items, err
}

func (c *memcachedClientBackendMock) Set(item *memcache.Item) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	c.setCount++
	if c.setCount <= c.setErrors {
		return errors.New("mocked Set error")
	}

	c.items[item.Key] = item

	return nil
}

func (c *memcachedClientBackendMock) waitSetCount(expected int) error {
	return c.waitFor(expected, "the number of set operations", func() int { return c.setCount })
}

func (c *memcachedClientBackendMock) waitItems(expected int) error {
	return c.waitFor(expected, "items", func() int { return len(c.items) })
}

func (c *memcachedClientBackendMock) waitFor(expected int, name string, valueFunc func() int) error {
	deadline := time.Now().Add(1 * time.Second)

	for time.Now().Before(deadline) {
		c.lock.Lock()
		count := valueFunc()
		c.lock.Unlock()

		if count >= expected {
			return nil
		}
	}

	return fmt.Errorf("timeout expired while waiting for %s in the memcached mock", name)
}

// countingGate implements gate.Gate and counts the number of times Start is called.
type countingGate struct {
	wrapped gate.Gate
	count   *atomic.Uint32
}

func newCountingGate(g gate.Gate) gate.Gate {
	return &countingGate{
		wrapped: g,
		count:   atomic.NewUint32(0),
	}
}

func (c *countingGate) Start(ctx context.Context) error {
	c.count.Inc()
	return c.wrapped.Start(ctx)
}

func (c *countingGate) Done() {
	c.wrapped.Done()
}

func (c *countingGate) Count() uint32 {
	return c.count.Load()
}

func TestMultipleClientsCanUseSameRegistry(t *testing.T) {
	reg := prometheus.NewRegistry()

	config := defaultMemcachedClientConfig
	config.Addresses = []string{"127.0.0.1:11211"}

	client1, err := NewMemcachedClientWithConfig(log.NewNopLogger(), "a", config, reg)
	testutil.Ok(t, err)
	defer client1.Stop()

	client2, err := NewMemcachedClientWithConfig(log.NewNopLogger(), "b", config, reg)
	testutil.Ok(t, err)
	defer client2.Stop()
}

func TestMemcachedClient_GetMulti_ContextCancelled(t *testing.T) {
	config := defaultMemcachedClientConfig
	config.Addresses = []string{"127.0.0.1:11211"}
	config.MaxGetMultiBatchSize = 2
	config.MaxGetMultiConcurrency = 2

	// Create a new context that will be used for our "blocking" backend so that we can
	// actually stop it at the end of the test and not leak goroutines.
	backendCtx := t.Context()

	selector := &MemcachedJumpHashSelector{}
	backendMock := newMemcachedClientBlockingMock(backendCtx)

	client, err := newMemcachedClient(log.NewNopLogger(), backendMock, selector, config, prometheus.NewPedanticRegistry(), "test")
	testutil.Ok(t, err)
	defer client.Stop()

	// Immediately cancel the context that will be used for the GetMulti request. This will
	// ensure that the method called by the batching logic (getMultiSingle) returns immediately
	// instead of calling the underlying memcached client (which blocks forever in this test).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	items := client.GetMulti(ctx, []string{"key1", "key2", "key3", "key4"})
	testutil.Equals(t, 0, len(items))
}

type memcachedClientBlockingMock struct {
	ctx context.Context
}

func newMemcachedClientBlockingMock(ctx context.Context) *memcachedClientBlockingMock {
	return &memcachedClientBlockingMock{ctx: ctx}
}

func (c *memcachedClientBlockingMock) GetMulti([]string) (map[string]*memcache.Item, error) {
	// Block until this backend client is explicitly stopped so that we can ensure the memcached
	// client won't be blocked waiting for results that will never be returned.
	<-c.ctx.Done()
	return nil, nil
}

func (c *memcachedClientBlockingMock) Set(*memcache.Item) error {
	return nil
}

func TestMemcachedClient_SetAsync_CircuitBreaker(t *testing.T) {
	for _, testdata := range []struct {
		name                     string
		setErrors                int
		minRequests              uint32
		consecutiveFailures      uint32
		failurePercent           float64
		expectCircuitBreakerOpen bool
	}{
		{
			name:                     "remains closed due to min requests not satisfied",
			setErrors:                10,
			minRequests:              100,
			consecutiveFailures:      1,
			failurePercent:           0.00001,
			expectCircuitBreakerOpen: false,
		},
		{
			name:                     "opened because too many consecutive failures",
			setErrors:                10,
			minRequests:              10,
			consecutiveFailures:      10,
			failurePercent:           1,
			expectCircuitBreakerOpen: true,
		},
		{
			name:                     "opened because failure percent too high",
			setErrors:                10,
			minRequests:              10,
			consecutiveFailures:      100,
			failurePercent:           0.1,
			expectCircuitBreakerOpen: true,
		},
	} {
		t.Run(testdata.name, func(t *testing.T) {
			config := defaultMemcachedClientConfig
			config.Addresses = []string{"127.0.0.1:11211"}
			config.SetAsyncCircuitBreaker.Enabled = true
			config.SetAsyncCircuitBreaker.OpenDuration = 10 * time.Millisecond
			config.SetAsyncCircuitBreaker.HalfOpenMaxRequests = 100
			config.SetAsyncCircuitBreaker.MinRequests = testdata.minRequests
			config.SetAsyncCircuitBreaker.ConsecutiveFailures = testdata.consecutiveFailures
			config.SetAsyncCircuitBreaker.FailurePercent = testdata.failurePercent

			backendMock := newMemcachedClientBackendMock()
			backendMock.setErrors = testdata.setErrors

			client, err := prepare(config, backendMock)
			testutil.Ok(t, err)
			defer client.Stop()

			// Populate memcached with the initial items.
			for i := 0; i < testdata.setErrors; i++ {
				testutil.Ok(t, client.SetAsync(strconv.Itoa(i), []byte("value"), time.Second))
			}

			testutil.Ok(t, backendMock.waitSetCount(testdata.setErrors))
			cbimpl := client.setAsyncCircuitBreaker.(gobreakerCircuitBreaker).CircuitBreaker
			if testdata.expectCircuitBreakerOpen {
				// Trigger the state transaction.
				time.Sleep(time.Millisecond)
				testutil.Ok(t, client.SetAsync(strconv.Itoa(testdata.setErrors), []byte("value"), time.Second))

				require.Eventuallyf(t, func() bool {
					return cbimpl.State() == gobreaker.StateOpen
				}, 2*time.Second, time.Millisecond, "circuit breaker did not open")

				time.Sleep(config.SetAsyncCircuitBreaker.OpenDuration)
				for i := testdata.setErrors; i < testdata.setErrors+10; i++ {
					testutil.Ok(t, client.SetAsync(strconv.Itoa(i), []byte("value"), time.Second))
				}
				testutil.Ok(t, backendMock.waitItems(10))
			} else {
				testutil.Equals(t, gobreaker.StateClosed, cbimpl.State())
			}
		})
	}
}
