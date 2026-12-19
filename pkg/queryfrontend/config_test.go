// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package queryfrontend

import (
	"fmt"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/thanos-io/thanos/internal/cortex/chunk/cache"
	"github.com/thanos-io/thanos/internal/cortex/querier/queryrange"
)

func TestConfig_Validate(t *testing.T) {

	type testCase struct {
		name   string
		config Config
		err    string
	}

	testCases := []testCase{
		{
			name: "invalid query range options",
			config: Config{
				QueryRangeConfig: QueryRangeConfig{
					SplitQueriesByInterval: 10 * time.Hour,
					HorizontalShards:       10,
					MinQuerySplitInterval:  1 * time.Hour,
					MaxQuerySplitInterval:  day,
				},
			},
			err: "split queries interval and dynamic query split interval cannot be set at the same time",
		},
		{
			name: "invalid parameters for dynamic query range split",
			config: Config{
				QueryRangeConfig: QueryRangeConfig{
					SplitQueriesByInterval: 0,
					HorizontalShards:       0,
					MinQuerySplitInterval:  1 * time.Hour,
				},
			},
			err: "min horizontal shards should be greater than 0 when query split threshold is enabled",
		},
		{
			name: "invalid parameters for dynamic query range split - 2",
			config: Config{
				QueryRangeConfig: QueryRangeConfig{
					SplitQueriesByInterval: 0,
					HorizontalShards:       10,
					MaxQuerySplitInterval:  0,
					MinQuerySplitInterval:  1 * time.Hour,
				},
			},
			err: "max query split interval should be greater than 0 when query split threshold is enabled",
		},
		{
			name: "invalid parameters for dynamic query range split - 3",
			config: Config{
				QueryRangeConfig: QueryRangeConfig{
					SplitQueriesByInterval: 0,
					HorizontalShards:       10,
					MaxQuerySplitInterval:  1 * time.Hour,
					MinQuerySplitInterval:  0,
				},
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: day,
				},
			},
			err: "min query split interval should be greater than 0 when query split threshold is enabled",
		},
		{
			name: "valid config with caching",
			config: Config{
				DownstreamURL: "localhost:8080",
				QueryRangeConfig: QueryRangeConfig{
					SplitQueriesByInterval: 10 * time.Hour,
					HorizontalShards:       0,
					MaxQuerySplitInterval:  0,
					MinQuerySplitInterval:  0,
					ResultsCacheConfig: &queryrange.ResultsCacheConfig{
						CacheConfig:                cache.Config{},
						Compression:                "",
						CacheQueryableSamplesStats: false,
					},
				},
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: day,
				},
			},
			err: "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.config.Validate()
			if tc.err != "" {
				testutil.NotOk(t, err)
				testutil.Equals(t, tc.err, err.Error())
			} else {
				testutil.Ok(t, err)
				fmt.Println(err)
			}
		})
	}
}

func TestNewCacheConfigRejectsNegativeValues(t *testing.T) {
	testCases := []struct {
		name string
		yaml string
	}{
		{
			name: "in-memory negative validity",
			yaml: "type: IN-MEMORY\nconfig:\n  max_size_items: 100\n  validity: -1h\n",
		},
		{
			name: "in-memory negative max_size_items",
			yaml: "type: IN-MEMORY\nconfig:\n  max_size_items: -100\n  validity: 1h\n",
		},
		{
			name: "memcached negative expiration",
			yaml: "type: MEMCACHED\nconfig:\n  addresses: [localhost:11211]\n  expiration: -1h\n",
		},
		{
			name: "memcached negative max_async_buffer_size",
			yaml: "type: MEMCACHED\nconfig:\n  addresses: [localhost:11211]\n  max_async_buffer_size: -100\n",
		},
		{
			name: "redis negative max_set_multi_concurrency",
			yaml: "type: REDIS\nconfig:\n  addr: localhost:6379\n  max_set_multi_concurrency: -100\n",
		},
		{
			name: "redis negative set_multi_batch_size",
			yaml: "type: REDIS\nconfig:\n  addr: localhost:6379\n  set_multi_batch_size: -100\n",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewCacheConfig(log.NewNopLogger(), []byte(tc.yaml))
			testutil.NotOk(t, err)
		})
	}
}
