// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package queryfrontend

import (
	"fmt"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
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
			name: "negative labels default time range",
			config: Config{
				DownstreamURL: "localhost:8080",
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: -day,
				},
			},
			err: "labels.default-time-range should be greater than 0",
		},
		{
			name: "negative query range max retries",
			config: Config{
				DownstreamURL: "localhost:8080",
				QueryRangeConfig: QueryRangeConfig{
					MaxRetries: -1,
				},
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: day,
				},
			},
			err: "query-range.max-retries-per-request should not be negative",
		},
		{
			name: "negative instant query max retries",
			config: Config{
				DownstreamURL: "localhost:8080",
				QueryInstantConfig: QueryInstantConfig{
					MaxRetries: -1,
				},
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: day,
				},
			},
			err: "query.max-retries-per-request should not be negative",
		},
		{
			name: "negative labels max retries",
			config: Config{
				DownstreamURL: "localhost:8080",
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: day,
					MaxRetries:       -1,
				},
			},
			err: "labels.max-retries-per-request should not be negative",
		},
		{
			name: "min query split interval greater than max",
			config: Config{
				DownstreamURL: "localhost:8080",
				QueryRangeConfig: QueryRangeConfig{
					HorizontalShards:      10,
					MinQuerySplitInterval: day,
					MaxQuerySplitInterval: time.Hour,
				},
				LabelsConfig: LabelsConfig{
					DefaultTimeRange: day,
				},
			},
			err: "min query split interval should not be greater than max query split interval",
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
