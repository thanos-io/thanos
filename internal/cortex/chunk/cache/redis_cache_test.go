// Copyright (c) The Cortex Authors.
// Licensed under the Apache License 2.0.

package cache

import (
	"context"
	"flag"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	prom_testutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

func TestRedisCache(t *testing.T) {
	c, err := mockRedisCache()
	require.Nil(t, err)
	defer c.redis.Close()

	keys := []string{"key1", "key2", "key3"}
	bufs := [][]byte{[]byte("data1"), []byte("data2"), []byte("data3")}
	miss := []string{"miss1", "miss2"}

	// ensure input correctness
	nHit := len(keys)
	require.Len(t, bufs, nHit)

	nMiss := len(miss)

	ctx := context.Background()

	c.Store(ctx, keys, bufs)

	// test hits
	found, data, missed := c.Fetch(ctx, keys)

	require.Len(t, found, nHit)
	require.Len(t, missed, 0)
	for i := range nHit {
		require.Equal(t, keys[i], found[i])
		require.Equal(t, bufs[i], data[i])
	}

	// test misses
	found, _, missed = c.Fetch(ctx, miss)

	require.Len(t, found, 0)
	require.Len(t, missed, nMiss)
	for i := range nMiss {
		require.Equal(t, miss[i], missed[i])
	}
}

func mockRedisCache() (*RedisCache, error) {
	redisServer, err := miniredis.Run()
	if err != nil {
		return nil, err
	}
	cl, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:  []string{redisServer.Addr()},
		DisableCache: true,
	})
	if err != nil {
		return nil, err
	}
	redisClient := &RedisClient{
		expiration: time.Minute,
		timeout:    100 * time.Millisecond,
		rdb:        cl,
	}
	return NewRedisCache("mock", redisClient, nil, log.NewNopLogger()), nil
}

func TestRedisCache_MaxItemSize(t *testing.T) {
	t.Run("enforces max_item_size", func(t *testing.T) {
		s, err := miniredis.Run()
		require.NoError(t, err)
		t.Cleanup(s.Close)

		client, err := NewRedisClient(&RedisConfig{
			Endpoint:    s.Addr(),
			Timeout:     100 * time.Millisecond,
			Expiration:  time.Minute,
			MaxItemSize: 10,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		reg := prometheus.NewRegistry()
		c := NewRedisCache("test-max-item-size", client, reg, log.NewNopLogger())

		ctx := context.Background()
		small := []byte("12345")
		exact := []byte("0123456789")
		c.Store(ctx,
			[]string{"small", "exact", "big1", "big2"},
			[][]byte{small, exact, make([]byte, 11), make([]byte, 25)},
		)

		found, data, missed := c.Fetch(ctx, []string{"small", "exact", "big1", "big2"})
		require.Equal(t, []string{"small", "exact"}, found)
		require.Equal(t, [][]byte{small, exact}, data)
		require.Equal(t, []string{"big1", "big2"}, missed)
		require.Equal(t, 2.0, prom_testutil.ToFloat64(c.skipped))

		c.Store(ctx, []string{"big3"}, [][]byte{make([]byte, 12)})
		found, _, missed = c.Fetch(ctx, []string{"big3"})
		require.Empty(t, found)
		require.Equal(t, []string{"big3"}, missed)
		require.Equal(t, 3.0, prom_testutil.ToFloat64(c.skipped))

		ok1 := []byte("abcd")
		ok2 := []byte("0123456789")
		c.Store(ctx, []string{"ok1", "ok2"}, [][]byte{ok1, ok2})
		found, data, missed = c.Fetch(ctx, []string{"ok1", "ok2"})
		require.Equal(t, []string{"ok1", "ok2"}, found)
		require.Equal(t, [][]byte{ok1, ok2}, data)
		require.Empty(t, missed)
		require.Equal(t, 3.0, prom_testutil.ToFloat64(c.skipped))
	})

	t.Run("unlimited when 0", func(t *testing.T) {
		s, err := miniredis.Run()
		require.NoError(t, err)
		t.Cleanup(s.Close)

		client, err := NewRedisClient(&RedisConfig{
			Endpoint:    s.Addr(),
			Timeout:     100 * time.Millisecond,
			Expiration:  time.Minute,
			MaxItemSize: 0,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })

		reg := prometheus.NewRegistry()
		c := NewRedisCache("test-max-item-size-unlimited", client, reg, log.NewNopLogger())

		large := make([]byte, 2048)
		for i := range large {
			large[i] = byte(i)
		}

		ctx := context.Background()
		c.Store(ctx, []string{"large"}, [][]byte{large})
		found, data, missed := c.Fetch(ctx, []string{"large"})
		require.Equal(t, []string{"large"}, found)
		require.Equal(t, [][]byte{large}, data)
		require.Empty(t, missed)
		require.Equal(t, 0.0, prom_testutil.ToFloat64(c.skipped))
	})
}

func TestRedisConfig_RegisterFlagsWithPrefix(t *testing.T) {
	var cfg RedisConfig
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg.RegisterFlagsWithPrefix("test.", "", fs)
	require.Equal(t, 0, cfg.MaxItemSize)

	require.NoError(t, fs.Parse([]string{"-test.redis.max-item-size=1048576"}))
	require.Equal(t, 1048576, cfg.MaxItemSize)
}
