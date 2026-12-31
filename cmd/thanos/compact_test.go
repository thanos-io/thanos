// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"testing"
	"time"
)

func TestCompactConfigValidateIntervals(t *testing.T) {
	valid := func() compactConfig {
		return compactConfig{
			wait:                         true,
			waitInterval:                 5 * time.Minute,
			consistencyDelay:             30 * time.Minute,
			blockViewerSyncBlockInterval: time.Minute,
			blockViewerSyncBlockTimeout:  5 * time.Minute,
			cleanupBlocksInterval:        5 * time.Minute,
			progressCalculateInterval:    5 * time.Minute,
		}
	}

	for _, tc := range []struct {
		name    string
		mutate  func(*compactConfig)
		wantErr bool
	}{
		{name: "defaults are valid", mutate: func(*compactConfig) {}},
		{name: "zero cleanup and progress intervals disable them", mutate: func(c *compactConfig) {
			c.cleanupBlocksInterval = 0
			c.progressCalculateInterval = 0
		}},
		{name: "zero wait interval without wait is unused", mutate: func(c *compactConfig) {
			c.wait = false
			c.waitInterval = 0
		}},
		{name: "zero block viewer interval with web disabled is unused", mutate: func(c *compactConfig) {
			c.disableWeb = true
			c.blockViewerSyncBlockInterval = 0
			c.blockViewerSyncBlockTimeout = 0
		}},
		{name: "zero wait interval with wait", wantErr: true, mutate: func(c *compactConfig) {
			c.waitInterval = 0
		}},
		{name: "negative wait interval with wait", wantErr: true, mutate: func(c *compactConfig) {
			c.waitInterval = -time.Minute
		}},
		{name: "zero block viewer sync interval", wantErr: true, mutate: func(c *compactConfig) {
			c.blockViewerSyncBlockInterval = 0
		}},
		{name: "negative block viewer sync interval", wantErr: true, mutate: func(c *compactConfig) {
			c.blockViewerSyncBlockInterval = -time.Minute
		}},
		{name: "zero block viewer sync timeout", wantErr: true, mutate: func(c *compactConfig) {
			c.blockViewerSyncBlockTimeout = 0
		}},
		{name: "negative cleanup interval", wantErr: true, mutate: func(c *compactConfig) {
			c.cleanupBlocksInterval = -time.Minute
		}},
		{name: "negative progress interval", wantErr: true, mutate: func(c *compactConfig) {
			c.progressCalculateInterval = -time.Minute
		}},
		{name: "negative consistency delay", wantErr: true, mutate: func(c *compactConfig) {
			c.consistencyDelay = -time.Minute
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf := valid()
			tc.mutate(&conf)
			err := conf.validate()
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}
}
