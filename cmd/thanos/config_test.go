// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"os"
	"runtime/debug"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
)

func TestConfigureGoAutoMemLimitValidation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		config  goMemLimitConfig
		wantErr bool
	}{
		{
			name:    "disabled with defaults",
			config:  goMemLimitConfig{enableAutoGoMemlimit: false, memlimitRatio: 0.9},
			wantErr: false,
		},
		{
			name:    "ratio zero",
			config:  goMemLimitConfig{memlimitRatio: 0.0},
			wantErr: true,
		},
		{
			name:    "ratio negative",
			config:  goMemLimitConfig{memlimitRatio: -0.5},
			wantErr: true,
		},
		{
			name:    "ratio greater than one",
			config:  goMemLimitConfig{memlimitRatio: 1.1},
			wantErr: true,
		},
		{
			name:    "refresh interval negative",
			config:  goMemLimitConfig{memlimitRatio: 0.9, memlimitRefresh: -time.Second},
			wantErr: true,
		},
		{
			name:    "disabled with refresh interval set",
			config:  goMemLimitConfig{enableAutoGoMemlimit: false, memlimitRatio: 0.9, memlimitRefresh: time.Minute},
			wantErr: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := configureGoAutoMemLimit(t.Context(), log.NewNopLogger(), tc.config)
			if tc.wantErr {
				testutil.NotOk(t, err)
			} else {
				testutil.Ok(t, err)
			}
		})
	}
}

// TestConfigureGoAutoMemLimitEnabled is not parallel because it mutates the process-wide memory limit.
func TestConfigureGoAutoMemLimitEnabled(t *testing.T) {
	// memlimit.Set is a no-op when either of these is set in the environment.
	for _, env := range []string{"GOMEMLIMIT", "AUTOMEMLIMIT"} {
		t.Setenv(env, "")
		testutil.Ok(t, os.Unsetenv(env))
	}

	prev := debug.SetMemoryLimit(-1)
	// t.Context() is canceled before cleanups run, so the refresh goroutine is stopped by then.
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })

	const refresh = 10 * time.Millisecond

	limit, err := configureGoAutoMemLimit(t.Context(), log.NewNopLogger(), goMemLimitConfig{
		enableAutoGoMemlimit: true,
		memlimitRatio:        0.9,
		memlimitRefresh:      refresh,
	})
	testutil.Ok(t, err)
	testutil.Assert(t, limit > 0, "expected a positive limit, got %d", limit)
	testutil.Equals(t, limit, debug.SetMemoryLimit(-1))

	// Change the limit behind memlimit's back; the refresh loop should reapply the detected one.
	debug.SetMemoryLimit(limit / 2)
	deadline := time.Now().Add(5 * time.Second)
	for debug.SetMemoryLimit(-1) != limit {
		if time.Now().After(deadline) {
			t.Fatalf("refresh did not reapply GOMEMLIMIT %d, got %d", limit, debug.SetMemoryLimit(-1))
		}
		time.Sleep(refresh)
	}
}
