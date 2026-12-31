// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package receive

import (
	"os"
	"path"
	"testing"
	"time"

	"github.com/thanos-io/thanos/pkg/extkingpin"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/thanos-io/thanos/pkg/gate"
)

func TestLimiter_StartConfigReloader(t *testing.T) {
	t.Parallel()

	origLimitsFile, err := os.ReadFile(path.Join("testdata", "limits_config", "good_limits.yaml"))
	testutil.Ok(t, err)
	copyLimitsFile := path.Join(t.TempDir(), "limits.yaml")
	testutil.Ok(t, os.WriteFile(copyLimitsFile, origLimitsFile, 0666))

	goodLimits, err := extkingpin.NewStaticPathContent(copyLimitsFile)
	if err != nil {
		t.Fatalf("error trying to save static limit config: %s", err)
	}
	invalidLimitsPath := path.Join("./testdata", "limits_config", "invalid_limits.yaml")
	invalidLimits, err := os.ReadFile(invalidLimitsPath)
	if err != nil {
		t.Fatalf("could not load test content at %s: %s", invalidLimitsPath, err)
	}

	limiter, err := NewLimiter(goodLimits, nil, RouterIngestor, log.NewLogfmtLogger(os.Stdout), 1*time.Second)
	testutil.Ok(t, err)

	ctx := t.Context()
	err = limiter.StartConfigReloader(ctx)
	testutil.Ok(t, err)

	time.Sleep(1 * time.Second)
	testutil.Ok(t, goodLimits.Rewrite(invalidLimits))
}

type emptyPathFile struct{}

func (e emptyPathFile) Content() ([]byte, error) {
	return []byte{}, nil
}

func (e emptyPathFile) Path() string {
	return ""
}

func TestLimiter_CanReload(t *testing.T) {
	t.Parallel()

	validLimitsPath, err := extkingpin.NewStaticPathContent(
		path.Join("testdata", "limits_config", "good_limits.yaml"),
	)
	testutil.Ok(t, err)
	emptyLimitsPath := emptyPathFile{}

	type args struct {
		configFilePath fileContent
	}
	tests := []struct {
		name       string
		args       args
		wantReload bool
	}{
		{
			name:       "Nil config file path cannot be reloaded",
			args:       args{configFilePath: nil},
			wantReload: false,
		},
		{
			name:       "Empty config file path cannot be reloaded",
			args:       args{configFilePath: emptyLimitsPath},
			wantReload: false,
		},
		{
			name:       "Valid config file path can be reloaded",
			args:       args{configFilePath: validLimitsPath},
			wantReload: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			configFile := tt.args.configFilePath
			limiter, err := NewLimiter(configFile, nil, RouterIngestor, log.NewLogfmtLogger(os.Stdout), 1*time.Second)
			testutil.Ok(t, err)
			if tt.wantReload {
				testutil.Assert(t, limiter.CanReload())
			} else {
				testutil.Assert(t, !limiter.CanReload())
			}
		})
	}
}

func gatherMetricValue(t *testing.T, reg *prometheus.Registry, metricName string) (float64, bool) {
	t.Helper()
	mfs, err := reg.Gather()
	testutil.Ok(t, err)
	for _, mf := range mfs {
		if mf.GetName() == metricName && len(mf.GetMetric()) > 0 {
			m := mf.GetMetric()[0]
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue(), true
			}
			if m.GetGauge() != nil {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func TestLimiter_ReloadResetsWriteGateToNoop(t *testing.T) {
	t.Parallel()

	limitsPath := path.Join(t.TempDir(), "limits.yaml")
	testutil.Ok(t, os.WriteFile(limitsPath, []byte("write:\n  global:\n    max_concurrency: 2\n"), 0666))

	fc, err := extkingpin.NewStaticPathContent(limitsPath)
	testutil.Ok(t, err)

	reg := prometheus.NewRegistry()
	limiter, err := NewLimiter(fc, reg, RouterIngestor, log.NewNopLogger(), 1*time.Second)
	testutil.Ok(t, err)

	testutil.Assert(t, limiter.WriteGate() != gate.NewNoop(), "expected active write gate when max_concurrency=2")
	testutil.Assert(t, limiter.ReplicationWriteGate() != gate.NewNoop(), "expected active replication write gate when max_concurrency=2")
	val, found := gatherMetricValue(t, reg, "thanos_receive_write_request_concurrent_gate_write_requests_max")
	testutil.Assert(t, found && val == 2, "expected max_concurrency metric = 2")
	replVal, replFound := gatherMetricValue(t, reg, "thanos_receive_replication_concurrent_gate_write_requests_max")
	testutil.Assert(t, replFound && replVal == 2, "expected replication max_concurrency metric = 2")

	testutil.Ok(t, fc.Rewrite([]byte("write:\n  global:\n    max_concurrency: 0\n")))
	testutil.Ok(t, limiter.loadConfig())

	testutil.Assert(t, limiter.WriteGate() == gate.NewNoop(), "expected noop write gate after reloading max_concurrency=0")
	testutil.Assert(t, limiter.ReplicationWriteGate() == gate.NewNoop(), "expected noop replication write gate after reloading max_concurrency=0")
	_, found = gatherMetricValue(t, reg, "thanos_receive_write_request_concurrent_gate_write_requests_max")
	testutil.Assert(t, !found, "expected write gate metric to be unregistered after reset to noop")
	_, replFound = gatherMetricValue(t, reg, "thanos_receive_replication_concurrent_gate_write_requests_max")
	testutil.Assert(t, !replFound, "expected replication write gate metric to be unregistered after reset to noop")
}

func TestLimiter_ReloadResetsHeadSeriesLimiterToNoop(t *testing.T) {
	t.Parallel()

	limitsPath := path.Join(t.TempDir(), "limits.yaml")
	testutil.Ok(t, os.WriteFile(limitsPath, []byte("write:\n  default:\n    head_series_limit: 100\n"), 0666))

	fc, err := extkingpin.NewStaticPathContent(limitsPath)
	testutil.Ok(t, err)

	reg := prometheus.NewRegistry()
	limiter, err := NewLimiter(fc, reg, RouterIngestor, log.NewNopLogger(), 1*time.Second)
	testutil.Ok(t, err)

	_, isNop := limiter.HeadSeriesLimiter().(*nopSeriesLimit)
	testutil.Assert(t, !isNop, "expected active head series limiter when head_series_limit=100")
	val, found := gatherMetricValue(t, reg, "thanos_receive_head_series_limit")
	testutil.Assert(t, found && val == 100, "expected head_series_limit metric = 100")

	testutil.Ok(t, fc.Rewrite([]byte("write:\n  default:\n    head_series_limit: 0\n")))
	testutil.Ok(t, limiter.loadConfig())

	_, isNop = limiter.HeadSeriesLimiter().(*nopSeriesLimit)
	testutil.Assert(t, isNop, "expected nopSeriesLimit after reloading head_series_limit=0")
	_, found = gatherMetricValue(t, reg, "thanos_receive_head_series_limit")
	testutil.Assert(t, !found, "expected head_series_limit metric to be unregistered after reset to noop")
}

func TestLimiter_FailedReloadIncrementsFailedCounter(t *testing.T) {
	t.Parallel()

	limitsPath := path.Join(t.TempDir(), "limits.yaml")
	testutil.Ok(t, os.WriteFile(limitsPath, []byte("write:\n  global:\n    max_concurrency: 2\n"), 0666))

	fc, err := extkingpin.NewStaticPathContent(limitsPath)
	testutil.Ok(t, err)

	reg := prometheus.NewRegistry()
	limiter, err := NewLimiter(fc, reg, RouterIngestor, log.NewNopLogger(), 50*time.Millisecond)
	testutil.Ok(t, err)

	testutil.Ok(t, fc.Rewrite([]byte("write: [broken\n")))

	ctx := t.Context()
	testutil.Ok(t, limiter.StartConfigReloader(ctx))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		errVal, errFound := gatherMetricValue(t, reg, "thanos_receive_limits_config_reload_err_total")
		okVal, _ := gatherMetricValue(t, reg, "thanos_receive_limits_config_reload_total")
		if errFound && errVal >= 1 {
			testutil.Equals(t, float64(1), errVal)
			testutil.Equals(t, float64(0), okVal)
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	errVal, _ := gatherMetricValue(t, reg, "thanos_receive_limits_config_reload_err_total")
	okVal, _ := gatherMetricValue(t, reg, "thanos_receive_limits_config_reload_total")
	t.Fatalf("expected failed reload counter=1 and reload counter=0, got err=%v ok=%v", errVal, okVal)
}
