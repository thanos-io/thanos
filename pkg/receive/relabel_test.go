// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package receive

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb/prompb"
)

// mutableFileContent is a fileContent whose content and path tests can change.
type mutableFileContent struct {
	content []byte
	path    string
}

func (m *mutableFileContent) Content() ([]byte, error) {
	if m.path != "" {
		return os.ReadFile(m.path)
	}
	return m.content, nil
}

func (m *mutableFileContent) Path() string { return m.path }

const dropFooBarRelabelConfig = `
- source_labels: [foo]
  regex: bar
  action: drop
`

func writeRequestWithFooBar() *prompb.WriteRequest {
	return &prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{
			{
				Labels: []labelpb.ZLabel{
					{Name: "__name__", Value: "test_metric"},
					{Name: "foo", Value: "bar"},
				},
				Samples: []prompb.Sample{{Timestamp: 0, Value: 1}},
			},
		},
	}
}

func TestRelabellerReload(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "relabel.yaml")
	testutil.Ok(t, os.WriteFile(path, []byte(dropFooBarRelabelConfig), 0o600))

	reg := prometheus.NewRegistry()
	relabeller, err := NewRelabeller(&mutableFileContent{path: path}, reg, nil, 10*time.Millisecond)
	testutil.Ok(t, err)
	testutil.Equals(t, true, relabeller.CanReload())
	testutil.Equals(t, 1, len(relabeller.Configs()))

	h := NewHandler(nil, &Options{Relabeller: relabeller})
	wreq := writeRequestWithFooBar()
	h.relabel(wreq)
	testutil.Equals(t, 0, len(wreq.Timeseries))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	testutil.Ok(t, relabeller.StartConfigReloader(ctx))

	// Removing the rule from the file must take effect without a restart.
	writeFileAtomically(t, path, []byte("[]\n"))
	waitFor(t, func() bool {
		return len(relabeller.Configs()) == 0
	})
	wreq = writeRequestWithFooBar()
	h.relabel(wreq)
	testutil.Equals(t, 1, len(wreq.Timeseries))
	testutil.Assert(t, promtestutil.ToFloat64(relabeller.configReloadCounter) >= 1, "reload counter must have incremented")
	testutil.Assert(t, promtestutil.ToFloat64(relabeller.configLastReloadSuccess) > 0, "last reload success timestamp must be set")

	// An invalid update must keep the previous configuration in effect.
	writeFileAtomically(t, path, []byte(dropFooBarRelabelConfig))
	waitFor(t, func() bool {
		return len(relabeller.Configs()) == 1
	})
	writeFileAtomically(t, path, []byte("- action: not-a-real-action\n"))
	waitFor(t, func() bool {
		return promtestutil.ToFloat64(relabeller.configReloadFailedCounter) >= 1
	})
	testutil.Equals(t, 1, len(relabeller.Configs()))
	wreq = writeRequestWithFooBar()
	h.relabel(wreq)
	testutil.Equals(t, 0, len(wreq.Timeseries))
}

func TestRelabellerInlineContentCannotReload(t *testing.T) {
	t.Parallel()

	relabeller, err := NewRelabeller(&mutableFileContent{content: []byte(dropFooBarRelabelConfig)}, nil, nil, time.Second)
	testutil.Ok(t, err)
	testutil.Equals(t, false, relabeller.CanReload())
	testutil.Equals(t, 1, len(relabeller.Configs()))
	testutil.Ok(t, relabeller.StartConfigReloader(context.Background()))
}

func TestRelabellerInvalidInitialConfig(t *testing.T) {
	t.Parallel()

	_, err := NewRelabeller(&mutableFileContent{content: []byte("- action: not-a-real-action\n")}, nil, nil, time.Second)
	testutil.NotOk(t, err)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met within 5s")
}

// writeFileAtomically replaces path via rename, like a Kubernetes
// ConfigMap update, so the reloader never observes a truncated file.
func writeFileAtomically(t *testing.T, path string, content []byte) {
	t.Helper()
	tmp := path + ".tmp"
	testutil.Ok(t, os.WriteFile(tmp, content, 0o600))
	testutil.Ok(t, os.Rename(tmp, path))
}
