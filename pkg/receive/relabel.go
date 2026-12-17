// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package receive

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/relabel"
	"gopkg.in/yaml.v2"

	"github.com/thanos-io/thanos/pkg/extkingpin"
)

// Relabeller holds the receiver relabel configuration and reloads it when
// the file it was loaded from changes, so operators do not have to restart
// the receiver to update relabel rules. The active configuration is swapped
// atomically; in-flight requests keep using the configuration they started
// with and never block on a reload.
type Relabeller struct {
	configs atomic.Pointer[[]*relabel.Config]

	configPathOrContent fileContent
	logger              log.Logger
	reloadTimer         time.Duration

	configReloadCounter       prometheus.Counter
	configReloadFailedCounter prometheus.Counter
	configLastReloadSuccess   prometheus.Gauge
}

// NewRelabeller creates a Relabeller and loads the initial configuration
// from configFile. A nil configFile yields a Relabeller with no rules.
func NewRelabeller(configFile fileContent, reg prometheus.Registerer, logger log.Logger, reloadTimer time.Duration) (*Relabeller, error) {
	if logger == nil {
		logger = log.NewNopLogger()
	}
	r := &Relabeller{
		configPathOrContent: configFile,
		logger:              logger,
		reloadTimer:         reloadTimer,
	}
	empty := []*relabel.Config{}
	r.configs.Store(&empty)

	if reg != nil {
		registerer := NewUnRegisterer(reg)
		r.configReloadCounter = promauto.With(registerer).NewCounter(
			prometheus.CounterOpts{
				Namespace: "thanos",
				Subsystem: "receive",
				Name:      "relabel_config_reload_total",
				Help:      "How many times the relabel configuration was reloaded.",
			},
		)
		r.configReloadFailedCounter = promauto.With(registerer).NewCounter(
			prometheus.CounterOpts{
				Namespace: "thanos",
				Subsystem: "receive",
				Name:      "relabel_config_reload_err_total",
				Help:      "How many times the relabel configuration failed to reload.",
			},
		)
		r.configLastReloadSuccess = promauto.With(registerer).NewGauge(
			prometheus.GaugeOpts{
				Namespace: "thanos",
				Subsystem: "receive",
				Name:      "relabel_config_last_reload_success_timestamp_seconds",
				Help:      "Timestamp of the last successful relabel configuration reload.",
			},
		)
	}

	if configFile == nil {
		return r, nil
	}
	if err := r.loadConfig(); err != nil {
		return nil, errors.Wrap(err, "load relabel config")
	}
	return r, nil
}

// Configs returns the currently active relabel configuration.
func (r *Relabeller) Configs() []*relabel.Config {
	return *r.configs.Load()
}

// CanReload reports whether the configuration came from a file and can
// therefore be reloaded when that file changes. Inline content cannot.
func (r *Relabeller) CanReload() bool {
	return r.configPathOrContent != nil && r.configPathOrContent.Path() != ""
}

// StartConfigReloader watches the relabel configuration file and reloads
// the configuration whenever its contents change. A failed reload keeps
// the previous configuration in effect.
func (r *Relabeller) StartConfigReloader(ctx context.Context) error {
	if !r.CanReload() {
		return nil
	}

	return extkingpin.PathContentReloader(ctx, r.configPathOrContent, r.logger, func() {
		level.Info(r.logger).Log("msg", "reloading relabel config")
		if err := r.loadConfig(); err != nil {
			if r.configReloadFailedCounter != nil {
				r.configReloadFailedCounter.Inc()
			}
			errMsg := fmt.Sprintf("error reloading relabel config from %s", r.configPathOrContent.Path())
			level.Error(r.logger).Log("msg", errMsg, "err", err)
			return
		}
		if r.configReloadCounter != nil {
			r.configReloadCounter.Inc()
		}
		if r.configLastReloadSuccess != nil {
			r.configLastReloadSuccess.SetToCurrentTime()
		}
	}, r.reloadTimer)
}

func (r *Relabeller) loadConfig() error {
	content, err := r.configPathOrContent.Content()
	if err != nil {
		return errors.Wrap(err, "get content of relabel configuration")
	}
	configs, err := ParseRelabelConfig(content)
	if err != nil {
		return err
	}
	r.configs.Store(&configs)
	return nil
}

// ParseRelabelConfig parses relabel configuration YAML, validating every
// rule. Empty content yields no rules.
func ParseRelabelConfig(contentYaml []byte) ([]*relabel.Config, error) {
	var relabelConfig []*relabel.Config
	if err := yaml.Unmarshal(contentYaml, &relabelConfig); err != nil {
		return nil, errors.Wrap(err, "parsing relabel configuration")
	}
	for _, cfg := range relabelConfig {
		if err := cfg.Validate(prommodel.UTF8Validation); err != nil {
			return nil, errors.Wrap(err, "validate relabel config")
		}
	}
	if relabelConfig == nil {
		relabelConfig = []*relabel.Config{}
	}
	return relabelConfig, nil
}
