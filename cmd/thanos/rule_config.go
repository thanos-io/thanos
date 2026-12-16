// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	texttemplate "text/template"

	"github.com/pkg/errors"
	promcommonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/prometheus/config"
	// Register lightweight Prometheus service discovery plugins for alerting.alertmanagers.
	_ "github.com/prometheus/prometheus/discovery/dns"
	_ "github.com/prometheus/prometheus/discovery/file"
	_ "github.com/prometheus/prometheus/discovery/http"
	_ "github.com/prometheus/prometheus/discovery/kubernetes"
	"gopkg.in/yaml.v2"
	yamlv3 "gopkg.in/yaml.v3"

	"github.com/thanos-io/thanos/pkg/clientconfig"
)

// unsupportedRuleConfigSections lists top-level Prometheus configuration sections
// that Thanos Ruler does not execute and rejects explicitly instead of ignoring.
var unsupportedRuleConfigSections = map[string]struct{}{
	"scrape_configs":      {},
	"scrape_config_files": {},
	"remote_read":         {},
	"otlp":                {},
	"storage":             {},
	"tracing":             {},
	"runtime":             {},
}

// thanosRuleExtensionConfig holds the optional top-level `thanos:` block in --config-file.
type thanosRuleExtensionConfig struct {
	Query              []clientconfig.Config `yaml:"query,omitempty"`
	AlertQueryURL      *string               `yaml:"alert_query_url,omitempty"`
	AlertQueryTemplate *string               `yaml:"alert_query_template,omitempty"`
}

// ruleFileConfig holds the parsed Prometheus-compatible ruler configuration
// along with optional Thanos-specific extensions.
type ruleFileConfig struct {
	PromConfig *config.Config
	Thanos     thanosRuleExtensionConfig

	// Track explicit presence of optional YAML fields so omitted fields can
	// cleanly fall back to CLI flags or defaults without conflict errors.
	HasGlobalExternalLabels     bool
	HasGlobalEvaluationInterval bool
	HasGlobalRuleQueryOffset    bool
	HasRuleFiles                bool
	HasThanosQuery              bool

	AlertQueryURL      *url.URL
	AlertQueryTemplate *texttemplate.Template
}

func loadRuleFileConfig(path string, logger *slog.Logger) (*ruleFileConfig, error) {
	content, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, errors.Wrapf(err, "read rule config file %q", path)
	}
	return parseRuleFileConfig(content, filepath.Dir(path), logger)
}

func parseRuleFileConfig(content []byte, configDir string, logger *slog.Logger) (*ruleFileConfig, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	var doc yamlv3.Node
	if err := yamlv3.Unmarshal(content, &doc); err != nil {
		return nil, errors.Wrap(err, "unmarshal rule config file")
	}

	// Treat empty or null documents as an empty Prometheus configuration.
	if doc.Kind == 0 || (len(doc.Content) == 1 && doc.Content[0].Kind == yamlv3.ScalarNode && doc.Content[0].Tag == "!!null") {
		promCfg, err := config.Load("", logger)
		if err != nil {
			return nil, errors.Wrap(err, "load empty Prometheus config")
		}
		return &ruleFileConfig{PromConfig: promCfg}, nil
	}

	if len(doc.Content) != 1 || doc.Content[0].Kind != yamlv3.MappingNode {
		return nil, errors.New("rule config must be a YAML mapping")
	}

	res := &ruleFileConfig{}
	root := doc.Content[0]
	seen := make(map[string]struct{}, len(root.Content)/2)
	promRoot := yamlv3.Node{Kind: yamlv3.MappingNode, Tag: "!!map"}

	for i := 0; i < len(root.Content); i += 2 {
		k, v := root.Content[i], root.Content[i+1]
		if k.Kind != yamlv3.ScalarNode {
			return nil, errors.New("top-level rule config keys must be strings")
		}
		if _, dup := seen[k.Value]; dup {
			return nil, errors.Errorf("duplicate top-level key %q in rule config", k.Value)
		}
		seen[k.Value] = struct{}{}

		if _, unsupported := unsupportedRuleConfigSections[k.Value]; unsupported {
			return nil, errors.Errorf("unsupported configuration section %q in thanos rule --config-file", k.Value)
		}

		if k.Value == "thanos" {
			if v.Kind == yamlv3.ScalarNode && v.Tag == "!!null" {
				continue
			}
			if v.Kind != yamlv3.MappingNode {
				return nil, errors.New("thanos section must be a YAML mapping")
			}
			for j := 0; j < len(v.Content); j += 2 {
				if v.Content[j].Kind == yamlv3.ScalarNode && v.Content[j].Value == "query" {
					res.HasThanosQuery = true
				}
			}
			thanosBytes, err := yamlv3.Marshal(v)
			if err != nil {
				return nil, errors.Wrap(err, "marshal thanos config section")
			}
			// Use yaml.v2 UnmarshalStrict so clientconfig.Config's custom yaml.v2
			// UnmarshalYAML runs and unknown fields are rejected.
			if err := yaml.UnmarshalStrict(thanosBytes, &res.Thanos); err != nil {
				return nil, errors.Wrap(err, "parse thanos config section")
			}
			continue
		}

		switch k.Value {
		case "rule_files":
			res.HasRuleFiles = true
		case "global":
			if v.Kind == yamlv3.MappingNode {
				for j := 0; j < len(v.Content); j += 2 {
					gk, gv := v.Content[j], v.Content[j+1]
					if gk.Kind != yamlv3.ScalarNode {
						continue
					}
					switch gk.Value {
					case "external_labels":
						res.HasGlobalExternalLabels = true
					case "evaluation_interval":
						if gv.Tag != "!!null" {
							res.HasGlobalEvaluationInterval = true
						}
					case "rule_query_offset":
						if gv.Tag != "!!null" {
							res.HasGlobalRuleQueryOffset = true
						}
					}
				}
			}
		}

		promRoot.Content = append(promRoot.Content, k, v)
	}

	var promYAML []byte
	if len(promRoot.Content) > 0 {
		var err error
		promYAML, err = yamlv3.Marshal(&promRoot)
		if err != nil {
			return nil, errors.Wrap(err, "marshal Prometheus config section")
		}
	}

	promCfg, err := config.Load(string(promYAML), logger)
	if err != nil {
		return nil, errors.Wrap(err, "load Prometheus config")
	}

	if configDir != "" {
		promCfg.SetDirectory(configDir)
		for _, rw := range promCfg.RemoteWriteConfigs {
			if rw.GoogleIAMConfig != nil {
				rw.GoogleIAMConfig.CredentialsFile = promcommonconfig.JoinDir(configDir, rw.GoogleIAMConfig.CredentialsFile)
			}
		}
		setQueryConfigsDirectory(res.Thanos.Query, configDir)
	}
	res.PromConfig = promCfg

	if res.HasThanosQuery {
		if len(res.Thanos.Query) == 0 {
			return nil, errors.New("thanos.query must specify at least one query endpoint")
		}
		for i, q := range res.Thanos.Query {
			hasGRPC := q.GRPCConfig != nil && len(q.GRPCConfig.EndpointAddrs) > 0
			if !q.HTTPConfig.NotEmpty() && !hasGRPC {
				return nil, errors.Errorf("thanos.query[%d] must specify HTTP or gRPC endpoints", i)
			}
		}
	}

	if res.Thanos.AlertQueryURL != nil {
		u, err := url.Parse(*res.Thanos.AlertQueryURL)
		if err != nil {
			return nil, errors.Wrap(err, "parse thanos.alert_query_url")
		}
		res.AlertQueryURL = u
	}

	if res.Thanos.AlertQueryTemplate != nil {
		tmpl, err := parseAlertQueryTemplate(*res.Thanos.AlertQueryTemplate)
		if err != nil {
			return nil, errors.Wrap(err, "parse thanos.alert_query_template")
		}
		res.AlertQueryTemplate = tmpl
	}

	return res, nil
}

func setQueryConfigsDirectory(cfgs []clientconfig.Config, dir string) {
	for i := range cfgs {
		ec := &cfgs[i].HTTPConfig.EndpointsConfig
		for j := range ec.FileSDConfigs {
			for k, f := range ec.FileSDConfigs[j].Files {
				ec.FileSDConfigs[j].Files[k] = promcommonconfig.JoinDir(dir, f)
			}
		}
		hc := &cfgs[i].HTTPConfig.HTTPClientConfig
		hc.BasicAuth.PasswordFile = promcommonconfig.JoinDir(dir, hc.BasicAuth.PasswordFile)
		hc.BearerTokenFile = promcommonconfig.JoinDir(dir, hc.BearerTokenFile)
		hc.TLSConfig.CAFile = promcommonconfig.JoinDir(dir, hc.TLSConfig.CAFile)
		hc.TLSConfig.CertFile = promcommonconfig.JoinDir(dir, hc.TLSConfig.CertFile)
		hc.TLSConfig.KeyFile = promcommonconfig.JoinDir(dir, hc.TLSConfig.KeyFile)
		if hc.GoogleIAM != nil {
			hc.GoogleIAM.CredentialsFile = promcommonconfig.JoinDir(dir, hc.GoogleIAM.CredentialsFile)
		}
		hc.HTTPHeaders.SetDirectory(dir)
	}
}
