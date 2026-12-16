// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	texttemplate "text/template"
	"time"

	extflag "github.com/efficientgo/tools/extkingpin"
	"github.com/pkg/errors"
	promcommonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	// Register lightweight Prometheus service discovery plugins for alerting.alertmanagers.
	_ "github.com/prometheus/prometheus/discovery/dns"
	_ "github.com/prometheus/prometheus/discovery/file"
	_ "github.com/prometheus/prometheus/discovery/http"
	_ "github.com/prometheus/prometheus/discovery/kubernetes"
	"github.com/prometheus/prometheus/model/labels"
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

func pathOrContentConfigured(p *extflag.PathOrContent, loaded []byte) (bool, error) {
	if len(loaded) > 0 {
		return true, nil
	}
	if p == nil {
		return false, nil
	}
	if p.Path() != "" {
		return true, nil
	}
	content, err := p.Content()
	if err != nil {
		return false, err
	}
	return len(content) > 0, nil
}

// validateRuleConfigFlags verifies mutual exclusivity between --config-file and
// legacy per-subsystem flags. When parsed is non-nil, conditional conflicts with
// fields defined inside the config file are checked as well.
func validateRuleConfigFlags(conf ruleConfig, parsed *ruleFileConfig) error {
	rwSet, err := pathOrContentConfigured(conf.rwConfig, nil)
	if err != nil {
		return err
	}
	if rwSet {
		return errors.New("--remote-write.config* cannot be used with --config-file; configure remote_write inside --config-file")
	}

	amCfgSet, err := pathOrContentConfigured(conf.alertmgr.configPath, conf.alertmgrsConfigYAML)
	if err != nil {
		return err
	}
	if amCfgSet || len(conf.alertmgr.alertmgrURLs) > 0 {
		return errors.New("--alertmanagers.url and --alertmanagers.config* cannot be used with --config-file; configure alerting.alertmanagers inside --config-file")
	}
	if conf.alertmgr.alertmgrsTimeoutSet {
		return errors.New("--alertmanagers.send-timeout cannot be used with --config-file; configure alerting.alertmanagers[].timeout inside --config-file")
	}
	if conf.alertmgr.alertmgrsDNSSDIntervalSet {
		return errors.New("--alertmanagers.sd-dns-interval cannot be used with --config-file; configure refresh_interval on dns_sd_configs inside --config-file")
	}

	relabelSet, err := pathOrContentConfigured(conf.alertmgr.alertRelabelConfigPath, conf.alertRelabelConfigYAML)
	if err != nil {
		return err
	}
	if relabelSet {
		return errors.New("--alert.relabel-config* cannot be used with --config-file; configure alerting.alert_relabel_configs inside --config-file")
	}
	if len(conf.alertmgr.alertExcludeLabels) > 0 {
		return errors.New("--alert.label-drop cannot be used with --config-file; configure alerting.alert_relabel_configs inside --config-file")
	}

	if parsed == nil {
		return nil
	}

	queryCfgSet, err := pathOrContentConfigured(conf.query.configPath, conf.queryConfigYAML)
	if err != nil {
		return err
	}
	hasCLIQuery := len(conf.query.sdFiles) > 0 || len(conf.query.addrs) > 0 || queryCfgSet || len(conf.grpcQueryEndpoints) > 0
	if parsed.HasThanosQuery && hasCLIQuery {
		return errors.New("--query/--query.sd-files/--query.config*/--grpc-query-endpoint and thanos.query in --config-file cannot be defined at the same time")
	}
	if !parsed.HasThanosQuery && !hasCLIQuery {
		return errors.New("no query configuration parameter was given")
	}
	if parsed.Thanos.AlertQueryURL != nil && conf.alertmgr.alertQueryURLSet {
		return errors.New("--alert.query-url and thanos.alert_query_url in --config-file cannot be defined at the same time")
	}
	if parsed.Thanos.AlertQueryTemplate != nil && conf.alertmgr.alertSourceTemplateSet {
		return errors.New("--alert.query-template and thanos.alert_query_template in --config-file cannot be defined at the same time")
	}
	if parsed.HasGlobalExternalLabels && (conf.labelsSet || !conf.lset.IsEmpty()) {
		return errors.New("--label and global.external_labels in --config-file cannot be defined at the same time")
	}
	if parsed.HasGlobalEvaluationInterval && conf.evalIntervalSet {
		return errors.New("--eval-interval and global.evaluation_interval in --config-file cannot be defined at the same time")
	}
	if parsed.HasGlobalRuleQueryOffset && conf.queryOffsetSet {
		return errors.New("--rule-query-offset and global.rule_query_offset in --config-file cannot be defined at the same time")
	}
	if parsed.HasRuleFiles && conf.ruleFilesSet {
		return errors.New("--rule-file and rule_files in --config-file cannot be defined at the same time")
	}
	return nil
}

type resolvedRuleSettings struct {
	extLabels          labels.Labels
	evalInterval       time.Duration
	queryOffset        time.Duration
	ruleFiles          []string
	alertQueryURL      *url.URL
	alertQueryTemplate *texttemplate.Template
	queryConfigs       []clientconfig.Config
}

// resolveRuleFileSettings combines parsed --config-file settings with CLI fallbacks
// and writes the effective external labels back onto parsed.PromConfig so downstream
// Prometheus components (remote write and notifier) receive consistent labels.
func resolveRuleFileSettings(conf ruleConfig, parsed *ruleFileConfig, defaultAlertQueryTmpl *texttemplate.Template) resolvedRuleSettings {
	extLabels := parsed.PromConfig.GlobalConfig.ExternalLabels.Copy()
	if !parsed.HasGlobalExternalLabels && !conf.lset.IsEmpty() {
		extLabels = conf.lset.Copy()
		parsed.PromConfig.GlobalConfig.ExternalLabels = extLabels
	}

	evalInterval := conf.evalInterval
	if parsed.HasGlobalEvaluationInterval {
		evalInterval = time.Duration(parsed.PromConfig.GlobalConfig.EvaluationInterval)
	}
	if evalInterval <= 0 {
		evalInterval = time.Minute
	}

	queryOffset := conf.queryOffset
	if parsed.HasGlobalRuleQueryOffset {
		queryOffset = time.Duration(parsed.PromConfig.GlobalConfig.RuleQueryOffset)
	}

	ruleFiles := conf.ruleFiles
	if parsed.HasRuleFiles {
		ruleFiles = parsed.PromConfig.RuleFiles
	}

	alertQueryURL := conf.alertQueryURL
	if alertQueryURL == nil {
		alertQueryURL = &url.URL{}
	}
	if parsed.AlertQueryURL != nil {
		alertQueryURL = parsed.AlertQueryURL
	}

	alertQueryTmpl := defaultAlertQueryTmpl
	if parsed.AlertQueryTemplate != nil {
		alertQueryTmpl = parsed.AlertQueryTemplate
	}

	var queryConfigs []clientconfig.Config
	if parsed.HasThanosQuery {
		queryConfigs = parsed.Thanos.Query
	}

	return resolvedRuleSettings{
		extLabels:          extLabels,
		evalInterval:       evalInterval,
		queryOffset:        queryOffset,
		ruleFiles:          ruleFiles,
		alertQueryURL:      alertQueryURL,
		alertQueryTemplate: alertQueryTmpl,
		queryConfigs:       queryConfigs,
	}
}

func alertmanagerDiscoveryConfigs(promCfg *config.Config) map[string]discovery.Configs {
	amMap := promCfg.AlertingConfig.AlertmanagerConfigs.ToMap()
	res := make(map[string]discovery.Configs, len(amMap))
	for k, v := range amMap {
		res[k] = v.ServiceDiscoveryConfigs
	}
	return res
}
