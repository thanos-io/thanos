// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/prometheus/client_golang/exp/api/remote"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
)

func TestParseRuleFileConfig_Valid(t *testing.T) {
	baseDir := t.TempDir()
	cfgYAML := `
global:
  evaluation_interval: 30s
  rule_query_offset: 10s
  external_labels:
    cluster: prod-1
    replica: "0"

rule_files:
  - rules/*.yaml
  - /abs/rules.yaml

remote_write:
  - name: gcm
    url: https://monitoring.googleapis.com/v1/projects/p1/location/global/prometheus/api/v1/write
    protobuf_message: io.prometheus.write.v2.Request
    google_iam:
      credentials_file: creds/rw.json

alerting:
  alert_relabel_configs:
    - regex: replica
      action: labeldrop
  alertmanagers:
    - scheme: https
      timeout: 15s
      tls_config:
        min_version: TLS12
        ca_file: certs/am-ca.pem
      authorization:
        type: Bearer
        credentials_file: secrets/am-token
      static_configs:
        - targets: ["alertmanager:9093"]
      dns_sd_configs:
        - names: ["alertmanager.internal"]
          type: A
          port: 9093
      file_sd_configs:
        - files: ["sd/am-*.json"]
      http_sd_configs:
        - url: https://sd.example.com/alertmanagers
      kubernetes_sd_configs:
        - role: endpoints
          namespaces:
            names: ["monitoring"]

thanos:
  alert_query_url: https://console.example.com
  alert_query_template: /graph?g0.expr={{.Expr}}&t={{.FiredAt.Unix}}
  query:
    - scheme: https
      static_configs: ["querier:9090"]
      path_prefix: /v1/projects/p1/location/global/prometheus
      file_sd_configs:
        - files: ["sd/query-*.json"]
      http_config:
        bearer_token_file: secrets/query-token
        tls_config:
          ca_file: certs/query-ca.pem
        google_iam:
          credentials_file: creds/query.json
        http_headers:
          X-Scope-OrgID:
            files: ["secrets/tenant-id"]
`
	cfgPath := filepath.Join(baseDir, "config.yaml")
	testutil.Ok(t, os.WriteFile(cfgPath, []byte(cfgYAML), 0600))

	cfg, err := loadRuleFileConfig(cfgPath, nil)
	testutil.Ok(t, err)

	testutil.Equals(t, true, cfg.HasGlobalEvaluationInterval)
	testutil.Equals(t, true, cfg.HasGlobalRuleQueryOffset)
	testutil.Equals(t, true, cfg.HasGlobalExternalLabels)
	testutil.Equals(t, true, cfg.HasRuleFiles)
	testutil.Equals(t, true, cfg.HasThanosQuery)

	testutil.Equals(t, model.Duration(30*time.Second), cfg.PromConfig.GlobalConfig.EvaluationInterval)
	testutil.Equals(t, model.Duration(10*time.Second), cfg.PromConfig.GlobalConfig.RuleQueryOffset)
	testutil.Equals(t, labels.FromStrings("cluster", "prod-1", "replica", "0"), cfg.PromConfig.GlobalConfig.ExternalLabels)
	testutil.Equals(t, []string{filepath.Join(baseDir, "rules/*.yaml"), "/abs/rules.yaml"}, cfg.PromConfig.RuleFiles)

	testutil.Equals(t, 1, len(cfg.PromConfig.RemoteWriteConfigs))
	testutil.Equals(t, remote.WriteV2MessageType, cfg.PromConfig.RemoteWriteConfigs[0].ProtobufMessage)
	testutil.Equals(t, filepath.Join(baseDir, "creds/rw.json"), cfg.PromConfig.RemoteWriteConfigs[0].GoogleIAMConfig.CredentialsFile)

	testutil.Equals(t, 1, len(cfg.PromConfig.AlertingConfig.AlertRelabelConfigs))
	testutil.Equals(t, 1, len(cfg.PromConfig.AlertingConfig.AlertmanagerConfigs))
	am := cfg.PromConfig.AlertingConfig.AlertmanagerConfigs[0]
	testutil.Equals(t, 5, len(am.ServiceDiscoveryConfigs))
	testutil.Equals(t, filepath.Join(baseDir, "certs/am-ca.pem"), am.HTTPClientConfig.TLSConfig.CAFile)
	testutil.Equals(t, filepath.Join(baseDir, "secrets/am-token"), am.HTTPClientConfig.Authorization.CredentialsFile)

	testutil.Equals(t, "https://console.example.com", cfg.AlertQueryURL.String())
	testutil.Assert(t, cfg.AlertQueryTemplate != nil, "expected parsed alert query template")

	testutil.Equals(t, 1, len(cfg.Thanos.Query))
	q := cfg.Thanos.Query[0]
	testutil.Equals(t, "https", q.HTTPConfig.EndpointsConfig.Scheme)
	testutil.Equals(t, []string{filepath.Join(baseDir, "sd/query-*.json")}, q.HTTPConfig.EndpointsConfig.FileSDConfigs[0].Files)
	testutil.Equals(t, filepath.Join(baseDir, "secrets/query-token"), q.HTTPConfig.HTTPClientConfig.BearerTokenFile)
	testutil.Equals(t, filepath.Join(baseDir, "certs/query-ca.pem"), q.HTTPConfig.HTTPClientConfig.TLSConfig.CAFile)
	testutil.Equals(t, filepath.Join(baseDir, "creds/query.json"), q.HTTPConfig.HTTPClientConfig.GoogleIAM.CredentialsFile)
	testutil.Equals(t, []string{filepath.Join(baseDir, "secrets/tenant-id")}, q.HTTPConfig.HTTPClientConfig.HTTPHeaders.Headers["X-Scope-OrgID"].Files)
}

func TestParseRuleFileConfig_PlainPrometheusAndEmpty(t *testing.T) {
	for _, tc := range []struct {
		name           string
		yaml           string
		wantHasRules   bool
		wantRulesCount int
		wantHasExtLbls bool
		wantHasEval    bool
		wantHasOffset  bool
		wantHasQuery   bool
	}{
		{
			name: "plain prometheus config without thanos block",
			yaml: `
global:
  external_labels:
    env: staging
rule_files:
  - /etc/rules/*.yml
alerting:
  alertmanagers:
    - static_configs:
        - targets: ["localhost:9093"]
`,
			wantHasRules:   true,
			wantRulesCount: 1,
			wantHasExtLbls: true,
		},
		{
			name:         "explicitly empty rule_files and thanos null",
			yaml:         "rule_files: []\nthanos:\n",
			wantHasRules: true,
		},
		{
			name: "empty document",
			yaml: "# only comments\n",
		},
		{
			name: "null document",
			yaml: "null\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseRuleFileConfig([]byte(tc.yaml), "", nil)
			testutil.Ok(t, err)
			testutil.Equals(t, tc.wantHasRules, cfg.HasRuleFiles)
			testutil.Equals(t, tc.wantRulesCount, len(cfg.PromConfig.RuleFiles))
			testutil.Equals(t, tc.wantHasExtLbls, cfg.HasGlobalExternalLabels)
			testutil.Equals(t, tc.wantHasEval, cfg.HasGlobalEvaluationInterval)
			testutil.Equals(t, tc.wantHasOffset, cfg.HasGlobalRuleQueryOffset)
			testutil.Equals(t, tc.wantHasQuery, cfg.HasThanosQuery)
			testutil.Assert(t, cfg.AlertQueryURL == nil, "expected nil AlertQueryURL")
			testutil.Assert(t, cfg.AlertQueryTemplate == nil, "expected nil AlertQueryTemplate")
		})
	}
}

func TestParseRuleFileConfig_RejectsUnsupportedAndInvalid(t *testing.T) {
	for _, tc := range []struct {
		name         string
		yaml         string
		wantErrMatch string
	}{
		{
			name:         "reject scrape_configs",
			yaml:         "scrape_configs: []\n",
			wantErrMatch: `unsupported configuration section "scrape_configs"`,
		},
		{
			name:         "reject scrape_config_files",
			yaml:         "scrape_config_files:\n  - scrape/*.yml\n",
			wantErrMatch: `unsupported configuration section "scrape_config_files"`,
		},
		{
			name:         "reject remote_read",
			yaml:         "remote_read: []\n",
			wantErrMatch: `unsupported configuration section "remote_read"`,
		},
		{
			name:         "reject otlp",
			yaml:         "otlp: {}\n",
			wantErrMatch: `unsupported configuration section "otlp"`,
		},
		{
			name:         "reject storage",
			yaml:         "storage: {}\n",
			wantErrMatch: `unsupported configuration section "storage"`,
		},
		{
			name:         "reject tracing",
			yaml:         "tracing: {}\n",
			wantErrMatch: `unsupported configuration section "tracing"`,
		},
		{
			name:         "reject runtime",
			yaml:         "runtime: {}\n",
			wantErrMatch: `unsupported configuration section "runtime"`,
		},
		{
			name: "reject unregistered heavy cloud SD (ec2_sd_configs)",
			yaml: `
alerting:
  alertmanagers:
    - ec2_sd_configs:
        - region: us-east-1
`,
			wantErrMatch: "ec2_sd_configs",
		},
		{
			name: "reject unregistered heavy cloud SD (gce_sd_configs)",
			yaml: `
alerting:
  alertmanagers:
    - gce_sd_configs:
        - project: p1
          zone: us-central1-a
`,
			wantErrMatch: "gce_sd_configs",
		},
		{
			name:         "reject unknown top-level key",
			yaml:         "not_a_real_key: true\n",
			wantErrMatch: "not_a_real_key",
		},
		{
			name:         "reject unknown thanos key",
			yaml:         "thanos:\n  unknown_option: 1\n",
			wantErrMatch: "unknown_option",
		},
		{
			name:         "reject duplicate top-level key",
			yaml:         "global: {}\nglobal: {}\n",
			wantErrMatch: `duplicate top-level key "global"`,
		},
		{
			name:         "reject non-mapping top-level YAML",
			yaml:         "- item1\n- item2\n",
			wantErrMatch: "YAML mapping",
		},
		{
			name:         "reject non-mapping thanos section",
			yaml:         "thanos: []\n",
			wantErrMatch: "thanos section must be a YAML mapping",
		},
		{
			name:         "reject empty thanos.query list",
			yaml:         "thanos:\n  query: []\n",
			wantErrMatch: "thanos.query must specify at least one query endpoint",
		},
		{
			name:         "reject empty thanos.query entry",
			yaml:         "thanos:\n  query:\n    - {}\n",
			wantErrMatch: "thanos.query[0] must specify HTTP or gRPC endpoints",
		},
		{
			name:         "reject invalid alert_query_url",
			yaml:         "thanos:\n  alert_query_url: '://bad-url'\n",
			wantErrMatch: "parse thanos.alert_query_url",
		},
		{
			name:         "reject invalid alert_query_template",
			yaml:         "thanos:\n  alert_query_template: '{{.MissingField}}'\n",
			wantErrMatch: "parse thanos.alert_query_template",
		},
		{
			name:         "reject invalid evaluation_interval",
			yaml:         "global:\n  evaluation_interval: -5s\n",
			wantErrMatch: "load Prometheus config",
		},
		{
			name:         "reject invalid YAML syntax",
			yaml:         "global: [\n",
			wantErrMatch: "unmarshal rule config file",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseRuleFileConfig([]byte(tc.yaml), "", nil)
			testutil.NotOk(t, err)
			testutil.Assert(t, strings.Contains(err.Error(), tc.wantErrMatch), "expected error containing %q, got %q", tc.wantErrMatch, err.Error())
		})
	}
}

func TestValidateRuleConfigFlags(t *testing.T) {
	parsedFull, err := parseRuleFileConfig([]byte(`
global:
  evaluation_interval: 30s
  rule_query_offset: 5s
  external_labels:
    cluster: prod
rule_files:
  - /etc/rules/*.yaml
thanos:
  query:
    - static_configs: ["127.0.0.1:9090"]
  alert_query_url: https://console.example.com
  alert_query_template: /q={{.Expr}}
`), "", nil)
	testutil.Ok(t, err)

	parsedPlainProm, err := parseRuleFileConfig([]byte(`
alerting:
  alertmanagers:
    - static_configs:
        - targets: ["127.0.0.1:9093"]
`), "", nil)
	testutil.Ok(t, err)

	for _, tc := range []struct {
		name         string
		conf         ruleConfig
		parsed       *ruleFileConfig
		wantErrMatch string
	}{
		{
			name:   "valid full config file with untouched CLI defaults",
			conf:   ruleConfig{configFile: "config.yaml", ruleFiles: []string{"rules/"}, evalInterval: time.Minute},
			parsed: parsedFull,
		},
		{
			name: "valid plain prometheus config with CLI query, labels, rules, eval-interval, query-offset, alert-url",
			conf: ruleConfig{
				configFile:      "config.yaml",
				query:           queryConfig{addrs: []string{"127.0.0.1:9090"}},
				lset:            labels.FromStrings("replica", "0"),
				labelsSet:       true,
				ruleFiles:       []string{"/etc/rules/*.yaml"},
				ruleFilesSet:    true,
				evalInterval:    15 * time.Second,
				evalIntervalSet: true,
				queryOffset:     5 * time.Second,
				queryOffsetSet:  true,
				alertmgr: alertMgrConfig{
					alertQueryURLSet:       true,
					alertSourceTemplateSet: true,
				},
			},
			parsed: parsedPlainProm,
		},
		{
			name:         "reject missing query in both config file and CLI",
			conf:         ruleConfig{configFile: "config.yaml"},
			parsed:       parsedPlainProm,
			wantErrMatch: "no query configuration parameter was given",
		},
		{
			name:         "reject --alertmanagers.url with --config-file",
			conf:         ruleConfig{configFile: "config.yaml", alertmgr: alertMgrConfig{alertmgrURLs: []string{"http://am:9093"}}},
			parsed:       parsedFull,
			wantErrMatch: "--alertmanagers.url",
		},
		{
			name:         "reject --alertmanagers.config* with --config-file",
			conf:         ruleConfig{configFile: "config.yaml", alertmgrsConfigYAML: []byte("alertmanagers: []")},
			parsed:       parsedFull,
			wantErrMatch: "--alertmanagers.config*",
		},
		{
			name:         "reject --alertmanagers.send-timeout with --config-file",
			conf:         ruleConfig{configFile: "config.yaml", alertmgr: alertMgrConfig{alertmgrsTimeoutSet: true}},
			parsed:       parsedFull,
			wantErrMatch: "--alertmanagers.send-timeout",
		},
		{
			name:         "reject --alertmanagers.sd-dns-interval with --config-file",
			conf:         ruleConfig{configFile: "config.yaml", alertmgr: alertMgrConfig{alertmgrsDNSSDIntervalSet: true}},
			parsed:       parsedFull,
			wantErrMatch: "--alertmanagers.sd-dns-interval",
		},
		{
			name:         "reject --alert.relabel-config* with --config-file",
			conf:         ruleConfig{configFile: "config.yaml", alertRelabelConfigYAML: []byte("- action: keep")},
			parsed:       parsedFull,
			wantErrMatch: "--alert.relabel-config*",
		},
		{
			name:         "reject --alert.label-drop with --config-file",
			conf:         ruleConfig{configFile: "config.yaml", alertmgr: alertMgrConfig{alertExcludeLabels: []string{"replica"}}},
			parsed:       parsedFull,
			wantErrMatch: "--alert.label-drop",
		},
		{
			name:         "reject --query with thanos.query",
			conf:         ruleConfig{configFile: "config.yaml", query: queryConfig{addrs: []string{"127.0.0.1:9090"}}},
			parsed:       parsedFull,
			wantErrMatch: "thanos.query",
		},
		{
			name:         "reject --alert.query-url with thanos.alert_query_url",
			conf:         ruleConfig{configFile: "config.yaml", alertmgr: alertMgrConfig{alertQueryURLSet: true}},
			parsed:       parsedFull,
			wantErrMatch: "thanos.alert_query_url",
		},
		{
			name:         "reject --alert.query-template with thanos.alert_query_template",
			conf:         ruleConfig{configFile: "config.yaml", alertmgr: alertMgrConfig{alertSourceTemplateSet: true}},
			parsed:       parsedFull,
			wantErrMatch: "thanos.alert_query_template",
		},
		{
			name:         "reject --label with global.external_labels",
			conf:         ruleConfig{configFile: "config.yaml", lset: labels.FromStrings("a", "b"), labelsSet: true},
			parsed:       parsedFull,
			wantErrMatch: "global.external_labels",
		},
		{
			name:         "reject --eval-interval with global.evaluation_interval",
			conf:         ruleConfig{configFile: "config.yaml", evalIntervalSet: true},
			parsed:       parsedFull,
			wantErrMatch: "global.evaluation_interval",
		},
		{
			name:         "reject --rule-query-offset with global.rule_query_offset",
			conf:         ruleConfig{configFile: "config.yaml", queryOffsetSet: true},
			parsed:       parsedFull,
			wantErrMatch: "global.rule_query_offset",
		},
		{
			name:         "reject --rule-file with rule_files",
			conf:         ruleConfig{configFile: "config.yaml", ruleFilesSet: true},
			parsed:       parsedFull,
			wantErrMatch: "rule_files",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRuleConfigFlags(tc.conf, tc.parsed)
			if tc.wantErrMatch == "" {
				testutil.Ok(t, err)
				return
			}
			testutil.NotOk(t, err)
			testutil.Assert(t, strings.Contains(err.Error(), tc.wantErrMatch), "expected error containing %q, got %q", tc.wantErrMatch, err.Error())
		})
	}
}

func TestResolveRuleFileSettings(t *testing.T) {
	defaultTmpl, err := parseAlertQueryTemplate("/graph?g0.expr={{.Expr}}&g0.tab=1")
	testutil.Ok(t, err)
	cliURL, err := url.Parse("https://cli.example.com")
	testutil.Ok(t, err)

	parsedPlain, err := parseRuleFileConfig([]byte("alerting: {}\n"), "", nil)
	testutil.Ok(t, err)

	conf := ruleConfig{
		lset:          labels.FromStrings("replica", "0"),
		evalInterval:  15 * time.Second,
		queryOffset:   5 * time.Second,
		ruleFiles:     []string{"/cli/rules/*.yaml"},
		alertQueryURL: cliURL,
	}

	resolved := resolveRuleFileSettings(conf, parsedPlain, defaultTmpl)
	testutil.Equals(t, labels.FromStrings("replica", "0"), resolved.extLabels)
	testutil.Equals(t, labels.FromStrings("replica", "0"), parsedPlain.PromConfig.GlobalConfig.ExternalLabels)
	testutil.Equals(t, 15*time.Second, resolved.evalInterval)
	testutil.Equals(t, 5*time.Second, resolved.queryOffset)
	testutil.Equals(t, []string{"/cli/rules/*.yaml"}, resolved.ruleFiles)
	testutil.Equals(t, "https://cli.example.com", resolved.alertQueryURL.String())
	testutil.Equals(t, defaultTmpl, resolved.alertQueryTemplate)
	testutil.Equals(t, 0, len(resolved.queryConfigs))
}
