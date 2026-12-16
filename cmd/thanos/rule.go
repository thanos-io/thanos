// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	texttemplate "text/template"
	"time"

	extflag "github.com/efficientgo/tools/extkingpin"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	grpc_logging "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/oklog/run"
	"github.com/opentracing/opentracing-go"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/common/route"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/notifier"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/agent"
	"github.com/prometheus/prometheus/util/compression"
	"gopkg.in/yaml.v2"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/client"
	objstoretracing "github.com/thanos-io/objstore/tracing/opentracing"

	"github.com/thanos-io/thanos/pkg/alert"
	v1 "github.com/thanos-io/thanos/pkg/api/rule"
	"github.com/thanos-io/thanos/pkg/block/metadata"
	"github.com/thanos-io/thanos/pkg/clientconfig"
	"github.com/thanos-io/thanos/pkg/component"
	"github.com/thanos-io/thanos/pkg/compressutil"
	"github.com/thanos-io/thanos/pkg/discovery/dns"
	"github.com/thanos-io/thanos/pkg/errutil"
	"github.com/thanos-io/thanos/pkg/extannotations"
	"github.com/thanos-io/thanos/pkg/extgrpc"
	"github.com/thanos-io/thanos/pkg/extkingpin"
	"github.com/thanos-io/thanos/pkg/extprom"
	extpromhttp "github.com/thanos-io/thanos/pkg/extprom/http"
	"github.com/thanos-io/thanos/pkg/extpromql"
	"github.com/thanos-io/thanos/pkg/info"
	"github.com/thanos-io/thanos/pkg/info/infopb"
	"github.com/thanos-io/thanos/pkg/logging"
	"github.com/thanos-io/thanos/pkg/logutil"
	"github.com/thanos-io/thanos/pkg/prober"
	"github.com/thanos-io/thanos/pkg/promclient"
	"github.com/thanos-io/thanos/pkg/query"
	thanosrules "github.com/thanos-io/thanos/pkg/rules"
	"github.com/thanos-io/thanos/pkg/runutil"
	grpcserver "github.com/thanos-io/thanos/pkg/server/grpc"
	httpserver "github.com/thanos-io/thanos/pkg/server/http"
	"github.com/thanos-io/thanos/pkg/shipper"
	"github.com/thanos-io/thanos/pkg/status"
	"github.com/thanos-io/thanos/pkg/store"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/thanos-io/thanos/pkg/tls"
	"github.com/thanos-io/thanos/pkg/tracing"
	"github.com/thanos-io/thanos/pkg/ui"
)

type ruleConfig struct {
	http    httpConfig
	grpc    grpcConfig
	web     webConfig
	shipper shipperConfig

	query              queryConfig
	queryConfigYAML    []byte
	grpcQueryEndpoints []string

	alertmgr               alertMgrConfig
	alertmgrsConfigYAML    []byte
	alertQueryURL          *url.URL
	alertRelabelConfigYAML []byte

	rwConfig   *extflag.PathOrContent
	configFile string

	labelsSet       bool
	ruleFilesSet    bool
	evalIntervalSet bool
	queryOffsetSet  bool

	resendDelay        time.Duration
	evalInterval       time.Duration
	queryOffset        time.Duration
	outageTolerance    time.Duration
	forGracePeriod     time.Duration
	ruleFiles          []string
	objStoreConfig     *extflag.PathOrContent
	dataDir            string
	lset               labels.Labels
	ignoredLabelNames  []string
	storeRateLimits    store.SeriesSelectLimits
	ruleConcurrentEval int64
	ruleQueueCapacity  int

	extendedFunctionsEnabled   bool
	EnableFeatures             []string
	tsdbEnableNativeHistograms bool
	tsdbFloatChunkEncoding     string
}

const (
	metadataWALRecordsFeature = "metadata-wal-records"
	stStorageFeature          = "st-storage"
	typeAndUnitLabelsFeature  = "type-and-unit-labels"
)

type Expression struct {
	Expr    string
	RawExpr string
	FiredAt time.Time
}

func (rc *ruleConfig) registerFlag(cmd extkingpin.FlagClause) {
	rc.http.registerFlag(cmd)
	rc.grpc.registerFlag(cmd)
	rc.web.registerFlag(cmd)
	rc.shipper.registerFlag(cmd)
	rc.query.registerFlag(cmd)
	rc.alertmgr.registerFlag(cmd)
	rc.storeRateLimits.RegisterFlags(cmd)
}

// registerRule registers a rule command.
func registerRule(app *extkingpin.App) {
	comp := component.Rule
	cmd := app.Command(comp.String(), "Ruler evaluating Prometheus rules against given Query nodes, exposing Store API and storing old blocks in bucket.")

	conf := &ruleConfig{}
	conf.registerFlag(cmd)

	labelStrs := cmd.Flag("label", "Labels to be applied to all generated metrics (repeated). Similar to external labels for Prometheus, used to identify ruler and its blocks as unique source.").
		PlaceHolder("<name>=\"<value>\"").
		IsSetByUser(&conf.labelsSet).
		Strings()
	tsdbBlockDuration := extkingpin.ModelDuration(cmd.Flag("tsdb.block-duration", "Block duration for TSDB block.").
		Default("2h"))
	tsdbRetention := extkingpin.ModelDuration(cmd.Flag("tsdb.retention", "Block retention time on local disk.").
		Default("48h"))
	noLockFile := cmd.Flag("tsdb.no-lockfile", "Do not create lockfile in TSDB data directory. In any case, the lockfiles will be deleted on next startup.").Default("false").Bool()
	walCompression := cmd.Flag("tsdb.wal-compression", "Compress the tsdb WAL.").Default("true").Bool()

	cmd.Flag("data-dir", "data directory").Default("data/").StringVar(&conf.dataDir)
	cmd.Flag("config-file", "Path to YAML configuration file for rule evaluation, remote write, alerting, and query endpoints. Uses the Prometheus configuration schema (global, rule_files, remote_write, alerting) with an optional top-level thanos block (query, alert_query_url, alert_query_template). Reloaded on SIGHUP and HTTP POST /-/reload.").
		Default("").StringVar(&conf.configFile)
	cmd.Flag("rule-file", "Rule files that should be used by rule manager. Can be in glob format (repeated). Note that rules are not automatically detected, use SIGHUP or do HTTP POST /-/reload to re-read them.").
		Default("rules/").
		IsSetByUser(&conf.ruleFilesSet).
		StringsVar(&conf.ruleFiles)
	cmd.Flag("resend-delay", "Minimum amount of time to wait before resending an alert to Alertmanager.").
		Default("1m").DurationVar(&conf.resendDelay)
	cmd.Flag("eval-interval", "The default evaluation interval to use.").
		Default("1m").
		IsSetByUser(&conf.evalIntervalSet).
		DurationVar(&conf.evalInterval)
	cmd.Flag("rule-query-offset", "The default rule group query_offset duration to use.").
		Default("0s").
		IsSetByUser(&conf.queryOffsetSet).
		DurationVar(&conf.queryOffset)
	cmd.Flag("for-outage-tolerance", "Max time to tolerate prometheus outage for restoring \"for\" state of alert.").
		Default("1h").DurationVar(&conf.outageTolerance)
	cmd.Flag("for-grace-period", "Minimum duration between alert and restored \"for\" state. This is maintained only for alerts with configured \"for\" time greater than grace period.").
		Default("10m").DurationVar(&conf.forGracePeriod)
	cmd.Flag("restore-ignored-label", "Label names to be ignored when restoring alerts from the remote storage. This is only used in stateless mode.").
		StringsVar(&conf.ignoredLabelNames)
	cmd.Flag("rule-concurrent-evaluation", "How many rules can be evaluated concurrently. Default is 1.").Default("1").Int64Var(&conf.ruleConcurrentEval)
	cmd.Flag("rule-queue-capacity", "The capacity of the queue for pending Alertmanager notifications. Default is 10000").Default("10000").Hidden().IntVar(&conf.ruleQueueCapacity)

	cmd.Flag("grpc-query-endpoint", "Addresses of Thanos gRPC query API servers (repeatable). The scheme may be prefixed with 'dns+' or 'dnssrv+' to detect Thanos API servers through respective DNS lookups.").
		PlaceHolder("<endpoint>").StringsVar(&conf.grpcQueryEndpoints)

	cmd.Flag("query.enable-x-functions", "Whether to enable extended rate functions (xrate, xincrease and xdelta). Only has effect when used with Thanos engine.").Default("false").BoolVar(&conf.extendedFunctionsEnabled)
	cmd.Flag("enable-feature", "Comma separated feature names to enable. Valid options for now: promql-experimental-functions (enables promql experimental functions for ruler), metadata-wal-records (enables metadata WAL records in stateless ruler for Remote Write 2.0), st-storage (enables start timestamp WAL storage in stateless ruler for Remote Write 2.0 stateless-st mode), type-and-unit-labels (enables metric type and unit labels __type__ and __unit__ in ruler)").Default("").StringsVar(&conf.EnableFeatures)

	cmd.Flag("tsdb.enable-native-histograms",
		"(Deprecated) Enables the ingestion of native histograms. This flag is a no-op now and will be removed in the future. Native histogram ingestion is always enabled.").
		Default("true").BoolVar(&conf.tsdbEnableNativeHistograms)

	cmd.Flag("tsdb.float-chunk-encoding",
		"Chunk encoding to use for float samples in local TSDB (ignored when --remote-write.config* is set for stateless mode). Supported values are: \"xor\" (default) and \"xor2\". Warning: make sure all Queriers (and any other StoreAPI clients) are already running a Thanos version with XOR2 support before changing this flag or uploading XOR2 blocks; older Queriers cannot decode XOR2 chunks, and older Thanos or Prometheus versions cannot read XOR2 blocks.").
		Default(config.FloatChunkEncodingXOR).EnumVar(&conf.tsdbFloatChunkEncoding, config.FloatChunkEncodingXOR, config.FloatChunkEncodingXOR2)

	conf.rwConfig = extflag.RegisterPathOrContent(cmd, "remote-write.config", "YAML config for the remote-write configurations, that specify servers where samples should be sent to (see https://prometheus.io/docs/prometheus/latest/configuration/configuration/#remote_write). This automatically enables stateless mode for ruler and no series will be stored in the ruler's TSDB. If an empty config (or file) is provided, the flag is ignored and ruler is run with its own TSDB.", extflag.WithEnvSubstitution())

	conf.objStoreConfig = extkingpin.RegisterCommonObjStoreFlags(cmd, "", false)

	reqLogConfig := extkingpin.RegisterRequestLoggingFlags(cmd)

	var err error
	cmd.Setup(func(g *run.Group, logger log.Logger, reg *prometheus.Registry, tracer opentracing.Tracer, reload <-chan struct{}, _ bool) error {
		conf.lset, err = parseFlagLabels(*labelStrs)
		if err != nil {
			return errors.Wrap(err, "parse labels")
		}

		conf.alertQueryURL, err = url.Parse(*conf.alertmgr.alertQueryURL)
		if err != nil {
			return errors.Wrap(err, "parse alert query url")
		}

		floatChunkEncoding, err := parseFloatChunkEncoding(conf.tsdbFloatChunkEncoding)
		if err != nil {
			return err
		}

		tsdbOpts := &tsdb.Options{
			MinBlockDuration:    int64(time.Duration(*tsdbBlockDuration) / time.Millisecond),
			MaxBlockDuration:    int64(time.Duration(*tsdbBlockDuration) / time.Millisecond),
			RetentionDuration:   int64(time.Duration(*tsdbRetention) / time.Millisecond),
			BlockReloadInterval: time.Minute,
			NoLockfile:          *noLockFile,
			WALCompression:      compressutil.ParseCompressionType(*walCompression, compression.Snappy),
			FloatChunkEncoding:  floatChunkEncoding,
		}

		agentOpts := &agent.Options{
			WALCompression:           compressutil.ParseCompressionType(*walCompression, compression.Snappy),
			NoLockfile:               *noLockFile,
			EnableMetadataWALRecords: hasFeature(conf.EnableFeatures, metadataWALRecordsFeature),
			EnableSTStorage:          hasFeature(conf.EnableFeatures, stStorageFeature),
		}

		// Parse and check query configuration.
		lookupQueries := map[string]struct{}{}
		for _, q := range conf.query.addrs {
			if _, ok := lookupQueries[q]; ok {
				return errors.Errorf("Address %s is duplicated for --query flag.", q)
			}

			lookupQueries[q] = struct{}{}
		}

		conf.queryConfigYAML, err = conf.query.configPath.Content()
		if err != nil {
			return err
		}

		if (len(conf.query.sdFiles) != 0 || len(conf.query.addrs) != 0 || len(conf.grpcQueryEndpoints) != 0) && len(conf.queryConfigYAML) != 0 {
			return errors.New("--query/--query.sd-files/--grpc-query-endpoint and --query.config* parameters cannot be defined at the same time")
		}

		if conf.configFile != "" {
			if err := validateRuleConfigFlags(*conf, nil); err != nil {
				return err
			}
		} else {
			if len(conf.query.sdFiles) == 0 && len(conf.query.addrs) == 0 && len(conf.queryConfigYAML) == 0 && len(conf.grpcQueryEndpoints) == 0 {
				return errors.New("no query configuration parameter was given")
			}

			// Parse and check alerting configuration.
			conf.alertmgrsConfigYAML, err = conf.alertmgr.configPath.Content()
			if err != nil {
				return err
			}
			if len(conf.alertmgrsConfigYAML) != 0 && len(conf.alertmgr.alertmgrURLs) != 0 {
				return errors.New("--alertmanagers.url and --alertmanagers.config* parameters cannot be defined at the same time")
			}

			conf.alertRelabelConfigYAML, err = conf.alertmgr.alertRelabelConfigPath.Content()
			if err != nil {
				return err
			}
		}

		httpLogOpts, err := logging.ParseHTTPOptions(reqLogConfig)
		if err != nil {
			return errors.Wrap(err, "error while parsing config for request logging")
		}

		grpcLogOpts, logFilterMethods, err := logging.ParsegRPCOptions(reqLogConfig)

		if err != nil {
			return errors.Wrap(err, "error while parsing config for request logging")
		}

		return runRule(
			g,
			logger,
			reg,
			tracer,
			comp,
			*conf,
			reload,
			getFlagsMap(cmd.Flags()),
			httpLogOpts,
			grpcLogOpts,
			logFilterMethods,
			tsdbOpts,
			agentOpts,
		)
	})
}

// RuleMetrics defines Thanos Ruler metrics.
type RuleMetrics struct {
	configSuccess     prometheus.Gauge
	configSuccessTime prometheus.Gauge
	duplicatedQuery   prometheus.Counter
	rulesLoaded       *prometheus.GaugeVec
	ruleEvalWarnings  *prometheus.CounterVec
}

func newRuleMetrics(reg *prometheus.Registry) *RuleMetrics {
	m := new(RuleMetrics)

	factory := promauto.With(reg)
	m.configSuccess = factory.NewGauge(prometheus.GaugeOpts{
		Name: "thanos_rule_config_last_reload_successful",
		Help: "Whether the last configuration reload attempt was successful.",
	})
	m.configSuccessTime = factory.NewGauge(prometheus.GaugeOpts{
		Name: "thanos_rule_config_last_reload_success_timestamp_seconds",
		Help: "Timestamp of the last successful configuration reload.",
	})
	m.duplicatedQuery = factory.NewCounter(prometheus.CounterOpts{
		Name: "thanos_rule_duplicated_query_addresses_total",
		Help: "The number of times a duplicated query addresses is detected from the different configs in rule.",
	})
	m.rulesLoaded = factory.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "thanos_rule_loaded_rules",
			Help: "Loaded rules partitioned by file and group.",
		},
		[]string{"strategy", "file", "group"},
	)
	m.ruleEvalWarnings = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "thanos_rule_evaluation_with_warnings_total",
			Help: "The total number of rule evaluation that were successful but had non PromQL warnings which can indicate partial error.",
		}, []string{"strategy"},
	)
	m.ruleEvalWarnings.WithLabelValues(strings.ToLower(storepb.PartialResponseStrategy_ABORT.String()))
	m.ruleEvalWarnings.WithLabelValues(strings.ToLower(storepb.PartialResponseStrategy_WARN.String()))

	return m
}

func buildCLIQueryConfigs(conf ruleConfig) ([]clientconfig.Config, error) {
	if len(conf.queryConfigYAML) > 0 {
		queryCfg, err := clientconfig.LoadConfigs(conf.queryConfigYAML)
		if err != nil {
			return nil, errors.Wrap(err, "query configuration")
		}
		return queryCfg, nil
	}

	queryCfg, err := clientconfig.BuildConfigFromHTTPAddresses(conf.query.addrs)
	if err != nil {
		return nil, errors.Wrap(err, "query configuration")
	}

	// Build the query configuration from the legacy query flags.
	if len(conf.query.sdFiles) > 0 {
		queryCfg = append(queryCfg,
			clientconfig.Config{
				HTTPConfig: clientconfig.HTTPConfig{
					EndpointsConfig: clientconfig.HTTPEndpointsConfig{
						Scheme: "http",
						FileSDConfigs: []clientconfig.HTTPFileSDConfig{{
							Files:           conf.query.sdFiles,
							RefreshInterval: model.Duration(conf.query.sdInterval),
						}},
					},
				},
			},
		)
	}

	grpcQueryCfg, err := clientconfig.BuildConfigFromGRPCAddresses(conf.grpcQueryEndpoints)
	if err != nil {
		return nil, errors.Wrap(err, "query configuration")
	}
	return append(queryCfg, grpcQueryCfg...), nil
}

func buildHTTPQueryClients(
	logger log.Logger,
	queryCfg []clientconfig.Config,
	queryProvider *dns.Provider,
	queryClientMetrics *extpromhttp.ClientMetrics,
) ([]*clientconfig.HTTPClient, []*promclient.Client, []string, error) {
	var (
		queryClients  []*clientconfig.HTTPClient
		promClients   []*promclient.Client
		grpcEndpoints []string
	)
	for _, cfg := range queryCfg {
		if cfg.HTTPConfig.NotEmpty() {
			cfg.HTTPConfig.HTTPClientConfig.ClientMetrics = queryClientMetrics
			c, err := clientconfig.NewHTTPClient(cfg.HTTPConfig.HTTPClientConfig, "query")
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to create HTTP query client: %w", err)
			}
			c.Transport = tracing.HTTPTripperware(logger, c.Transport)
			queryClient, err := clientconfig.NewClient(logger, cfg.HTTPConfig.EndpointsConfig, c, queryProvider.Clone())
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to create query client: %w", err)
			}
			queryClients = append(queryClients, queryClient)
			promClients = append(promClients, promclient.NewClient(queryClient, logger, "thanos-rule"))
		}

		if cfg.GRPCConfig != nil {
			grpcEndpoints = append(grpcEndpoints, cfg.GRPCConfig.EndpointAddrs...)
		}
	}
	return queryClients, promClients, grpcEndpoints, nil
}

type alertQueryConfig struct {
	url  *url.URL
	tmpl *texttemplate.Template
}

type queryClientSet struct {
	queryClients []*clientconfig.HTTPClient
	promClients  []*promclient.Client
}

// reloadableQueryClients manages live HTTP query clients and their discovery/DNS
// resolution goroutines across configuration reloads.
type reloadableQueryClients struct {
	logger        log.Logger
	dnsSDInterval time.Duration

	current atomic.Pointer[queryClientSet]

	mtx    sync.Mutex
	cancel context.CancelFunc
	wg     *sync.WaitGroup
	closed bool
}

func newReloadableQueryClients(logger log.Logger, dnsSDInterval time.Duration) *reloadableQueryClients {
	if dnsSDInterval <= 0 {
		dnsSDInterval = 30 * time.Second
	}
	return &reloadableQueryClients{
		logger:        logger,
		dnsSDInterval: dnsSDInterval,
	}
}

func (r *reloadableQueryClients) Get() ([]*clientconfig.HTTPClient, []*promclient.Client) {
	if s := r.current.Load(); s != nil {
		return s.queryClients, s.promClients
	}
	return nil, nil
}

func (r *reloadableQueryClients) Swap(queryClients []*clientconfig.HTTPClient, promClients []*promclient.Client) {
	r.mtx.Lock()
	defer r.mtx.Unlock()

	if r.closed {
		return
	}

	// Stop previous discovery/resolve goroutines before resolving the new set so
	// cloned dns.Providers never update their shared TxGaugeVec concurrently.
	if r.cancel != nil {
		r.cancel()
		r.wg.Wait()
	}

	// Resolve static addresses synchronously before publishing so queries immediately see endpoints.
	resolveCtx, resolveCancel := context.WithTimeout(context.Background(), 5*time.Second)
	for _, c := range queryClients {
		if err := c.Resolve(resolveCtx); err != nil {
			level.Warn(r.logger).Log("msg", "initial query endpoint resolution failed", "err", err)
		}
	}
	resolveCancel()

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}
	r.cancel = cancel
	r.wg = wg
	r.current.Store(&queryClientSet{
		queryClients: slices.Clone(queryClients),
		promClients:  slices.Clone(promClients),
	})

	clients := slices.Clone(queryClients)
	for _, c := range clients {
		wg.Add(1)
		go func(c *clientconfig.HTTPClient) {
			defer wg.Done()
			c.Discover(ctx)
		}(c)
	}
	if len(clients) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Resolve sequentially in one loop to avoid concurrent TxGaugeVec updates
			// across cloned dns.Providers.
			runutil.RepeatInfinitely(r.logger, r.dnsSDInterval, ctx.Done(), func() error {
				var errs errutil.MultiError
				for _, c := range clients {
					if err := c.Resolve(ctx); err != nil {
						errs.Add(err)
					}
				}
				return errs.Err()
			})
		}()
	}
}

func (r *reloadableQueryClients) Close() {
	r.mtx.Lock()
	defer r.mtx.Unlock()

	r.closed = true
	if r.cancel != nil {
		r.cancel()
		r.wg.Wait()
		r.cancel = nil
		r.wg = nil
	}
}

// runRule runs a rule evaluation component that continuously evaluates alerting and recording
// rules. It sends alert notifications and writes TSDB data for results like a regular Prometheus server.
func runRule(
	g *run.Group,
	logger log.Logger,
	reg *prometheus.Registry,
	tracer opentracing.Tracer,
	comp component.Component,
	conf ruleConfig,
	reloadSignal <-chan struct{},
	flagsMap map[string]string,
	httpLogOpts []logging.Option,
	grpcLogOpts []grpc_logging.Option,
	logFilterMethods []string,
	tsdbOpts *tsdb.Options,
	agentOpts *agent.Options,
) (retErr error) {
	var startupCleanup []func()
	defer func() {
		if retErr != nil {
			for i := len(startupCleanup) - 1; i >= 0; i-- {
				startupCleanup[i]()
			}
		}
	}()

	metrics := newRuleMetrics(reg)
	slogger := logutil.GoKitLogToSlog(logger)

	defaultTemplateStr := "/graph?g0.expr={{.Expr}}&g0.tab=1"
	if conf.alertmgr.alertSourceTemplate != nil {
		defaultTemplateStr = *conf.alertmgr.alertSourceTemplate
	}
	defaultAlertQueryTemplate, err := parseAlertQueryTemplate(defaultTemplateStr)
	if err != nil {
		return errors.Wrap(err, "invalid alert source template")
	}

	var (
		initialFileCfg       *ruleFileConfig
		lastAppliedPromCfg   *config.Config
		queryCfg             []clientconfig.Config
		rwCfgYAML            []byte
		isStateless          bool
		initialExtLabels     labels.Labels
		initialEvalInterval  = conf.evalInterval
		initialQueryOffset   = conf.queryOffset
		initialRuleFiles     = conf.ruleFiles
		initialAlertQueryURL = conf.alertQueryURL
		initialAlertTmpl     = defaultAlertQueryTemplate
	)
	if initialAlertQueryURL == nil {
		initialAlertQueryURL = &url.URL{}
	}

	if conf.configFile != "" {
		initialFileCfg, err = loadRuleFileConfig(conf.configFile, slogger)
		if err != nil {
			return err
		}
		if err := validateRuleConfigFlags(conf, initialFileCfg); err != nil {
			return err
		}
		resolved := resolveRuleFileSettings(conf, initialFileCfg, defaultAlertQueryTemplate)
		initialExtLabels = resolved.extLabels
		initialEvalInterval = resolved.evalInterval
		initialQueryOffset = resolved.queryOffset
		initialRuleFiles = resolved.ruleFiles
		initialAlertQueryURL = resolved.alertQueryURL
		initialAlertTmpl = resolved.alertQueryTemplate
		isStateless = len(initialFileCfg.PromConfig.RemoteWriteConfigs) > 0
		lastAppliedPromCfg = initialFileCfg.PromConfig

		if initialFileCfg.HasThanosQuery {
			queryCfg = resolved.queryConfigs
		} else {
			queryCfg, err = buildCLIQueryConfigs(conf)
			if err != nil {
				return err
			}
		}
	} else {
		initialExtLabels = conf.lset.Copy()
		queryCfg, err = buildCLIQueryConfigs(conf)
		if err != nil {
			return err
		}
		if conf.rwConfig != nil {
			rwCfgYAML, err = conf.rwConfig.Content()
			if err != nil {
				return err
			}
		}
		isStateless = len(rwCfgYAML) > 0
	}

	var (
		currentExtLabels   atomic.Pointer[labels.Labels]
		currentQueryOffset atomic.Int64
		alertQueryCfg      atomic.Pointer[alertQueryConfig]
	)
	extCopy := initialExtLabels.Copy()
	currentExtLabels.Store(&extCopy)
	currentQueryOffset.Store(int64(initialQueryOffset))
	alertQueryCfg.Store(&alertQueryConfig{url: initialAlertQueryURL, tmpl: initialAlertTmpl})

	queryProvider := dns.NewProvider(
		logger,
		extprom.WrapRegistererWithPrefix("thanos_rule_query_apis_", reg),
		dns.ResolverType(conf.query.dnsSDResolver),
	)
	queryClientMetrics := extpromhttp.NewClientMetrics(extprom.WrapRegistererWith(prometheus.Labels{"client": "query"}, reg))

	queryClients, promClients, grpcEndpoints, err := buildHTTPQueryClients(logger, queryCfg, queryProvider, queryClientMetrics)
	if err != nil {
		return err
	}
	initialGRPCEndpoints := slices.Clone(grpcEndpoints)

	queryClientsHolder := newReloadableQueryClients(logger, conf.query.dnsSDInterval)
	queryClientsHolder.Swap(queryClients, promClients)
	startupCleanup = append(startupCleanup, queryClientsHolder.Close)
	{
		done := make(chan struct{})
		g.Add(func() error {
			<-done
			return nil
		}, func(error) {
			queryClientsHolder.Close()
			close(done)
		})
	}

	var grpcEndpointSet *query.EndpointSet
	if len(grpcEndpoints) > 0 {
		dialOpts, err := extgrpc.StoreClientGRPCOpts(
			logger,
			reg,
			tracer,
		)
		if err != nil {
			return err
		}

		tlsDialOpts, err := extgrpc.StoreClientTLSCredentials(logger, false, false, "", "", "", "", "")
		if err != nil {
			return err
		}

		// No TLS config for rule component
		noTLSConfig := &tlsConfig{}

		grpcEndpointSet, err = setupEndpointSet(
			g,
			comp,
			reg,
			logger,
			nil,
			1*time.Minute,
			nil,
			1*time.Minute,
			grpcEndpoints,
			nil,
			nil,
			nil,
			conf.query.dnsSDResolver,
			conf.query.dnsSDInterval,
			5*time.Minute,
			5*time.Second,
			initialEvalInterval,
			dialOpts,
			noTLSConfig,
			tlsDialOpts,
			"", // no global compression
			[]string{},
		)
		if err != nil {
			return err
		}
	}

	var (
		appendable     storage.AppendableV2
		queryable      storage.Queryable
		statelessStore *statelessRuleStorage
		promQueryable  interface {
			storage.Queryable
			SetClients([]*clientconfig.HTTPClient, []*promclient.Client)
		}
		tsdbDB    *tsdb.DB
		tsdbStore *store.TSDBStore
	)

	enableMetadataWALRecords := hasFeature(conf.EnableFeatures, metadataWALRecordsFeature)
	enableSTStorage := hasFeature(conf.EnableFeatures, stStorageFeature)
	enableTypeAndUnitLabels := hasFeature(conf.EnableFeatures, typeAndUnitLabelsFeature)

	if isStateless {
		if conf.tsdbFloatChunkEncoding != "" && conf.tsdbFloatChunkEncoding != config.FloatChunkEncodingXOR {
			level.Warn(logger).Log("msg", "--tsdb.float-chunk-encoding has no effect in stateless remote-write mode.", "encoding", conf.tsdbFloatChunkEncoding)
		}
		if conf.configFile != "" {
			statelessStore, err = openStatelessRuleStorageWithConfig(logger, reg, conf.dataDir, initialFileCfg.PromConfig, agentOpts, enableTypeAndUnitLabels)
		} else {
			promCfg, parseErr := parseRemoteWriteConfig(rwCfgYAML, labelsTSDBToProm(initialExtLabels))
			if parseErr != nil {
				return parseErr
			}
			statelessStore, err = openStatelessRuleStorageWithConfig(logger, reg, conf.dataDir, promCfg, agentOpts, enableTypeAndUnitLabels)
		}
		if err != nil {
			return err
		}
		startupCleanup = append(startupCleanup, func() { _ = statelessStore.Close() })
		{
			done := make(chan struct{})
			g.Add(func() error {
				<-done
				return statelessStore.Close()
			}, func(error) {
				close(done)
			})
		}
		appendable = statelessStore
		// Use a separate queryable to restore the ALERTS firing states.
		// We cannot use remoteStore directly because it uses remote read for
		// query. However, remote read is not implemented in Thanos Receiver.
		promQueryable = thanosrules.NewPromClientsQueryable(logger, queryClients, promClients, conf.query.httpMethod, conf.query.step, conf.ignoredLabelNames, conf.query.doNotAddThanosParams)
		queryable = promQueryable
	} else {
		tsdbDB, err = tsdb.Open(conf.dataDir, logutil.GoKitLogToSlog(log.With(logger, "component", "tsdb")), reg, tsdbOpts, nil)
		if err != nil {
			return errors.Wrap(err, "open TSDB")
		}
		startupCleanup = append(startupCleanup, func() { _ = tsdbDB.Close() })

		level.Debug(logger).Log("msg", "removing storage lock file if any")
		if err := removeLockfileIfAny(logger, conf.dataDir); err != nil {
			return errors.Wrap(err, "remove storage lock files")
		}

		{
			done := make(chan struct{})
			g.Add(func() error {
				<-done
				return tsdbDB.Close()
			}, func(error) {
				close(done)
			})
		}
		tsdbStore = store.NewTSDBStore(logger, tsdbDB, component.Rule, initialExtLabels)
		appendable = tsdbDB
		queryable = tsdbDB
	}

	var (
		alertQ       *alert.Queue
		alertmgrs    []*alert.Alertmanager
		notifierMgr  *notifier.Manager
		discoveryMgr *discovery.Manager
	)
	if conf.configFile != "" {
		if len(initialFileCfg.PromConfig.AlertingConfig.AlertmanagerConfigs) == 0 {
			level.Warn(logger).Log("msg", "no alertmanager configured")
		}
		sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
		if err != nil {
			return errors.Wrap(err, "register alertmanager service discovery metrics")
		}
		discoveryCtx, discoveryCancel := context.WithCancel(context.Background())
		startupCleanup = append(startupCleanup, discoveryCancel)
		discoveryMgr = discovery.NewManager(
			discoveryCtx,
			slogger.With("component", "discovery manager notify"),
			reg,
			sdMetrics,
			discovery.Name("notify"),
		)
		notifierMgr = notifier.NewManager(
			&notifier.Options{
				QueueCapacity:   conf.ruleQueueCapacity,
				DrainOnShutdown: true,
				Registerer:      reg,
			},
			initialFileCfg.PromConfig.GlobalConfig.MetricNameValidationScheme,
			slogger.With("component", "notifier"),
		)
		if err := notifierMgr.ApplyConfig(initialFileCfg.PromConfig); err != nil {
			return errors.Wrap(err, "applying alerting config to notifier")
		}
		if err := discoveryMgr.ApplyConfig(alertmanagerDiscoveryConfigs(initialFileCfg.PromConfig)); err != nil {
			return errors.Wrap(err, "applying alerting config to discovery manager")
		}
		g.Add(func() error {
			return discoveryMgr.Run()
		}, func(error) {
			discoveryCancel()
		})
		g.Add(func() error {
			notifierMgr.Run(discoveryMgr.SyncCh())
			return nil
		}, func(error) {
			notifierMgr.Stop()
		})
	} else {
		// Build the Alertmanager clients from legacy flags.
		var alertingCfg alert.AlertingConfig
		if len(conf.alertmgrsConfigYAML) > 0 {
			alertingCfg, err = alert.LoadAlertingConfig(conf.alertmgrsConfigYAML)
			if err != nil {
				return err
			}
		} else {
			for _, addr := range conf.alertmgr.alertmgrURLs {
				cfg, err := alert.BuildAlertmanagerConfig(addr, conf.alertmgr.alertmgrsTimeout)
				if err != nil {
					return err
				}
				alertingCfg.Alertmanagers = append(alertingCfg.Alertmanagers, cfg)
			}
		}

		if len(alertingCfg.Alertmanagers) == 0 {
			level.Warn(logger).Log("msg", "no alertmanager configured")
		}

		var alertRelabelConfigs []*relabel.Config
		if len(conf.alertRelabelConfigYAML) > 0 {
			alertRelabelConfigs, err = alert.LoadRelabelConfigs(conf.alertRelabelConfigYAML)
			if err != nil {
				return err
			}
		}

		amProvider := dns.NewProvider(
			logger,
			extprom.WrapRegistererWithPrefix("thanos_rule_alertmanagers_", reg),
			dns.ResolverType(conf.query.dnsSDResolver),
		)
		amClientMetrics := extpromhttp.NewClientMetrics(
			extprom.WrapRegistererWith(prometheus.Labels{"client": "alertmanager"}, reg),
		)
		for _, cfg := range alertingCfg.Alertmanagers {
			cfg.HTTPClientConfig.ClientMetrics = amClientMetrics
			c, err := clientconfig.NewHTTPClient(cfg.HTTPClientConfig, "alertmanager")
			if err != nil {
				return err
			}
			c.Transport = tracing.HTTPTripperware(logger, c.Transport)
			// Each Alertmanager client has a different list of targets thus each needs its own DNS provider.
			amClient, err := clientconfig.NewClient(logger, cfg.EndpointsConfig, c, amProvider.Clone())
			if err != nil {
				return err
			}
			// Discover and resolve Alertmanager addresses.
			addDiscoveryGroups(g, amClient, conf.alertmgr.alertmgrsDNSSDInterval, logger)

			alertmgrs = append(alertmgrs, alert.NewAlertmanager(logger, amClient, time.Duration(cfg.Timeout), cfg.APIVersion))
		}
		alertQ = alert.NewQueue(logger, reg, conf.ruleQueueCapacity, 100, labelsTSDBToProm(initialExtLabels), conf.alertmgr.alertExcludeLabels, alertRelabelConfigs)
	}

	var ruleMgr *thanosrules.Manager
	{
		promQLParser := newPromQLParser(conf.EnableFeatures, conf.extendedFunctionsEnabled)
		if hasFeature(conf.EnableFeatures, promqlExperimentalFunctions) {
			level.Info(logger).Log("msg", "Experimental PromQL functions enabled.", "option", promqlExperimentalFunctions)
		}
		if enableMetadataWALRecords {
			if isStateless {
				level.Info(logger).Log("msg", "Metadata WAL records enabled.", "option", metadataWALRecordsFeature)
			} else {
				level.Warn(logger).Log("msg", "Metadata WAL records feature has no effect without stateless remote-write mode.", "option", metadataWALRecordsFeature)
			}
		}
		if enableSTStorage {
			if isStateless {
				level.Info(logger).Log("msg", "Start timestamp WAL storage enabled.", "option", stStorageFeature)
			} else {
				level.Warn(logger).Log("msg", "Start timestamp WAL storage feature has no effect without stateless remote-write mode.", "option", stStorageFeature)
			}
		}
		if enableTypeAndUnitLabels {
			level.Info(logger).Log("msg", "Type and unit labels enabled.", "option", typeAndUnitLabelsFeature)
		}

		// Run rule evaluation and alert notifications.
		notifyFunc := func(ctx context.Context, expr string, alerts ...*rules.Alert) {
			aqCfg := alertQueryCfg.Load()
			res := make([]*notifier.Alert, 0, len(alerts))
			for _, alrt := range alerts {
				// Only send actually firing alerts.
				if alrt.State == rules.StatePending {
					continue
				}
				expressionURL, err := executeAlertQueryTemplate(aqCfg.tmpl, expr, alrt.FiredAt)
				if err != nil {
					level.Warn(logger).Log("msg", "failed to generate link for expression", "expr", expr, "err", err)
				}
				a := &notifier.Alert{
					StartsAt:     alrt.FiredAt,
					Labels:       alrt.Labels,
					Annotations:  alrt.Annotations,
					GeneratorURL: aqCfg.url.String() + expressionURL,
				}
				if !alrt.ResolvedAt.IsZero() {
					a.EndsAt = alrt.ResolvedAt
				} else {
					a.EndsAt = alrt.ValidUntil
				}
				res = append(res, a)
			}
			if notifierMgr != nil {
				if len(res) > 0 {
					notifierMgr.Send(res...)
				}
				return
			}
			alertQ.Push(res)
		}

		managerOpts := rules.ManagerOptions{
			NotifyFunc:             notifyFunc,
			Logger:                 slogger,
			AppendableV2:           appendable,
			ExternalURL:            nil,
			Queryable:              queryable,
			ResendDelay:            conf.resendDelay,
			OutageTolerance:        conf.outageTolerance,
			ForGracePeriod:         conf.forGracePeriod,
			DefaultRuleQueryOffset: func() time.Duration { return time.Duration(currentQueryOffset.Load()) },
			// Only stateless remote-write mode with --enable-feature=metadata-wal-records has a WAL watcher that consumes metadata records.
			// Local TSDB mode still deduces and sets __type__/__unit__ labels when type-and-unit-labels is enabled.
			AppendMetadata:          enableMetadataWALRecords && isStateless,
			AutoRecordingMetadata:   true,
			EnableTypeAndUnitLabels: enableTypeAndUnitLabels,
			Parser:                  promQLParser,
		}
		if conf.ruleConcurrentEval > 1 {
			managerOpts.MaxConcurrentEvals = conf.ruleConcurrentEval
			managerOpts.ConcurrentEvalsEnabled = true
		}

		ctx, cancel := context.WithCancel(context.Background())
		rulesLogger := log.With(logger, "component", "rules")
		ruleMgr = thanosrules.NewManager(
			tracing.ContextWithTracer(ctx, tracer),
			reg,
			conf.dataDir,
			managerOpts,
			queryFuncCreator(rulesLogger, queryClientsHolder.Get, grpcEndpointSet, metrics.duplicatedQuery, metrics.ruleEvalWarnings, conf.query.httpMethod, conf.query.doNotAddThanosParams, promQLParser),
			initialExtLabels,
			// In our case the querying URL is the external URL because in Prometheus
			// --web.external-url points to it i.e. it points at something where the user
			// could execute the alert or recording rule's expression and get results.
			initialAlertQueryURL.String(),
		)

		// Schedule rule manager that evaluates rules.
		g.Add(func() error {
			ruleMgr.Run()
			<-ctx.Done()

			return nil
		}, func(err error) {
			cancel()
			ruleMgr.Stop()
		})
	}
	// Run the legacy alert sender when not using Prometheus notifier via --config-file.
	if notifierMgr == nil {
		sdr := alert.NewSender(logger, reg, alertmgrs)
		ctx, cancel := context.WithCancel(context.Background())
		ctx = tracing.ContextWithTracer(ctx, tracer)

		g.Add(func() error {
			for {
				tracing.DoInSpan(ctx, "/send_alerts", func(ctx context.Context) {
					sdr.Send(ctx, alertQ.Pop(ctx.Done()))
				})

				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
			}
		}, func(error) {
			cancel()
		})
	}

	reloadAll := func() error {
		if conf.configFile == "" {
			return reloadRules(logger, conf.ruleFiles, ruleMgr, conf.evalInterval, metrics)
		}

		failReload := func(err error) error {
			metrics.configSuccess.Set(0)
			return err
		}

		parsed, err := loadRuleFileConfig(conf.configFile, slogger)
		if err != nil {
			return failReload(err)
		}
		if err := validateRuleConfigFlags(conf, parsed); err != nil {
			return failReload(err)
		}

		nextStateless := len(parsed.PromConfig.RemoteWriteConfigs) > 0
		if isStateless && !nextStateless {
			return failReload(errors.New("cannot disable remote_write on reload when ruler started in stateless mode; restart required"))
		}
		if !isStateless && nextStateless {
			return failReload(errors.New("cannot enable remote_write on reload when ruler started in TSDB mode; restart required"))
		}

		resolved := resolveRuleFileSettings(conf, parsed, defaultAlertQueryTemplate)

		var (
			newQClients []*clientconfig.HTTPClient
			newPClients []*promclient.Client
		)
		if parsed.HasThanosQuery {
			var newGRPCEndpoints []string
			newQClients, newPClients, newGRPCEndpoints, err = buildHTTPQueryClients(logger, resolved.queryConfigs, queryProvider, queryClientMetrics)
			if err != nil {
				return failReload(err)
			}
			if !slices.Equal(initialGRPCEndpoints, newGRPCEndpoints) {
				return failReload(errors.New("reloading grpc_config query endpoints is not supported; restart required"))
			}
		}

		if statelessStore != nil {
			if err := statelessStore.ApplyConfig(parsed.PromConfig); err != nil {
				return failReload(errors.Wrap(err, "applying config to remote storage"))
			}
		}

		if err := notifierMgr.ApplyConfig(parsed.PromConfig); err != nil {
			if statelessStore != nil && lastAppliedPromCfg != nil {
				if rbErr := statelessStore.ApplyConfig(lastAppliedPromCfg); rbErr != nil {
					level.Error(logger).Log("msg", "failed to roll back remote storage config after notifier reload error", "err", rbErr)
				}
			}
			return failReload(errors.Wrap(err, "applying alerting config to notifier"))
		}

		if err := discoveryMgr.ApplyConfig(alertmanagerDiscoveryConfigs(parsed.PromConfig)); err != nil {
			return failReload(errors.Wrap(err, "applying alerting config to discovery manager"))
		}

		if parsed.HasThanosQuery {
			queryClientsHolder.Swap(newQClients, newPClients)
			if promQueryable != nil {
				promQueryable.SetClients(newQClients, newPClients)
			}
		}
		alertQueryCfg.Store(&alertQueryConfig{url: resolved.alertQueryURL, tmpl: resolved.alertQueryTemplate})
		currentQueryOffset.Store(int64(resolved.queryOffset))
		nextExt := resolved.extLabels.Copy()
		currentExtLabels.Store(&nextExt)
		if tsdbStore != nil {
			tsdbStore.SetExtLset(nextExt)
		}
		ruleMgr.SetExternalConfig(nextExt, resolved.alertQueryURL.String())
		lastAppliedPromCfg = parsed.PromConfig

		return reloadRules(logger, resolved.ruleFiles, ruleMgr, resolved.evalInterval, metrics)
	}

	// Handle reload and termination interrupts.
	reloadWebhandler := make(chan chan error)
	{
		ctx, cancel := context.WithCancel(context.Background())
		g.Add(func() error {
			// Initialize rules.
			if err := reloadRules(logger, initialRuleFiles, ruleMgr, initialEvalInterval, metrics); err != nil {
				level.Error(logger).Log("msg", "initialize rules failed", "err", err)
				return err
			}
			for {
				select {
				case <-reloadSignal:
					if err := reloadAll(); err != nil {
						level.Error(logger).Log("msg", "reload rules by sighup failed", "err", err)
					}
				case reloadMsg := <-reloadWebhandler:
					err := reloadAll()
					if err != nil {
						level.Error(logger).Log("msg", "reload rules by webhandler failed", "err", err)
					}
					reloadMsg <- err
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}, func(error) {
			cancel()
		})
	}

	grpcProbe := prober.NewGRPC()
	httpProbe := prober.NewHTTP()
	statusProber := prober.Combine(
		httpProbe,
		grpcProbe,
		prober.NewInstrumentation(comp, logger, extprom.WrapRegistererWithPrefix("thanos_", reg)),
	)

	// Start gRPC server.
	tlsCfg, err := tls.NewServerConfig(log.With(logger, "protocol", "gRPC"), conf.grpc.tlsSrvCert, conf.grpc.tlsSrvKey, conf.grpc.tlsSrvClientCA, conf.grpc.tlsMinVersion, conf.grpc.tlsCiphers, conf.grpc.tlsCurves)
	if err != nil {
		return errors.Wrap(err, "setup gRPC server")
	}

	options := []grpcserver.Option{
		grpcserver.WithServer(thanosrules.RegisterRulesServer(ruleMgr)),
		grpcserver.WithListen(conf.grpc.bindAddress),
		grpcserver.WithGracePeriod(conf.grpc.gracePeriod),
		grpcserver.WithGracePeriod(conf.grpc.maxConnectionAge),
		grpcserver.WithTLSConfig(tlsCfg),
	}
	infoOptions := []info.ServerOptionFunc{info.WithRulesInfoFunc()}
	if tsdbDB != nil {
		infoOptions = append(
			infoOptions,
			info.WithLabelSetFunc(func() []labelpb.ZLabelSet {
				return tsdbStore.LabelSet()
			}),
			info.WithStoreInfoFunc(func() (*infopb.StoreInfo, error) {
				if httpProbe.IsReady() {
					mint, maxt := tsdbStore.TimeRange()
					return &infopb.StoreInfo{
						MinTime:                      mint,
						MaxTime:                      maxt,
						SupportsSharding:             true,
						SupportsWithoutReplicaLabels: true,
						TsdbInfos:                    tsdbStore.TSDBInfos(),
					}, nil
				}
				return nil, errors.New("Not ready")
			}),
			info.WithStatusInfoFunc(),
		)
		storeServer := store.NewLimitedStoreServer(store.NewInstrumentedStoreServer(reg, tsdbStore), reg, conf.storeRateLimits)
		options = append(options, grpcserver.WithServer(store.RegisterStoreServer(storeServer, logger)))

		// Add Status server for TSDB statistics
		statusSrv := status.NewServer(
			component.Rule.String(),
			status.WithTSDBStatisticsGetter(
				status.TSDBStatisticsGetterFunc(func(limit int, matchers []storepb.LabelMatcher) (map[string]tsdb.Stats, error) {
					if !httpProbe.IsReady() {
						return nil, errors.New("not ready")
					}

					// Check if external labels match the provided matchers.
					extLabels := *currentExtLabels.Load()
					promMatchers, err := storepb.MatchersToPromMatchers(matchers...)
					if err != nil {
						return nil, errors.Wrap(err, "failed to convert matchers")
					}
					for _, matcher := range promMatchers {
						if !matcher.Matches(extLabels.Get(matcher.Name)) {
							// External labels don't match, return empty result.
							return nil, nil
						}
					}

					stats := tsdbDB.Head().Stats(labels.MetricName, limit)
					return map[string]tsdb.Stats{
						"": *stats,
					}, nil
				}),
			),
		)
		options = append(options, grpcserver.WithServer(status.RegisterStatusServer(statusSrv)))
	}

	options = append(options, grpcserver.WithServer(
		info.RegisterInfoServer(info.NewInfoServer(component.Rule.String(), infoOptions...)),
	))
	s := grpcserver.New(logger, reg, tracer, grpcLogOpts, logFilterMethods, comp, grpcProbe, options...)

	g.Add(func() error {
		statusProber.Ready()
		return s.ListenAndServe()
	}, func(err error) {
		statusProber.NotReady(err)
		s.Shutdown(err)
	})

	// Start UI & metrics HTTP server.
	{
		router := route.New()

		// RoutePrefix must always start with '/'.
		conf.web.routePrefix = "/" + strings.Trim(conf.web.routePrefix, "/")

		// Redirect from / to /webRoutePrefix.
		if conf.web.routePrefix != "/" {
			router.Get("/", func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, conf.web.routePrefix, http.StatusFound)
			})
			router = router.WithPrefix(conf.web.routePrefix)
		}

		router.Post("/-/reload", func(w http.ResponseWriter, r *http.Request) {
			reloadMsg := make(chan error)
			reloadWebhandler <- reloadMsg
			if err := <-reloadMsg; err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		})

		ins := extpromhttp.NewInstrumentationMiddleware(reg, nil)

		// Configure Request Logging for HTTP calls.
		logMiddleware := logging.NewHTTPServerMiddleware(logger, httpLogOpts...)

		// TODO(bplotka in PR #513 review): pass all flags, not only the flags needed by prefix rewriting.
		ui.NewRuleUI(logger, reg, ruleMgr, initialAlertQueryURL.String(), conf.web.externalPrefix, conf.web.prefixHeaderName).Register(router, ins)

		api := v1.NewRuleAPI(logger, reg, thanosrules.NewGRPCClient(ruleMgr), ruleMgr, conf.web.disableCORS, flagsMap)
		api.Register(router.WithPrefix("/api/v1"), tracer, logger, ins, logMiddleware)

		srv := httpserver.New(logger, reg, comp, httpProbe,
			httpserver.WithListen(conf.http.bindAddress),
			httpserver.WithGracePeriod(time.Duration(conf.http.gracePeriod)),
			httpserver.WithTLSConfig(conf.http.tlsConfig),
		)
		srv.Handle("/", router)

		g.Add(func() error {
			statusProber.Healthy()

			return srv.ListenAndServe()
		}, func(err error) {
			statusProber.NotReady(err)
			defer statusProber.NotHealthy(err)

			srv.Shutdown(err)
		})
	}

	var confContentYaml []byte
	if conf.objStoreConfig != nil {
		confContentYaml, err = conf.objStoreConfig.Content()
		if err != nil {
			return err
		}
	}

	if len(confContentYaml) > 0 {
		// The background shipper continuously scans the data directory and uploads
		// new blocks to Google Cloud Storage or an S3-compatible storage service.
		bkt, err := client.NewBucket(logger, confContentYaml, component.Rule.String(), nil)
		if err != nil {
			return err
		}
		bkt = objstoretracing.WrapWithTraces(objstore.WrapWithMetrics(bkt, extprom.WrapRegistererWithPrefix("thanos_", reg), bkt.Name()))

		dataDir, err := os.OpenRoot(conf.dataDir)
		if err != nil {
			return errors.Wrap(err, "open data dir")
		}

		s := shipper.New(
			bkt,
			dataDir,
			shipper.WithLogger(logger),
			shipper.WithRegisterer(reg),
			shipper.WithSource(metadata.RulerSource),
			shipper.WithHashFunc(metadata.HashFunc(conf.shipper.hashFunc)),
			shipper.WithMetaFileName(conf.shipper.metaFileName),
			shipper.WithLabels(func() labels.Labels { return *currentExtLabels.Load() }),
			shipper.WithAllowOutOfOrderUploads(conf.shipper.allowOutOfOrderUpload),
			shipper.WithSkipCorruptedBlocks(conf.shipper.skipCorruptedBlocks),
			shipper.WithUploadConcurrency(conf.shipper.uploadConcurrency),
		)

		ctx, cancel := context.WithCancel(context.Background())

		g.Add(func() error {
			defer runutil.CloseWithLogOnErr(logger, bkt, "bucket client")
			return runutil.Repeat(30*time.Second, ctx.Done(), func() error {
				if _, err := s.Sync(ctx); err != nil {
					level.Warn(logger).Log("err", err)
				}
				return nil
			})
		}, func(error) {
			cancel()

			runutil.CloseWithLogOnErr(logger, bkt, "bucket client")
			runutil.CloseWithLogOnErr(logger, dataDir, "data dir")
		})
	} else {
		level.Info(logger).Log("msg", "no supported bucket was configured, uploads will be disabled")
	}

	level.Info(logger).Log("msg", "starting rule node")
	return nil
}

func removeLockfileIfAny(logger log.Logger, dataDir string) error {
	absdir, err := filepath.Abs(dataDir)
	if err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(absdir, "lock")); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	level.Info(logger).Log("msg", "a leftover lockfile found and removed")
	return nil
}

func labelsTSDBToProm(lset labels.Labels) (res labels.Labels) {
	return lset.Copy()
}

func queryFuncCreator(
	logger log.Logger,
	getClients func() ([]*clientconfig.HTTPClient, []*promclient.Client),
	grpcEndpointSet *query.EndpointSet,
	duplicatedQuery prometheus.Counter,
	ruleEvalWarnings *prometheus.CounterVec,
	httpMethod string,
	doNotAddThanosParams bool,
	promQLParser parser.Parser,
) func(partialResponseStrategy storepb.PartialResponseStrategy) rules.QueryFunc {

	// queryFunc returns query function that hits the HTTP query API of query peers in randomized order until we get a result
	// back or the context get canceled.
	return func(partialResponseStrategy storepb.PartialResponseStrategy) rules.QueryFunc {
		var spanID string

		switch partialResponseStrategy {
		case storepb.PartialResponseStrategy_WARN:
			spanID = "/rule_instant_query HTTP[client]"
		case storepb.PartialResponseStrategy_ABORT:
			spanID = "/rule_instant_query_part_resp_abort HTTP[client]"
		default:
			// Programming error will be caught by tests.
			panic(errors.Errorf("unknown partial response strategy %v", partialResponseStrategy).Error())
		}

		return func(ctx context.Context, qs string, t time.Time) (promql.Vector, error) {
			queriers, promClients := getClients()
			for _, i := range rand.Perm(len(queriers)) {
				promClient := promClients[i]
				endpoints := thanosrules.RemoveDuplicateQueryEndpoints(logger, duplicatedQuery, queriers[i].Endpoints())
				for _, i := range rand.Perm(len(endpoints)) {
					span, ctx := tracing.StartSpan(ctx, spanID)
					v, warns, err := promClient.PromqlQueryInstant(ctx, endpoints[i], qs, t, promclient.QueryOptions{
						Deduplicate:             true,
						PartialResponseStrategy: partialResponseStrategy,
						Method:                  httpMethod,
						DoNotAddThanosParams:    doNotAddThanosParams,
					})
					span.Finish()

					if err != nil {
						level.Error(logger).Log("err", err, "query", qs)
						continue
					}

					warns = filterOutPromQLWarnings(warns, logger, qs)
					if len(warns) > 0 {
						ruleEvalWarnings.WithLabelValues(strings.ToLower(partialResponseStrategy.String())).Inc()
						// TODO(bwplotka): Propagate those to UI, probably requires changing rule manager code ):
						level.Warn(logger).Log("warnings", strings.Join(warns, ", "), "query", qs)
					}
					return v, nil
				}
			}

			if grpcEndpointSet != nil {
				queryAPIClients := grpcEndpointSet.GetQueryAPIClients()
				for _, i := range rand.Perm(len(queryAPIClients)) {
					e := query.NewRemoteEngine(logger, queryAPIClients[i], query.Opts{
						PartialResponse: partialResponseStrategy == storepb.PartialResponseStrategy_WARN,
					})
					expr, err := extpromql.ParseExprWithParser(promQLParser, qs)
					if err != nil {
						level.Error(logger).Log("err", err, "query", qs)
						continue
					}
					q, err := e.NewInstantQuery(ctx, nil, expr, t)
					if err != nil {
						level.Error(logger).Log("err", err, "query", qs)
						continue
					}

					result := q.Exec(ctx)
					v, err := result.Vector()
					if err != nil {
						level.Error(logger).Log("err", err, "query", qs)
						continue
					}

					warnings := make([]string, 0, len(result.Warnings))
					for _, warn := range result.Warnings {
						warnings = append(warnings, warn.Error())
					}
					warnings = filterOutPromQLWarnings(warnings, logger, qs)
					if len(warnings) > 0 {
						ruleEvalWarnings.WithLabelValues(strings.ToLower(partialResponseStrategy.String())).Inc()
						level.Warn(logger).Log("warnings", strings.Join(warnings, ", "), "query", qs)
					}

					return v, nil
				}
			}
			return nil, errors.Errorf("no query API server reachable")
		}
	}
}

func addDiscoveryGroups(g *run.Group, c *clientconfig.HTTPClient, interval time.Duration, logger log.Logger) {
	ctx, cancel := context.WithCancel(context.Background())
	g.Add(func() error {
		c.Discover(ctx)
		return nil
	}, func(error) {
		cancel()
	})

	g.Add(func() error {
		runutil.RepeatInfinitely(logger, interval, ctx.Done(), func() error {
			return c.Resolve(ctx)
		})
		return nil
	}, func(error) {
		cancel()
	})
}

func reloadRules(logger log.Logger,
	ruleFiles []string,
	ruleMgr *thanosrules.Manager,
	evalInterval time.Duration,
	metrics *RuleMetrics) error {
	level.Debug(logger).Log("msg", "configured rule files", "files", strings.Join(ruleFiles, ","))
	var (
		errs      errutil.MultiError
		files     []string
		seenFiles = make(map[string]struct{})
	)
	for _, pat := range ruleFiles {
		fs, err := filepath.Glob(pat)
		if err != nil {
			// The only error can be a bad pattern.
			errs.Add(errors.Wrapf(err, "retrieving rule files failed. Ignoring file. pattern %s", pat))
			continue
		}

		for _, fp := range fs {
			if _, ok := seenFiles[fp]; ok {
				continue
			}
			files = append(files, fp)
			seenFiles[fp] = struct{}{}
		}
	}

	level.Info(logger).Log("msg", "reload rule files", "numFiles", len(files))

	if err := ruleMgr.Update(evalInterval, files); err != nil {
		metrics.configSuccess.Set(0)
		errs.Add(errors.Wrap(err, "reloading rules failed"))
		return errs.Err()
	}

	metrics.configSuccess.Set(1)
	metrics.configSuccessTime.Set(float64(time.Now().UnixNano()) / 1e9)

	metrics.rulesLoaded.Reset()
	for _, group := range ruleMgr.RuleGroups() {
		metrics.rulesLoaded.WithLabelValues(group.PartialResponseStrategy.String(), group.OriginalFile, group.Name()).Set(float64(len(group.Rules())))
	}
	return errs.Err()
}

var alertQueryTemplateFuncs = texttemplate.FuncMap{
	"toJson": func(v any) (string, error) {
		// Avoid json.Marshal HTML-escaping <, >, and & as \u003c/\u003e/\u0026 in PromQL URL templates.
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(v); err != nil {
			return "", err
		}
		return strings.TrimSuffix(buf.String(), "\n"), nil
	},
	"addDuration": func(t time.Time, d string) (time.Time, error) {
		dur, err := time.ParseDuration(d)
		if err != nil {
			return time.Time{}, err
		}
		return t.Add(dur), nil
	},
}

func parseAlertQueryTemplate(tmplStr string) (*texttemplate.Template, error) {
	tmpl, err := texttemplate.New("url").Funcs(alertQueryTemplateFuncs).Parse(tmplStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse the template: %w", err)
	}
	if _, err := executeAlertQueryTemplate(tmpl, "test_expr", time.Unix(0, 0).UTC()); err != nil {
		return nil, fmt.Errorf("failed to execute the template: %w", err)
	}
	return tmpl, nil
}

func executeAlertQueryTemplate(tmpl *texttemplate.Template, expr string, firedAt time.Time) (string, error) {
	data := Expression{
		Expr:    url.QueryEscape(expr),
		RawExpr: expr,
		FiredAt: firedAt,
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, data); err != nil {
		return "", errors.Wrap(err, "failed to execute template")
	}
	return buf.String(), nil
}

// Filter out PromQL related warnings from warning response and keep store related warnings only.
func filterOutPromQLWarnings(warns []string, logger log.Logger, query string) []string {
	storeWarnings := make([]string, 0, len(warns))
	for _, warn := range warns {
		if extannotations.IsPromQLAnnotation(warn) {
			level.Warn(logger).Log("warning", warn, "query", query)
			continue
		}
		storeWarnings = append(storeWarnings, warn)
	}
	return storeWarnings
}

// ReadyScrapeManager allows a scrape manager to be retrieved. Even if it's set at a later point in time.
type readyScrapeManager struct {
	mtx sync.RWMutex
	m   *scrape.Manager
}

// Set the scrape manager.
func (rm *readyScrapeManager) Set(m *scrape.Manager) {
	rm.mtx.Lock()
	defer rm.mtx.Unlock()

	rm.m = m
}

// Get the scrape manager. If is not ready, return an error.
func (rm *readyScrapeManager) Get() (*scrape.Manager, error) {
	rm.mtx.RLock()
	defer rm.mtx.RUnlock()

	if rm.m != nil {
		return rm.m, nil
	}

	return nil, ErrNotReady
}

// ErrNotReady is returned if the underlying scrape manager is not ready yet.
var ErrNotReady = errors.New("scrape manager not ready")

func parseRemoteWriteConfig(rwCfgYAML []byte, externalLabels labels.Labels) (*config.Config, error) {
	var rwCfg struct {
		RemoteWriteConfigs []*config.RemoteWriteConfig `yaml:"remote_write,omitempty"`
	}
	if err := yaml.UnmarshalStrict(rwCfgYAML, &rwCfg); err != nil {
		return nil, errors.Wrapf(err, "failed to parse remote write config %v", string(rwCfgYAML))
	}
	if len(rwCfg.RemoteWriteConfigs) == 0 {
		return nil, errors.New("no remote_write configs specified")
	}

	globalCfg := config.DefaultGlobalConfig
	globalCfg.ExternalLabels = externalLabels

	rwNames := make(map[string]struct{}, len(rwCfg.RemoteWriteConfigs))
	for _, rwcfg := range rwCfg.RemoteWriteConfigs {
		if rwcfg == nil {
			return nil, errors.New("empty or null remote write config section")
		}
		if _, ok := rwNames[rwcfg.Name]; ok && rwcfg.Name != "" {
			return nil, errors.Errorf("found multiple remote write configs with job name %q", rwcfg.Name)
		}
		if err := rwcfg.Validate(globalCfg.MetricNameValidationScheme); err != nil {
			return nil, errors.Wrap(err, "validate remote write config")
		}
		rwNames[rwcfg.Name] = struct{}{}
	}

	return &config.Config{
		GlobalConfig:       globalCfg,
		RemoteWriteConfigs: rwCfg.RemoteWriteConfigs,
	}, nil
}

type statelessRuleStorage struct {
	storage.Storage
	remoteStore *remote.Storage
}

func (s *statelessRuleStorage) ApplyConfig(cfg *config.Config) error {
	return s.remoteStore.ApplyConfig(cfg)
}

func openStatelessRuleStorage(
	logger log.Logger,
	reg prometheus.Registerer,
	dataDir string,
	rwCfgYAML []byte,
	externalLabels labels.Labels,
	agentOpts *agent.Options,
	enableTypeAndUnitLabels bool,
) (storage.Storage, error) {
	promCfg, err := parseRemoteWriteConfig(rwCfgYAML, externalLabels)
	if err != nil {
		return nil, err
	}
	return openStatelessRuleStorageWithConfig(logger, reg, dataDir, promCfg, agentOpts, enableTypeAndUnitLabels)
}

func openStatelessRuleStorageWithConfig(
	logger log.Logger,
	reg prometheus.Registerer,
	dataDir string,
	promCfg *config.Config,
	agentOpts *agent.Options,
	enableTypeAndUnitLabels bool,
) (*statelessRuleStorage, error) {
	slogger := logutil.GoKitLogToSlog(logger)
	if agentOpts == nil {
		agentOpts = agent.DefaultOptions()
	}
	// flushDeadline is set to 1m, but it is for metadata watcher only so not used here.
	remoteStore := remote.NewStorage(slogger, reg, func() (int64, error) {
		return 0, nil
	}, dataDir, 1*time.Minute, &readyScrapeManager{}, enableTypeAndUnitLabels, agentOpts.EnableMetadataWALRecords, agentOpts.EnableSTStorage, false)

	// Open the agent WAL before applying remote storage config so that the initial
	// WAL segment exists when QueueManager starts its WAL watcher.
	agentDB, err := agent.Open(slogger, reg, remoteStore, dataDir, agentOpts)
	if err != nil {
		_ = remoteStore.Close()
		return nil, errors.Wrap(err, "start remote write agent db")
	}
	// We need to call SetWriteNotified() so that agentDB gets notified about every write.
	// Without it we fallback to polling, which pulls new samples to write every 15s.
	// If we don't call SetWriteNotified() we'll have up to 15s lag between rule evaluation
	// and samples being sent over via remote_write.
	agentDB.SetWriteNotified(remoteStore)

	if err := remoteStore.ApplyConfig(promCfg); err != nil {
		_ = agentDB.Close()
		_ = remoteStore.Close()
		return nil, errors.Wrap(err, "applying config to remote storage")
	}

	return &statelessRuleStorage{
		Storage:     storage.NewFanout(slogger, agentDB, remoteStore),
		remoteStore: remoteStore,
	}, nil
}
