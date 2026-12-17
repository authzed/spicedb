package cmd

import (
	"context"
	"fmt"
	"os/signal"
	"syscall"
	"time"

	"github.com/fatih/color"
	"github.com/jzelinskie/cobrautil/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/authzed/spicedb/internal/telemetry"
	"github.com/authzed/spicedb/pkg/cmd/datastore"
	"github.com/authzed/spicedb/pkg/cmd/server"
	"github.com/authzed/spicedb/pkg/cmd/termination"
	"github.com/authzed/spicedb/pkg/cmd/util"
	"github.com/authzed/spicedb/pkg/runtime"
)

const PresharedKeyFlag = "grpc-preshared-key"

var (
	namespaceCacheDefaults = &server.CacheConfig{
		Name:    "namespace",
		Enabled: true,
		Metrics: true,
		MaxCost: "32MiB",
	}

	dispatchCacheDefaults = &server.CacheConfig{
		Name:    "dispatch",
		Enabled: true,
		Metrics: true,
		MaxCost: "30%",
	}

	dispatchClusterCacheDefaults = &server.CacheConfig{
		Name:    "cluster_dispatch",
		Enabled: true,
		Metrics: true,
		MaxCost: "70%",
	}

	lr3ChunkCacheDefaults = &server.CacheConfig{
		Name:    "lr3_chunk",
		Enabled: true,
		Metrics: false,
		MaxCost: "50MiB",
	}

	storedSchemaCacheDefaults = &server.CacheConfig{
		Name:    "stored_schema",
		Enabled: true,
		Metrics: true,
		MaxCost: "32MiB",
	}

	fullRelationCacheDefaults = &server.CacheConfig{
		Name:    "full_relation",
		Enabled: true,
		Metrics: true,
		MaxCost: "30%",
	}
)

func BoldBlue(name string) string {
	return color.New(color.FgCyan, color.Bold).Sprint(name)
}

func RegisterServeFlags(cmd *cobra.Command, config *server.Config) error {
	// sets default values, but does not expose it as CLI arguments
	config.DispatchClusterMetricsEnabled = true
	config.DispatchClientMetricsEnabled = true

	nfs := cobrautil.NewNamedFlagSets(cmd)

	grpcFlagSet := nfs.FlagSet(BoldBlue("gRPC"))

	// Flags for the gRPC API server
	util.RegisterGRPCServerFlags(grpcFlagSet, &config.GRPCServer, "grpc", "gRPC", ":50051", true)
	grpcFlagSet.StringSliceVar(&config.PresharedSecureKey, PresharedKeyFlag, []string{}, "(required) preshared key(s) that must be provided by clients to authenticate requests. Any configured key is accepted; the first key is also used to authenticate dispatch requests sent to other SpiceDB nodes, so list order matters when rotating keys")
	if err := cobra.MarkFlagRequired(grpcFlagSet, PresharedKeyFlag); err != nil {
		return fmt.Errorf("failed to mark flag as required: %w", err)
	}
	grpcFlagSet.DurationVar(&config.ShutdownGracePeriod, "grpc-shutdown-grace-period", 5*time.Second, "time limit given to the server to shutdown gracefully after it receives SIGINT or SIGTERM. A value of zero means no limit")
	grpcFlagSet.DurationVar(&config.ShutdownDrainDelay, "grpc-shutdown-drain-delay", 0, "the lame duck period between SpiceDB's health service reporting NOT_SERVING and server shutdown; used to signal to load balancers that SpiceDB is going out of service. configure according to your load balancer's health check behavior.")

	// Flags for HTTP gateway
	httpFlags := nfs.FlagSet(BoldBlue("HTTP"))
	util.RegisterHTTPServerFlags(httpFlags, &config.HTTPGateway, "http", "proxy", ":8443", false)
	httpFlags.StringVar(&config.HTTPGatewayUpstreamAddr, "http-upstream-override-addr", "", "Override the upstream to point to a different gRPC server")
	if err := httpFlags.MarkHidden("http-upstream-override-addr"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}
	httpFlags.StringVar(&config.HTTPGatewayUpstreamTLSCertPath, "http-upstream-override-tls-cert-path", "", "Override the upstream TLS certificate")
	if err := httpFlags.MarkHidden("http-upstream-override-tls-cert-path"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}
	httpFlags.BoolVar(&config.HTTPGatewayCorsEnabled, "http-cors-enabled", false, "DANGEROUS: Enable CORS on the http gateway")
	if err := httpFlags.MarkHidden("http-cors-enabled"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}
	httpFlags.StringSliceVar(&config.HTTPGatewayCorsAllowedOrigins, "http-cors-allowed-origins", []string{"*"}, "Set CORS allowed origins for http gateway, defaults to all origins")
	if err := httpFlags.MarkHidden("http-cors-allowed-origins"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}

	apiFlags := nfs.FlagSet(BoldBlue("SpiceDB API"))
	// Flags for configuring API behavior
	// In a future version these will probably be prefixed.
	apiFlags.Uint16Var(&config.MaximumPreconditionCount, "update-relationships-max-preconditions-per-call", 1000, "maximum number of preconditions allowed for WriteRelationships and DeleteRelationships calls")
	apiFlags.BoolVar(&config.DisableV1SchemaAPI, "disable-v1-schema-api", false, "disables the V1 schema API")
	if err := apiFlags.MarkHidden("disable-v1-schema-api"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}
	apiFlags.BoolVar(&config.DisableVersionResponse, "disable-version-response", false, "disables version response support in the API")
	apiFlags.Uint16Var(&config.MaximumUpdatesPerWrite, "write-relationships-max-updates-per-call", 1000, "maximum number of updates allowed for WriteRelationships calls")
	apiFlags.IntVar(&config.MaxCaveatContextSize, "max-caveat-context-size", 4096, "maximum allowed size of request caveat context in bytes. A value of zero or less means no limit")
	apiFlags.IntVar(&config.MaxRelationshipContextSize, "max-relationship-context-size", 25000, "maximum allowed size of the context to be stored in a relationship")
	apiFlags.DurationVar(&config.StreamingAPITimeout, "streaming-api-response-delay-timeout", 30*time.Second, "maximum time that streaming APIs (LookupSubjects, LookupResources, ReadRelationships and ExportBulkRelationships) can be allowed to run but no response be sent to the client before the stream times out")
	apiFlags.DurationVar(&config.WatchHeartbeat, "watch-api-heartbeat", 1*time.Second, "heartbeat time on the watch in the API. 0 means to default to the datastore's minimum.")
	apiFlags.Uint32Var(&config.MaxReadRelationshipsLimit, "max-read-relationships-limit", 1000, "maximum number of relationships that can be read in a single request")
	apiFlags.Uint32Var(&config.MaxDeleteRelationshipsLimit, "max-delete-relationships-limit", 1000, "maximum number of relationships that can be deleted in a single request")
	apiFlags.Uint32Var(&config.MaxLookupResourcesLimit, "max-lookup-resources-limit", 1000, "maximum number of resources that can be looked up in a single request")
	apiFlags.Uint32Var(&config.MaxLookupResourcesResponseBatchSize, "max-lookup-resources-response-batch-size", 1000, "maximum number of resources packed into a single LookupResources response batch; a request asking for a larger optional_response_batch_size is rejected")
	apiFlags.Uint32Var(&config.MaxBulkExportRelationshipsLimit, "max-bulk-export-relationships-limit", 10_000, "maximum number of relationships that can be exported in a single request")
	apiFlags.BoolVar(&config.EnableRevisionHeartbeat, "enable-revision-heartbeat", true, "enables support for revision heartbeat, used to create a synthetic revision on an interval defined by the quantization window (Postgres driver only; always off when --datastore-readonly is set)")
	apiFlags.BoolVar(&config.EnablePerformanceInsightMetrics, "enable-performance-insight-metrics", false, "enables performance insight metrics, which are used to track the latency of API calls by shape")
	apiFlags.StringVar(&config.MismatchZedTokenBehavior, "mismatch-zed-token-behavior", "full-consistency", "behavior to enforce when an API call receives a zedtoken that was originally intended for a different kind of datastore. One of: full-consistency (treat as a full-consistency call, ignoring the zedtoken), min-latency (treat as a min-latency call, ignoring the zedtoken), error (return an error). defaults to full-consistency for safety.")
	apiFlags.BoolVar(&config.EnableMemoryProtectionMiddleware, "enable-memory-protection-middleware", true, "enables middleware that does a best effort at preventing OOM (Out of Memory) if the server's memory usage is too high by returning ResourceExhausted on incoming requests")
	datastoreFlags := nfs.FlagSet(BoldBlue("Datastore"))
	// Flags for the datastore
	if err := datastore.RegisterDatastoreFlags(datastoreFlags, &config.DatastoreConfig); err != nil {
		return err
	}
	datastoreFlags.Uint64Var(&config.MaxDatastoreReadPageSize, "max-datastore-read-page-size", 1_000, "limit on the maximum page size that we will load into memory from the datastore at one time")

	namespaceCacheFlags := nfs.FlagSet(BoldBlue("Namespace Cache"))
	// Flags for the namespace cache
	namespaceCacheFlags.Duration("ns-cache-expiration", 1*time.Minute, "amount of time a namespace entry should remain cached")
	if err := namespaceCacheFlags.MarkHidden("ns-cache-expiration"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}
	namespaceCacheFlags.DurationVar(&config.SchemaWatchHeartbeat, "datastore-schema-watch-heartbeat", 1*time.Second, "heartbeat time on the schema watch in the datastore (if supported). 0 means to default to the datastore's minimum.")
	err := server.RegisterCacheFlags(namespaceCacheFlags, "ns-cache", "schema", &config.NamespaceCacheConfig, namespaceCacheDefaults)
	if err != nil {
		return fmt.Errorf("could not register namespace cache flags: %w", err)
	}

	dispatchFlags := nfs.FlagSet(BoldBlue("Dispatch"))
	// Flags for configuring the dispatch server
	util.RegisterGRPCServerFlags(dispatchFlags, &config.DispatchServer, "dispatch-cluster", "dispatch", ":50053", false)
	err = server.RegisterCacheFlags(dispatchFlags, "dispatch-cache", "dispatch calls this server makes to other servers", &config.DispatchCacheConfig, dispatchCacheDefaults)
	if err != nil {
		return fmt.Errorf("could not register dispatch cache flags: %w", err)
	}
	err = server.RegisterCacheFlags(dispatchFlags, "dispatch-cluster-cache", "dispatch calls this server receives from other servers", &config.ClusterDispatchCacheConfig, dispatchClusterCacheDefaults)
	if err != nil {
		return fmt.Errorf("could not register dispatch cluster cache flags: %w", err)
	}

	// Flags for configuring dispatch requests
	dispatchFlags.Uint16Var(&config.DispatchChunkSize, "dispatch-chunk-size", 100, "maximum number of object IDs in a dispatched request")
	dispatchFlags.Uint32Var(&config.DispatchMaxDepth, "dispatch-max-depth", 50, "maximum recursion depth for nested calls")
	dispatchFlags.StringVar(&config.DispatchUpstreamAddr, "dispatch-upstream-addr", "", "upstream grpc address to dispatch to")
	dispatchFlags.StringVar(&config.DispatchUpstreamCAPath, "dispatch-upstream-ca-path", "", "local path to the TLS CA used when connecting to the dispatch cluster")
	dispatchFlags.DurationVar(&config.DispatchUpstreamTimeout, "dispatch-upstream-timeout", 60*time.Second, "maximum duration of a dispatch call an upstream cluster before it times out")

	dispatchFlags.Uint16Var(&config.GlobalDispatchConcurrencyLimit, "dispatch-concurrency-limit", 50, "maximum number of parallel goroutines to create for each request or subrequest")

	dispatchFlags.Uint16Var(&config.DispatchConcurrencyLimits.Check, "dispatch-check-permission-concurrency-limit", 0, "maximum number of parallel goroutines to create for each check request or subrequest. defaults to --dispatch-concurrency-limit")
	dispatchFlags.Uint16Var(&config.DispatchConcurrencyLimits.LookupResources, "dispatch-lookup-resources-concurrency-limit", 0, "maximum number of parallel goroutines to create for each lookup resources request or subrequest. defaults to --dispatch-concurrency-limit")
	dispatchFlags.Uint16Var(&config.DispatchConcurrencyLimits.LookupSubjects, "dispatch-lookup-subjects-concurrency-limit", 0, "maximum number of parallel goroutines to create for each lookup subjects request or subrequest. defaults to --dispatch-concurrency-limit")
	dispatchFlags.Uint16Var(&config.DispatchConcurrencyLimits.ReachableResources, "dispatch-reachable-resources-concurrency-limit", 0, "maximum number of parallel goroutines to create for each reachable resources request or subrequest. defaults to --dispatch-concurrency-limit")

	dispatchFlags.Uint16Var(&config.DispatchHashringReplicationFactor, "dispatch-hashring-replication-factor", 100, "set the replication factor of the consistent hasher used for the dispatcher")
	dispatchFlags.Uint8Var(&config.DispatchHashringSpread, "dispatch-hashring-spread", 1, "set the spread of the consistent hasher used for the dispatcher")

	cmd.Flags().BoolVar(&config.V1SchemaAdditiveOnly, "testing-only-schema-additive-writes", false, "append new definitions to the existing schema, rather than overwriting it")
	if err := cmd.Flags().MarkHidden("testing-only-schema-additive-writes"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}

	experimentalFlags := nfs.FlagSet(BoldBlue("Experimental"))
	// Flags for experimental features
	experimentalFlags.StringSliceVar(&config.ExperimentalQueryPlan, "experimental-query-plan", nil, "comma-separated list of operations to route through the experimental query plan engine; valid values are `check`, `lr` (LookupResources), and `ls` (LookupSubjects)")
	experimentalFlags.StringVar(&config.ExperimentalLookupResourcesVersion, "experimental-lookup-resources-version", "lr3", "the version of the lookup resources API to use: `lr3` (default) or empty to use LR2. LR2 and LR3 are not supported at the same time: every node of a cluster must use the same value, except for the brief window of a rollout that changes it")
	experimentalFlags.BoolVar(&config.EnableRelationshipExpiration, "enable-experimental-relationship-expiration", true, "enables experimental support for relationship expiration")
	if err := experimentalFlags.MarkHidden("enable-experimental-relationship-expiration"); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}
	if err := experimentalFlags.MarkDeprecated("enable-experimental-relationship-expiration", "it is enabled by default and no longer needs to be set."); err != nil {
		return fmt.Errorf("failed to mark flag as deprecated: %w", err)
	}
	experimentalFlags.BoolVar(&config.EnableExperimentalWatchableSchemaCache, "enable-experimental-watchable-schema-cache", false, "enables the experimental schema cache, which uses the Watch API to keep the schema up to date")
	experimentalFlags.StringVar(&config.ExperimentalSchemaMode, "experimental-schema-mode", "read-legacy-write-legacy", "schema storage mode for migration to unified schema: read-legacy-write-legacy, read-legacy-write-both, read-new-write-both, read-new-write-new")
	// TODO: these two could reasonably be put in either the Dispatch group or the Experimental group. Is there a preference?
	experimentalFlags.StringToStringVar(&config.DispatchSecondaryUpstreamAddrs, "experimental-dispatch-secondary-upstream-addrs", nil, "secondary upstream addresses for dispatches, each with a name")
	experimentalFlags.StringToStringVar(&config.DispatchSecondaryUpstreamExprs, "experimental-dispatch-secondary-upstream-exprs", nil, "map from request type (check, lookupresources, lookupsubjects) to a CEL expression selecting secondary upstreams: a list of names (hedged), hedged([...]), hedged([...], duration('5ms')) to cap the adaptive primary delay, prefer_secondary([...], duration('50ms')) to start the primary only after that deadline or once all secondaries fail, or prefer_primary() to dispatch to the primary only. Both branches of a conditional must return the same kind of value")
	experimentalFlags.StringToStringVar(&config.DispatchSecondaryMaximumPrimaryHedgingDelays, "experimental-dispatch-secondary-maximum-primary-hedging-delays", nil, "map from secondary upstream name to the maximum delay of the primary dispatch when hedging with that secondary (default 5ms); a duration passed to hedged([...], duration) in an expression takes precedence")

	// Deprecated flags for experimental features
	experimentalFlags.BoolVar(&config.EnableExperimentalLookupResources, "enable-experimental-lookup-resources", false, "do not use; this flag is unused and will be removed in a future version")
	if err := experimentalFlags.MarkDeprecated("enable-experimental-lookup-resources", "do not use; this flag is unused and will be removed in a future version"); err != nil {
		return fmt.Errorf("failed to mark flag as deprecated: %w", err)
	}

	err = server.RegisterCacheFlags(experimentalFlags, "lookup-resources-chunk-cache", "LookupResources3 chunks", &config.LR3ResourceChunkCacheConfig, lr3ChunkCacheDefaults)
	if err != nil {
		return fmt.Errorf("could not register lookup resources chunk cache flags: %w", err)
	}

	err = server.RegisterCacheFlags(experimentalFlags, "stored-schema-cache", "stored schema", &config.StoredSchemaCacheConfig, storedSchemaCacheDefaults)
	if err != nil {
		return fmt.Errorf("could not register stored schema cache flags: %w", err)
	}

	err = server.RegisterCacheFlags(experimentalFlags, "experimental-full-relation-cache", "full relations (has no effect unless --experimental-full-relation-cache=enabled)", &config.FullRelationCacheConfig, fullRelationCacheDefaults)
	if err != nil {
		return fmt.Errorf("could not register full relation cache flags: %w", err)
	}

	experimentalFlags.StringVar(&config.ExperimentalFullRelationCache,
		"experimental-full-relation-cache", string(server.FullRelationCacheDisabled),
		"full relation cache mode: disabled or enabled. When enabled, the server caches the complete set of relationships of a hot object#relation and serves reads — including negative answers — from memory. The --experimental-full-relation-cache-* flags only tune it; with --experimental-full-relation-cache-enabled=false or a zero max cost it stays inactive. When enabling, consider lowering --dispatch-cluster-cache-max-cost (e.g. 70% -> 40%) to fund --experimental-full-relation-cache-max-cost")
	experimentalFlags.Uint64Var(&config.FullRelationCacheMaterializeThreshold,
		"experimental-full-relation-cache-materialize-threshold", 3,
		"accesses to an object#relation at one revision, within the estimator window, before its complete set at that revision is materialized")
	experimentalFlags.Uint64Var(&config.FullRelationCacheMaximumSetSize,
		"experimental-full-relation-cache-maximum-set-size", 1024,
		"maximum number of relationships in a materialized set; larger sets are memoized as too-big and served from the datastore")

	// Flags for tracing
	server.RegisterOTelFlags(cmd, &config.OTel)

	loggingFlagSet := nfs.FlagSet(BoldBlue("Logging"))
	loggingFlagSet.BoolVar(&config.EnableRequestLogs, "grpc-log-requests-enabled", false, "enable logging of API request payloads")
	loggingFlagSet.BoolVar(&config.EnableResponseLogs, "grpc-log-responses-enabled", false, "enable logging of API response payloads")

	metricsFlags := nfs.FlagSet(BoldBlue("Metrics & Profiling"))
	// Flags for metrics
	util.RegisterHTTPServerFlags(metricsFlags, &config.MetricsAPI, "metrics", "metrics", ":9090", true)
	metricsFlags.StringVar(&config.MetricsMode, metricsModeFlag, string(server.MetricsModeAll),
		"which endpoints the metrics server exposes: all (metrics, pprof/fgprof profiling and /debug/config), metrics (metrics only), metrics-and-pprof (metrics and profiling, no /debug/config) or disabled (no metrics server). Cannot be combined with an explicitly set --"+metricsEnabledFlag)
	runtime.RegisterFlags(metricsFlags)

	telemetryFlags := nfs.FlagSet(BoldBlue("Telemetry"))
	// Flags for telemetry
	telemetryFlags.StringVar(&config.TelemetryEndpoint, "telemetry-endpoint", telemetry.DefaultEndpoint, "endpoint to which telemetry is reported, empty string to disable")
	telemetryFlags.StringVar(&config.TelemetryCAOverridePath, "telemetry-ca-override-path", "", "path to a custom CA to use with the telemetry endpoint")
	telemetryFlags.DurationVar(&config.TelemetryInterval, "telemetry-interval", telemetry.DefaultInterval, "approximate period between telemetry reports, minimum 1 minute")

	miscellaneousFlags := nfs.FlagSet(BoldBlue("Miscellaneous"))
	// Flags for things that don't neatly fit into another bucket
	termination.RegisterFlags(miscellaneousFlags)
	miscellaneousFlags.BoolVar(&config.SchemaPrefixesRequired, "schema-prefixes-required", false, "require prefixes on all object definitions in schemas")

	// Flags for misc services

	if err := util.RegisterDeprecatedHTTPServerFlags(cmd, "dashboard", "dashboard"); err != nil {
		return err
	}

	// Attach the created flagsets to the command - they're created but not registered
	// until this function is called.
	nfs.AddFlagSets(cmd)

	return nil
}

func NewServeCommand(programName string, config *server.Config) *cobra.Command {
	return &cobra.Command{
		Use:     "serve",
		Short:   "serve the permissions database",
		Long:    "start a SpiceDB server",
		PreRunE: server.DefaultPreRunE(programName),
		RunE: termination.PublishError(func(cmd *cobra.Command, args []string) error {
			if err := validateMetricsFlags(cmd.Flags()); err != nil {
				return err
			}

			srv, err := config.Complete(cmd.Context())
			if err != nil {
				return err
			}
			signalctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			return srv.Run(signalctx)
		}),
		Example: server.ServeExample(programName),
	}
}

const (
	metricsModeFlag    = "metrics-mode"
	metricsEnabledFlag = "metrics-enabled"
)

// validateMetricsFlags rejects --metrics-mode combined with an explicitly set
// --metrics-enabled, since both decide whether the metrics server runs and a
// combination such as --metrics-enabled=false --metrics-mode=metrics is
// ambiguous. Values from environment variables or a config file count as
// explicitly set, because they are synced onto the flags before RunE.
func validateMetricsFlags(flags *pflag.FlagSet) error {
	if flags.Changed(metricsModeFlag) && flags.Changed(metricsEnabledFlag) {
		return fmt.Errorf("--%s and --%s cannot both be set; use --%s=disabled to turn off the metrics server",
			metricsModeFlag, metricsEnabledFlag, metricsModeFlag)
	}
	return nil
}
