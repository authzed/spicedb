package datastore

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/pflag"

	dscommon "github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/internal/datastore/proxy"
	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/internal/sharederrors"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/validationfile"
)

func RegisterConnPoolFlagsWithPrefix(flagSet *pflag.FlagSet, prefix string, defaults, opts *ConnPoolConfig) {
	if prefix != "" {
		prefix += "-"
	}
	flagName := func(flag string) string {
		return prefix + flag
	}

	flagSet.IntVar(&opts.MaxOpenConns, flagName("max-open"), defaults.MaxOpenConns, "number of concurrent connections open in a remote datastore's connection pool")
	flagSet.IntVar(&opts.MinOpenConns, flagName("min-open"), defaults.MinOpenConns, "number of minimum concurrent connections open in a remote datastore's connection pool")
	flagSet.DurationVar(&opts.MaxLifetime, flagName("max-lifetime"), defaults.MaxLifetime, "maximum amount of time a connection can live in a remote datastore's connection pool")
	flagSet.DurationVar(&opts.MaxLifetimeJitter, flagName("max-lifetime-jitter"), defaults.MaxLifetimeJitter, "waits rand(0, jitter) after a connection is open for max lifetime to actually close the connection (default: 20% of max lifetime, 30m for CockroachDB)")
	flagSet.DurationVar(&opts.MaxIdleTime, flagName("max-idletime"), defaults.MaxIdleTime, "maximum amount of time a connection can idle in a remote datastore's connection pool")
	flagSet.DurationVar(&opts.HealthCheckInterval, flagName("healthcheck-interval"), defaults.HealthCheckInterval, "amount of time between connection health checks in a remote datastore's connection pool")
	flagSet.DurationVar(&opts.PingTimeout, flagName("ping-timeout"), defaults.PingTimeout, "amount of time to wait for a liveness ping against an acquired idle connection before discarding it in a remote datastore's connection pool")
}

func deprecateUnifiedConnFlags(flagSet *pflag.FlagSet) {
	const warning = "connection pooling has been split into read and write pools"
	_ = flagSet.MarkDeprecated("datastore-conn-max-open", warning)
	_ = flagSet.MarkDeprecated("datastore-conn-min-open", warning)
	_ = flagSet.MarkDeprecated("datastore-conn-max-lifetime", warning)
	_ = flagSet.MarkDeprecated("datastore-conn-max-idletime", warning)
	_ = flagSet.MarkDeprecated("datastore-conn-healthcheck-interval", warning)
	_ = flagSet.MarkDeprecated("datastore-conn-ping-timeout", warning)
}

// RegisterDatastoreFlags adds datastore flags to a cobra command.
func RegisterDatastoreFlags(flagset *pflag.FlagSet, opts *Config) error {
	return RegisterDatastoreFlagsWithPrefix(flagset, "", opts)
}

// RegisterDatastoreFlagsWithPrefix adds datastore flags to a cobra command, with each flag prefixed with the provided
// prefix argument. If left empty, the datastore flags are not prefixed.
func RegisterDatastoreFlagsWithPrefix(flagSet *pflag.FlagSet, prefix string, opts *Config) error {
	if prefix != "" {
		prefix += "-"
	}
	flagName := func(flag string) string {
		return prefix + flag
	}
	defaults := DefaultDatastoreConfig()

	// NOTE: we set this manually here because this is a value that was never intended to be
	// controlled by an external flag, but we still want the default value to be propagated through.
	opts.CaveatTypeSet = defaults.CaveatTypeSet

	flagSet.StringVar(&opts.Engine, flagName("datastore-engine"), defaults.Engine, fmt.Sprintf(`type of datastore to initialize (%s)`, datastore.EngineOptions()))
	flagSet.StringVar(&opts.URI, flagName("datastore-conn-uri"), defaults.URI, `connection string used by remote datastores (e.g. "postgres://postgres:password@localhost:5432/spicedb")`)

	registerConnectionFlags(flagSet, flagName, opts, defaults)

	flagSet.StringVar(&opts.CredentialsProviderName, flagName("datastore-credentials-provider-name"), defaults.CredentialsProviderName, fmt.Sprintf(`retrieve datastore credentials dynamically using (%s)`, datastore.CredentialsProviderOptions()))

	flagSet.StringArrayVar(&opts.ReadReplicaURIs, flagName("datastore-read-replica-conn-uri"), []string{}, "connection string used by remote datastores for read replicas (e.g. \"postgres://postgres:password@localhost:5432/spicedb\"). (Postgres and MySQL drivers only).")
	flagSet.StringVar(&opts.ReadReplicaCredentialsProviderName, flagName("datastore-read-replica-credentials-provider-name"), defaults.CredentialsProviderName, fmt.Sprintf(`retrieve datastore credentials dynamically using (%s)`, datastore.CredentialsProviderOptions()))

	var legacyConnPool ConnPoolConfig
	RegisterConnPoolFlagsWithPrefix(flagSet, "datastore-conn", DefaultReadConnPool(), &legacyConnPool)
	deprecateUnifiedConnFlags(flagSet)
	RegisterConnPoolFlagsWithPrefix(flagSet, "datastore-conn-pool-read", &legacyConnPool, &opts.ReadConnPool)
	RegisterConnPoolFlagsWithPrefix(flagSet, "datastore-conn-pool-write", DefaultWriteConnPool(), &opts.WriteConnPool)

	// read replica prefix changed but we retain backward-compatibility
	newReadReplicaPrefix := "datastore-read-replica-conn-pool-read"
	oldReadReplicaPrefix := "datastore-read-replica-conn-pool"
	RegisterConnPoolFlagsWithPrefix(flagSet, newReadReplicaPrefix, DefaultReadConnPool(), &opts.ReadReplicaConnPool)
	RegisterConnPoolFlagsWithPrefix(flagSet, oldReadReplicaPrefix, DefaultReadConnPool(), &opts.OldReadReplicaConnPool)

	// ping-timeout is an internal pool-tuning knob; keep it hidden from --help
	// until load testing settles a good default. The 5s default still applies.
	for _, prefix := range []string{"datastore-conn-pool-read", "datastore-conn-pool-write", newReadReplicaPrefix} {
		if err := flagSet.MarkHidden(prefix + "-ping-timeout"); err != nil {
			return fmt.Errorf("failed to mark flag as hidden: %w", err)
		}
	}

	warning := fmt.Sprintf("please use the flags with the prefix %q instead of %q", newReadReplicaPrefix, oldReadReplicaPrefix)
	for _, flag := range []string{"max-open", "min-open", "max-lifetime", "max-lifetime-jitter", "max-idletime", "healthcheck-interval", "ping-timeout"} {
		if err := flagSet.MarkDeprecated(oldReadReplicaPrefix+"-"+flag, warning); err != nil {
			return fmt.Errorf("failed to mark flag as deprecated: %w", err)
		}
		if err := flagSet.MarkHidden(oldReadReplicaPrefix + "-" + flag); err != nil {
			return fmt.Errorf("failed to mark flag as hidden: %w", err)
		}
	}

	normalizeFunc := flagSet.GetNormalizeFunc()
	flagSet.SetNormalizeFunc(func(f *pflag.FlagSet, name string) pflag.NormalizedName {
		if normalizeFunc != nil {
			name = string(normalizeFunc(f, name))
		}
		if strings.HasPrefix(name, "datastore-connpool") {
			return pflag.NormalizedName(strings.ReplaceAll(name, "connpool", "conn-pool"))
		}
		return pflag.NormalizedName(name)
	})

	var unusedSplitQueryCount uint16

	flagSet.DurationVar(&opts.GCWindow, flagName("datastore-gc-window"), defaults.GCWindow, "how far into the past clients may read: revisions older than this are rejected as stale, regardless of whether their data has been physically deleted yet")
	flagSet.DurationVar(&opts.GCInterval, flagName("datastore-gc-interval"), defaults.GCInterval, "how often the background worker deletes data that has aged out of the gc window; affects disk usage only, never which revisions are readable (Postgres and MySQL only)")
	flagSet.DurationVar(&opts.GCMaxOperationTime, flagName("datastore-gc-max-operation-time"), defaults.GCMaxOperationTime, "maximum amount of time a garbage collection pass can operate before timing out (Postgres and MySQL only)")
	flagSet.DurationVar(&opts.RevisionQuantization, flagName("datastore-revision-quantization-interval"), defaults.RevisionQuantization, "boundary interval to which to round the quantized revision")
	flagSet.Float64Var(&opts.MaxRevisionStalenessPercent, flagName("datastore-revision-quantization-max-staleness-percent"), defaults.MaxRevisionStalenessPercent, "float percentage (where 1 = 100%) of the revision quantization interval where we may opt to select a stale revision for performance reasons. Defaults to 0.1 (representing 10%)")
	flagSet.BoolVar(&opts.ReadOnly, flagName("datastore-readonly"), defaults.ReadOnly, "set the service to read-only mode")
	flagSet.StringSliceVar(&opts.BootstrapFiles, flagName("datastore-bootstrap-files"), defaults.BootstrapFiles, "bootstrap data yaml files to load")
	flagSet.BoolVar(&opts.BootstrapOverwrite, flagName("datastore-bootstrap-overwrite"), defaults.BootstrapOverwrite, "overwrite any existing data with bootstrap data (this can be quite slow)")
	flagSet.DurationVar(&opts.BootstrapTimeout, flagName("datastore-bootstrap-timeout"), defaults.BootstrapTimeout, "maximum duration before timeout for the bootstrap data to be written")

	flagSet.BoolVar(&opts.RequestHedgingEnabled, flagName("datastore-request-hedging"), defaults.RequestHedgingEnabled, "enable request hedging")
	err := flagSet.MarkDeprecated(flagName("datastore-request-hedging"), "hedging functionality has been removed and this flag is now a no-op")
	if err != nil {
		return err
	}
	flagSet.DurationVar(&opts.RequestHedgingInitialSlowValue, flagName("datastore-request-hedging-initial-slow-value"), defaults.RequestHedgingInitialSlowValue, "initial value to use for slow datastore requests, before statistics have been collected")
	err = flagSet.MarkDeprecated(flagName("datastore-request-hedging-initial-slow-value"), "hedging functionality has been removed and this flag is now a no-op")
	if err != nil {
		return err
	}
	flagSet.Uint64Var(&opts.RequestHedgingMaxRequests, flagName("datastore-request-hedging-max-requests"), defaults.RequestHedgingMaxRequests, "maximum number of historical requests to consider")
	err = flagSet.MarkDeprecated(flagName("datastore-request-hedging-max-requests"), "hedging functionality has been removed and this flag is now a no-op")
	if err != nil {
		return err
	}
	flagSet.Float64Var(&opts.RequestHedgingQuantile, flagName("datastore-request-hedging-quantile"), defaults.RequestHedgingQuantile, "quantile of historical datastore request time over which a request will be considered slow")
	err = flagSet.MarkDeprecated(flagName("datastore-request-hedging-quantile"), "hedging functionality has been removed and this flag is now a no-op")
	if err != nil {
		return err
	}

	flagSet.BoolVar(&opts.EnableDatastoreMetrics, flagName("datastore-prometheus-metrics"), defaults.EnableDatastoreMetrics, "set to false to disable metrics from the datastore (do not use for Spanner; setting to false will disable metrics to the configured metrics store in Spanner)")
	// See crdb doc for info about follower reads and how it is configured: https://www.cockroachlabs.com/docs/stable/follower-reads.html
	flagSet.DurationVar(&opts.FollowerReadDelay, flagName("datastore-follower-read-delay-duration"), DefaultFollowerReadDelay, "amount of time to subtract from non-sync revision timestamps to ensure they are sufficiently in the past to enable follower reads (CockroachDB and Spanner drivers only) or read replicas (Postgres and MySQL drivers only)")
	flagSet.IntVar(&opts.MaxRetries, flagName("datastore-max-tx-retries"), 10, "number of times a retriable transaction should be retried; waits back off exponentially up to "+dscommon.MaxRetryBackoff.String())
	flagSet.StringVar(&opts.OverlapStrategy, flagName("datastore-tx-overlap-strategy"), "static", "strategy to generate transaction overlap keys (\"request\", \"prefix\", \"static\", \"insecure\") (CockroachDB driver only - see "+sharederrors.CrdbOverlapErrorLink+" for details)")
	flagSet.StringVar(&opts.OverlapKey, flagName("datastore-tx-overlap-key"), "key", "static key to touch when writing to ensure transactions overlap (only used if --datastore-tx-overlap-strategy=static is set; CockroachDB driver only)")
	flagSet.BoolVar(&opts.EnableConnectionBalancing, flagName("datastore-connection-balancing"), defaults.EnableConnectionBalancing, "enable connection balancing between database nodes (CockroachDB driver only)")
	flagSet.DurationVar(&opts.ConnectRate, flagName("datastore-connect-rate"), 100*time.Millisecond, "rate at which new connections are allowed to the datastore (at a rate of 1/duration) (CockroachDB driver only)")
	//nolint:staticcheck // the deprecated flag remains supported until removal
	flagSet.StringVar(&opts.SpannerCredentialsFile, flagName("datastore-spanner-credentials"), "", "path to service account key credentials file with access to the cloud spanner instance (omit to use application default credentials)")
	err = flagSet.MarkDeprecated(flagName("datastore-spanner-credentials"), "prefer Application Default Credentials: https://docs.cloud.google.com/docs/authentication/client-libraries#adc")
	if err != nil {
		return err
	}
	flagSet.StringVar(&opts.SpannerEmulatorHost, flagName("datastore-spanner-emulator-host"), "", "URI of spanner emulator instance used for development and testing (e.g. localhost:9010)")
	flagSet.Uint64Var(&opts.SpannerMinSessions, flagName("datastore-spanner-min-sessions"), 100, "minimum number of sessions across all Spanner gRPC connections the client can have at a given time")
	err = flagSet.MarkDeprecated(flagName("datastore-spanner-min-sessions"), "sessions flags are deprecated as the client no longer uses a session pool")
	if err != nil {
		return err
	}
	flagSet.Uint64Var(&opts.SpannerMaxSessions, flagName("datastore-spanner-max-sessions"), 400, "maximum number of sessions across all Spanner gRPC connections the client can have at a given time")
	err = flagSet.MarkDeprecated(flagName("datastore-spanner-max-sessions"), "sessions flags are deprecated as the client no longer uses a session pool")
	if err != nil {
		return err
	}
	flagSet.StringVar(&opts.SpannerDatastoreMetricsOption, flagName("datastore-spanner-metrics"), "otel", `configure the metrics that are emitted by the Spanner datastore ("none", "native", "otel")`)
	flagSet.StringVar(&opts.TablePrefix, flagName("datastore-mysql-table-prefix"), "", "prefix to add to the name of all SpiceDB database tables")
	flagSet.StringVar(&opts.MigrationPhase, flagName("datastore-migration-phase"), "", "datastore-specific flag that should be used to signal to a datastore which phase of a multi-step migration it is in")
	flagSet.StringArrayVar(&opts.AllowedMigrations, flagName("datastore-allowed-migrations"), []string{}, "migration levels that will not fail the health check (in addition to the current head migration)")
	flagSet.Uint16Var(&opts.WatchBufferLength, flagName("datastore-watch-buffer-length"), 1024, "how large the watch buffer should be before blocking")
	flagSet.StringVar(&opts.WatchChangeBufferMaximumSize, flagName("datastore-watch-change-buffer-maximum-size"), "15%", "how much memory to reserve for the watch change buffer, either as a quantity of bytes (e.g. 5Gi) or a percentage of available memory (e.g. 50%). if this value is exceeded, the watch will error and must be restarted.")
	flagSet.DurationVar(&opts.WatchBufferWriteTimeout, flagName("datastore-watch-buffer-write-timeout"), 1*time.Second, "how long the watch buffer should queue before forcefully disconnecting the reader")
	flagSet.DurationVar(&opts.WatchConnectTimeout, flagName("datastore-watch-connect-timeout"), 1*time.Second, "how long the watch connection to the underlying datastore should wait before timing out (CockroachDB driver only)")
	flagSet.BoolVar(&opts.DisableWatchSupport, flagName("datastore-disable-watch-support"), false, "disable watch support (only enable if you absolutely do not need watch)")
	flagSet.BoolVar(&opts.IncludeQueryParametersInTraces, flagName("datastore-include-query-parameters-in-traces"), false, "include query parameters in traces (Postgres and CockroachDB drivers only)")
	flagSet.DurationVar(&opts.WriteAcquisitionTimeout, flagName("write-conn-acquisition-timeout"), defaults.WriteAcquisitionTimeout, "amount of time that the server will wait for a connection to the datastore to become available when performing a write operation before throwing a ResourceExhausted error. 0 means wait indefinitely. (CockroachDB driver only)")

	flagSet.BoolVar(&opts.RelationshipIntegrityEnabled, flagName("datastore-relationship-integrity-enabled"), false, "enables relationship integrity checks. (CockroachDB driver only)")
	flagSet.StringVar(&opts.RelationshipIntegrityCurrentKey.KeyID, flagName("datastore-relationship-integrity-current-key-id"), "", "current key id for relationship integrity checks")
	flagSet.StringVar(&opts.RelationshipIntegrityCurrentKey.KeyFilename, flagName("datastore-relationship-integrity-current-key-filename"), "", "current key filename for relationship integrity checks")
	flagSet.StringArrayVar(&opts.RelationshipIntegrityExpiredKeys, flagName("datastore-relationship-integrity-expired-keys"), []string{}, "config for expired keys for relationship integrity checks")

	// disabling stats is only for tests
	flagSet.BoolVar(&opts.DisableStats, flagName("datastore-disable-stats"), false, "disable recording relationship counts to the stats table")
	if err := flagSet.MarkHidden(flagName("datastore-disable-stats")); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}

	flagSet.BoolVar(&opts.RelaxedIsolationLevel, flagName("datastore-relaxed-isolation-level"), false, "used to relax the isolation level used in transactions (Postgres driver only)")
	if err := flagSet.MarkHidden(flagName("datastore-relaxed-isolation-level")); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}

	flagSet.DurationVar(&opts.LegacyFuzzing, flagName("datastore-revision-fuzzing-duration"), -1, "amount of time to advertize stale revisions")
	if err := flagSet.MarkDeprecated(flagName("datastore-revision-fuzzing-duration"), "please use datastore-revision-quantization-interval instead"); err != nil {
		return fmt.Errorf("failed to mark flag as deprecated: %w", err)
	}

	flagSet.Uint16Var(&unusedSplitQueryCount, flagName("datastore-query-userset-batch-size"), 1024, "number of usersets after which a relationship query will be split into multiple queries")
	if err := flagSet.MarkHidden(flagName("datastore-query-userset-batch-size")); err != nil {
		return fmt.Errorf("failed to mark flag as hidden: %w", err)
	}

	flagSet.BoolVar(&opts.ExperimentalColumnOptimization, flagName("datastore-experimental-column-optimization"), true, "enable experimental column optimization")

	return nil
}

// defaultDatastorePorts holds the port used for an engine when one is not supplied
// alongside the other granular connection parameters.
var defaultDatastorePorts = map[string]string{
	PostgresEngine:  "5432",
	CockroachEngine: "26257",
	MySQLEngine:     "3306",
}

// RegisterConnectionFlags adds the granular connection flags, which are an alternative
// to datastore-conn-uri, to a flag set. RegisterDatastoreFlags already includes them.
func RegisterConnectionFlags(flagSet *pflag.FlagSet, opts *Config) {
	registerConnectionFlags(flagSet, func(name string) string { return name }, opts, DefaultDatastoreConfig())
}

func registerConnectionFlags(flagSet *pflag.FlagSet, flagName func(string) string, opts, defaults *Config) {
	flagSet.StringVar(&opts.Host, flagName("datastore-host"), defaults.Host, "datastore hostname or IP address, as an alternative to datastore-conn-uri (Postgres, CockroachDB and MySQL only)")
	flagSet.StringVar(&opts.Port, flagName("datastore-port"), defaults.Port, fmt.Sprintf("datastore port, used with datastore-host (default %q for postgres, %q for cockroachdb, %q for mysql)", defaultDatastorePorts[PostgresEngine], defaultDatastorePorts[CockroachEngine], defaultDatastorePorts[MySQLEngine]))
	flagSet.StringVar(&opts.Username, flagName("datastore-username"), defaults.Username, "datastore username, required with datastore-host")
	flagSet.StringVar(&opts.Password, flagName("datastore-password"), defaults.Password, "datastore password, used with datastore-host")
	flagSet.StringVar(&opts.Database, flagName("datastore-database"), defaults.Database, "datastore database name, required with datastore-host")
	// The values are kept as given and split when the connection is built, so that a
	// malformed value is reported instead of being dropped when it comes from the
	// environment.
	flagSet.StringArrayVar(&opts.ConnParams, flagName("datastore-conn-param"), []string{}, `connection options as comma-separated key=value pairs, used with datastore-host; may be repeated. Postgres and CockroachDB accept `+strings.Join(postgresConnParams, ", ")+`; MySQL accepts `+strings.Join(mysqlConnParams, ", ")+`; any other option requires datastore-conn-uri. Wrap a pair that contains a comma in double quotes`)
}

// postgresConnParams and mysqlConnParams are the only connection options accepted
// alongside the granular connection flags. They are limited to options that cannot
// change which server, database, schema or user the connection uses, and that read no
// file other than the TLS certificates and key; anything else requires a full
// connection URI. Keys are matched exactly, as the drivers match them.
var (
	postgresConnParams = []string{"sslmode", "sslrootcert", "sslcert", "sslkey", "sslsni", "application_name", "connect_timeout", "default_query_exec_mode"}
	mysqlConnParams    = []string{"tls", "parseTime", "timeout", "readTimeout", "writeTimeout"}
)

var hostnamePattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*$`)

func unsupportedConnParamError(name string) error {
	return fmt.Errorf("connection parameter %q is not supported with --datastore-conn-param; use --datastore-conn-uri instead", name)
}

func invalidConnParamError(name string) error {
	return fmt.Errorf("invalid value for connection parameter %q", name)
}

// isVisibleText reports whether value is free of control characters, line and paragraph
// separators, and invisible formatting characters such as zero-width spaces and
// bidirectional overrides. Spaces of any kind are allowed.
func isVisibleText(value string) bool {
	return !strings.ContainsFunc(value, func(r rune) bool {
		return unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp)
	})
}

// parseConnParams reads the values of datastore-conn-param into a map. Each value holds
// comma-separated key=value pairs in CSV form, so that one environment variable can
// carry several of them. Its errors identify a value by position or a pair by key, and
// never include a parameter's value, since those can be secrets.
func parseConnParams(connParams []string) (map[string]string, error) {
	parsed := make(map[string]string, len(connParams))
	for i, raw := range connParams {
		if raw == "" {
			continue
		}
		// The CSV reader would treat a line break as the end of a record, and skip
		// a record that is empty.
		if strings.ContainsAny(raw, "\r\n") {
			return nil, fmt.Errorf("--datastore-conn-param value %d must not contain a line break", i+1)
		}

		reader := csv.NewReader(strings.NewReader(raw))
		reader.FieldsPerRecord = -1
		records, err := reader.ReadAll()
		if err != nil || len(records) != 1 {
			return nil, fmt.Errorf("--datastore-conn-param value %d is not a comma-separated list of key=value pairs; wrap a pair that contains a comma in double quotes", i+1)
		}

		for _, pair := range records[0] {
			key, value, found := strings.Cut(pair, "=")
			if !found || key == "" {
				return nil, fmt.Errorf("--datastore-conn-param value %d must be a comma-separated list of key=value pairs; wrap a pair that contains a comma in double quotes", i+1)
			}
			if value == "" {
				return nil, fmt.Errorf("connection parameter %q must have a value", key)
			}
			if _, ok := parsed[key]; ok {
				return nil, fmt.Errorf("connection parameter %q is specified more than once", key)
			}
			parsed[key] = value
		}
	}
	return parsed, nil
}

// validateHost checks that host is a single hostname or IP address, and returns it
// without the brackets an IPv6 address may be written in.
func validateHost(host string) (string, error) {
	invalid := errors.New("--datastore-host must be a single hostname or IP address, without a port; use --datastore-conn-uri for anything else")

	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
		if addr, err := netip.ParseAddr(host); err != nil || !addr.Is6() {
			return "", invalid
		}
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.Zone() != "" {
			return "", invalid
		}
		return host, nil
	}
	if !hostnamePattern.MatchString(host) {
		return "", invalid
	}
	return host, nil
}

// validatePort checks that port is a port number, falling back to the engine's default.
func validatePort(port, defaultPort string) (uint16, error) {
	if port == "" {
		port = defaultPort
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil || number == 0 {
		return 0, errors.New("--datastore-port must be a number from 1 to 65535")
	}
	return uint16(number), nil
}

// validateName checks a username or database name. Both are required, so that neither
// is left for the driver to take from the process environment.
func validateName(flag, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("--%s is required with --datastore-host", flag)
	}
	if !isVisibleText(value) {
		return fmt.Errorf("--%s must not contain control or invisible formatting characters", flag)
	}
	return nil
}

// buildConnectionURI validates the granular connection parameters and constructs a
// connection URI from them. It also returns the target of the connection as
// host:port/database, for display. The connParams are driver options, so that settings
// such as sslmode or tls can be supplied without falling back to a full connection URI.
func buildConnectionURI(engine, host, port, username, password, database string, connParams []string) (uri, target string, err error) {
	defaultPort, ok := defaultDatastorePorts[engine]
	if !ok {
		return "", "", fmt.Errorf("datastore engine %q does not support granular connection parameters; use --datastore-conn-uri instead", engine)
	}

	host, err = validateHost(host)
	if err != nil {
		return "", "", err
	}
	portNumber, err := validatePort(port, defaultPort)
	if err != nil {
		return "", "", err
	}
	if err := validateName("datastore-username", username); err != nil {
		return "", "", err
	}
	if err := validateName("datastore-database", database); err != nil {
		return "", "", err
	}

	params, err := parseConnParams(connParams)
	if err != nil {
		return "", "", err
	}

	if engine == MySQLEngine {
		uri, err = buildMySQLDSN(host, portNumber, username, password, database, params)
	} else {
		uri, err = buildPostgresURI(host, portNumber, username, password, database, params)
	}
	if err != nil {
		return "", "", err
	}
	return uri, net.JoinHostPort(host, strconv.Itoa(int(portNumber))) + "/" + database, nil
}

// validatePostgresConnParam checks the value of an allowed connection option against
// what pgx accepts, so that an invalid one is reported here, by key only, instead of in
// a driver error that includes the value.
func validatePostgresConnParam(name, value string) bool {
	switch name {
	case "sslmode":
		return slices.Contains([]string{"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}, value)
	case "sslsni":
		return value == "0" || value == "1"
	case "default_query_exec_mode":
		return slices.Contains([]string{"cache_statement", "cache_describe", "describe_exec", "exec", "simple_protocol"}, value)
	case "connect_timeout":
		seconds, err := strconv.ParseInt(value, 10, 32)
		return err == nil && seconds > 0
	default:
		return isVisibleText(value)
	}
}

func buildPostgresURI(host string, port uint16, username, password, database string, params map[string]string) (string, error) {
	if strings.Contains(database, "/") {
		return "", errors.New("--datastore-database must not contain a slash")
	}

	query := make(url.Values, len(params))
	for name, value := range params {
		if !slices.Contains(postgresConnParams, name) {
			return "", unsupportedConnParamError(name)
		}
		if !validatePostgresConnParam(name, value) {
			return "", invalidConnParamError(name)
		}
		query.Set(name, value)
	}

	uri := url.URL{
		Scheme: "postgres",
		User:   url.User(username),
		Host:   net.JoinHostPort(host, strconv.Itoa(int(port))),
		Path:   database,
	}
	if password != "" {
		uri.User = url.UserPassword(username, password)
	}

	if err := checkPostgresURI(uri, query, host, port, username, password, database); err != nil {
		return "", err
	}
	uri.RawQuery = encodePostgresQuery(query)
	return uri.String(), nil
}

// encodePostgresQuery encodes spaces as %20, since pgx does not decode "+" in a query
// value as a space.
func encodePostgresQuery(query url.Values) string {
	return strings.ReplaceAll(query.Encode(), "+", "%20")
}

// checkPostgresURI parses the URI as pgx will and requires that what it would connect
// to is exactly what the granular flags say. pgx fills in settings from PG* environment
// variables and service files, so this also catches a setting that comes from there.
//
// The TLS settings cannot change any of what is checked here, but parsing them makes
// pgx read the certificate files, including ones named by PGSSL* environment variables
// that the connection params override. They are turned off for this check instead, as
// is the password file, which leaves any problem with them to be reported on connect.
func checkPostgresURI(uri url.URL, query url.Values, host string, port uint16, username, password, database string) error {
	checked := maps.Clone(query)
	checked.Set("sslmode", "disable")
	checked.Set("sslrootcert", "")
	checked.Set("passfile", "")
	uri.RawQuery = encodePostgresQuery(checked)

	// The driver's error includes the connection string, so it is not passed on.
	cfg, err := pgx.ParseConfig(uri.String())
	if err != nil {
		return errors.New("the Postgres driver rejected the connection built from the granular connection parameters; use --datastore-conn-uri instead")
	}

	for _, field := range []struct {
		flag    string
		matches bool
	}{
		{"datastore-host", cfg.Host == host},
		{"datastore-port", cfg.Port == port},
		{"datastore-username", cfg.User == username},
		{"datastore-password", password == "" || cfg.Password == password},
		{"datastore-database", cfg.Database == database},
	} {
		if !field.matches {
			return fmt.Errorf("the value of --%s is not what the Postgres driver would use; use --datastore-conn-uri instead", field.flag)
		}
	}

	// With TLS turned off there is no fallback between TLS and plaintext on the same
	// server, so any fallback is a second server.
	if len(cfg.Fallbacks) > 0 {
		return errors.New("the Postgres driver would connect to more than one server; use --datastore-conn-uri instead")
	}

	for name, value := range cfg.RuntimeParams {
		if name != "application_name" || value != query.Get(name) {
			return fmt.Errorf("the Postgres driver would set %q from a PG* environment variable or a service file; unset it or use --datastore-conn-uri instead", name)
		}
	}
	return nil
}

// buildMySQLDSN constructs a DSN with the driver's own config type and formatter, since
// a MySQL DSN is not a URL and its credentials are written verbatim.
func buildMySQLDSN(host string, port uint16, username, password, database string, params map[string]string) (string, error) {
	cfg := mysqldriver.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(host, strconv.Itoa(int(port)))
	cfg.User = username
	cfg.Passwd = password
	cfg.DBName = database
	// parseTime is required for the datastore to scan timestamps into time.Time.
	cfg.ParseTime = true

	for name, value := range params {
		// The values are interpreted as the driver's DSN parser would. Errors do not
		// wrap the underlying one, which can include the value.
		var err error
		switch name {
		case "tls":
			cfg.TLSConfig, err = mysqlTLSConfig(value)
		case "parseTime":
			if parseTime, isBool := mysqlBool(value); !isBool {
				err = errors.New("not a boolean")
			} else if !parseTime {
				return "", errors.New(`connection parameter "parseTime" must be true for the MySQL datastore`)
			}
		case "timeout":
			cfg.Timeout, err = mysqlTimeout(value)
		case "readTimeout":
			cfg.ReadTimeout, err = mysqlTimeout(value)
		case "writeTimeout":
			cfg.WriteTimeout, err = mysqlTimeout(value)
		default:
			return "", unsupportedConnParamError(name)
		}
		if err != nil {
			return "", invalidConnParamError(name)
		}
	}
	dsn := cfg.FormatDSN()

	if err := checkMySQLDSN(dsn, cfg.Addr, username, password, database); err != nil {
		return "", err
	}
	return dsn, nil
}

// checkMySQLDSN parses the DSN as the driver will and requires that what it would
// connect to is exactly what the granular flags say. Some values, such as a username
// containing a colon, cannot be written in a DSN, and would connect as something else.
func checkMySQLDSN(dsn, addr, username, password, database string) error {
	readBack, err := parseMySQLDSN(dsn)
	if err != nil {
		return errors.New("the granular connection parameters cannot be represented in a MySQL DSN; use --datastore-conn-uri instead")
	}
	for _, field := range []struct {
		flag    string
		matches bool
	}{
		{"datastore-host or --datastore-port", readBack.Net == "tcp" && readBack.Addr == addr},
		{"datastore-username", readBack.User == username},
		{"datastore-password", readBack.Passwd == password},
		{"datastore-database", readBack.DBName == database},
		{"datastore-conn-param", len(readBack.Params) == 0},
	} {
		if !field.matches {
			return fmt.Errorf("the value of --%s cannot be represented in a MySQL DSN; use --datastore-conn-uri instead", field.flag)
		}
	}
	return nil
}

// mysqlTimeout reads a duration as the MySQL driver's DSN parser does, and also
// requires it to be positive, since the driver ignores one that is not.
func mysqlTimeout(value string) (time.Duration, error) {
	timeout, err := time.ParseDuration(value)
	if err != nil || timeout <= 0 {
		return 0, errors.New("not a positive duration")
	}
	return timeout, nil
}

// mysqlBool reads a boolean as the MySQL driver's DSN parser does.
func mysqlBool(value string) (parsed bool, isBool bool) {
	switch value {
	case "1", "true", "TRUE", "True":
		return true, true
	case "0", "false", "FALSE", "False":
		return false, true
	}
	return false, false
}

// mysqlTLSConfig reads the tls option as the MySQL driver's DSN parser does. The driver
// also accepts the name of a TLS config registered with it, but SpiceDB registers none.
func mysqlTLSConfig(value string) (string, error) {
	if enabled, isBool := mysqlBool(value); isBool {
		return strconv.FormatBool(enabled), nil
	}
	if lowered := strings.ToLower(value); lowered == "skip-verify" || lowered == "preferred" {
		return lowered, nil
	}
	return "", errors.New("unknown tls mode")
}

// parseMySQLDSN parses a DSN with the MySQL driver, which panics on some parameters
// instead of returning an error.
func parseMySQLDSN(dsn string) (cfg *mysqldriver.Config, err error) {
	defer func() {
		if recover() != nil {
			cfg, err = nil, errors.New("the MySQL driver rejected the connection parameters")
		}
	}()
	return mysqldriver.ParseDSN(dsn)
}

// granularConnFlagsSet returns the names of the granular connection flags that have
// been given a value, in flag declaration order. An empty value counts as not given.
func granularConnFlagsSet(opts *Config) []string {
	set := make([]string, 0, 6)
	for _, flag := range []struct {
		name  string
		unset bool
	}{
		{"datastore-host", opts.Host == ""},
		{"datastore-port", opts.Port == ""},
		{"datastore-username", opts.Username == ""},
		{"datastore-password", opts.Password == ""},
		{"datastore-database", opts.Database == ""},
		{"datastore-conn-param", !slices.ContainsFunc(opts.ConnParams, func(value string) bool { return value != "" })},
	} {
		if !flag.unset {
			set = append(set, flag.name)
		}
	}
	return set
}

// ResolveConnection returns the connection URI for the given config: datastore-conn-uri
// when it was supplied, and otherwise one built from the granular connection
// parameters. Supplying both is an error, so that an unnoticed leftover value can
// never silently win over the other.
//
// For a URI built from the granular connection parameters it also returns the target
// of the connection as host:port/database, which is safe to display. The target is
// empty for a URI that was supplied.
func ResolveConnection(opts *Config) (uri, target string, err error) {
	granular := granularConnFlagsSet(opts)

	if opts.URI != "" {
		if len(granular) > 0 {
			return "", "", fmt.Errorf("cannot specify both --datastore-conn-uri and --%s; use one or the other", strings.Join(granular, ", --"))
		}
		return opts.URI, "", nil
	}

	if len(granular) == 0 {
		return "", "", nil
	}

	if opts.Host == "" {
		return "", "", fmt.Errorf("--datastore-host is required when configuring the connection with --%s", strings.Join(granular, ", --"))
	}

	return buildConnectionURI(opts.Engine, opts.Host, opts.Port, opts.Username, opts.Password, opts.Database, opts.ConnParams)
}

// ConnectionURI returns the connection URI for the given config, as ResolveConnection
// does.
func ConnectionURI(opts *Config) (string, error) {
	uri, _, err := ResolveConnection(opts)
	return uri, err
}

// NewDatastore initializes a datastore given the options
func NewDatastore(ctx context.Context, options ...ConfigOption) (datastore.Datastore, error) {
	opts := DefaultDatastoreConfig()
	for _, o := range options {
		o(opts)
	}

	uri, err := ConnectionURI(opts)
	if err != nil {
		return nil, err
	}
	opts.URI = uri

	if (opts.Engine == PostgresEngine || opts.Engine == MySQLEngine) && opts.FollowerReadDelay == DefaultFollowerReadDelay {
		// Set the default follower read delay for postgres and mysql to 0 -
		// this should only be set if read replicas are used.
		opts.FollowerReadDelay = 0
	}

	if opts.LegacyFuzzing >= 0 {
		log.Ctx(ctx).Warn().Stringer("period", opts.LegacyFuzzing).Msg("deprecated datastore-revision-fuzzing-duration flag specified")
		opts.RevisionQuantization = opts.LegacyFuzzing
	}

	dsBuilder, ok := BuilderForEngine[opts.Engine]
	if !ok {
		return nil, fmt.Errorf("unknown datastore engine type: %s", opts.Engine)
	}
	log.Ctx(ctx).Info().Msgf("using %s datastore engine", opts.Engine)

	ds, err := dsBuilder(ctx, *opts)
	if err != nil {
		return nil, err
	}

	// Layer the optimized-revision cache onto the datastore. Concrete datastores
	// return the uncached optimized revision (one round-trip per call); caching,
	// singleflighting, and jitter are provided here by the proxy stack.
	maxRevisionStaleness := time.Duration(float64(opts.RevisionQuantization.Nanoseconds()) *
		opts.MaxRevisionStalenessPercent)
	// Ensure the max revision staleness never exceeds the GC window.
	if opts.GCWindow > 0 && maxRevisionStaleness > opts.GCWindow {
		log.Ctx(ctx).Warn().
			Dur("maxRevisionStaleness", maxRevisionStaleness).
			Dur("gcWindow", opts.GCWindow).
			Msg("the configured maximum revision staleness exceeds the configured gc window, so capping to gcWindow")
		maxRevisionStaleness = opts.GCWindow - 1
	}
	ds = proxy.NewOptimizedRevisionProxy(ds, maxRevisionStaleness)

	if len(opts.BootstrapFiles) > 0 || len(opts.BootstrapFileContents) > 0 {
		ctx, cancel := context.WithTimeout(ctx, opts.BootstrapTimeout)
		defer cancel()

		revision, err := ds.HeadRevision(ctx)
		if err != nil {
			return nil, fmt.Errorf("unable to determine datastore state before applying bootstrap data: %w", err)
		}

		nsDefs, err := ds.SnapshotReader(revision.Revision).LegacyListAllNamespaces(ctx)
		if err != nil {
			return nil, fmt.Errorf("unable to determine datastore state before applying bootstrap data: %w", err)
		}

		if opts.BootstrapOverwrite {
			log.Ctx(ctx).Info().Msg("deleting existing data before applying bootstrap data (this may take a bit)")
			if err := datastore.DeleteAllData(ctx, ds); err != nil {
				return nil, fmt.Errorf("failed to delete existing data before applying bootstrap data: %w", err)
			}
			log.Ctx(ctx).Info().Msg("deleted existing data before applying bootstrap data")
		} else if len(nsDefs) > 0 {
			return nil, errors.New("cannot apply bootstrap data: schema or tuples already exist in the datastore. Delete existing data or set the flag --datastore-bootstrap-overwrite=true")
		}

		log.Ctx(ctx).Info().Strs("files", opts.BootstrapFiles).Msg("initializing datastore from bootstrap files")

		// Combine bootstrap files and direct contents into a single set so that
		// all definitions are written together (WriteSchema replaces the full schema).
		bootstrapContents := make(map[string][]byte, len(opts.BootstrapFiles)+len(opts.BootstrapFileContents))
		for _, filePath := range opts.BootstrapFiles {
			fileContents, rerr := os.ReadFile(filePath)
			if rerr != nil {
				return nil, fmt.Errorf("failed to read bootstrap file %s: %w", filePath, rerr)
			}
			bootstrapContents[filePath] = fileContents
		}
		for k, v := range opts.BootstrapFileContents {
			bootstrapContents[k] = v
		}

		if len(bootstrapContents) > 0 {
			bootstrapDL := datalayer.NewDataLayer(ds, datalayer.WithSchemaMode(opts.BootstrapSchemaMode))
			_, _, err = validationfile.PopulateFromFilesContents(ctx, bootstrapDL, opts.CaveatTypeSet, bootstrapContents)
			if err != nil {
				return nil, fmt.Errorf("failed to load bootstrap data: %w", err)
			}
		}
		log.Ctx(ctx).Info().Strs("files", opts.BootstrapFiles).Msg("completed datastore initialization from bootstrap files")
	}

	if opts.ReadOnly {
		log.Ctx(ctx).Info().Msg("setting the datastore to read-only")
		ds = proxy.NewReadonlyDatastore(ds)
	}

	if opts.RelationshipIntegrityEnabled {
		log.Ctx(ctx).Info().Msg("enabling relationship integrity checks")

		keyBytes, err := os.ReadFile(opts.RelationshipIntegrityCurrentKey.KeyFilename)
		if err != nil {
			return nil, fmt.Errorf("error in opening current key file: %w", err)
		}

		currentKey := proxy.KeyConfig{
			ID:    opts.RelationshipIntegrityCurrentKey.KeyID,
			Bytes: keyBytes,
		}

		expiredKeys, err := readExpiredKeys(opts.RelationshipIntegrityExpiredKeys)
		if err != nil {
			return nil, fmt.Errorf("error in reading expired keys: %w", err)
		}

		wrapped, err := proxy.NewRelationshipIntegrityProxy(ds, currentKey, expiredKeys)
		if err != nil {
			return nil, fmt.Errorf("error in configuring relationship integrity checks: %w", err)
		}

		ds = wrapped
	}

	return ds, nil
}

type expiredKeyStruct struct {
	KeyID       string    `json:"key_id"`
	KeyFilename string    `json:"key_filename"`
	ExpiredAt   time.Time `json:"expired_at"`
}

func readExpiredKeys(expiredKeyStrings []string) ([]proxy.KeyConfig, error) {
	expiredKeys := make([]proxy.KeyConfig, 0, len(expiredKeyStrings))
	for index, keyString := range expiredKeyStrings {
		key := expiredKeyStruct{}
		err := json.Unmarshal([]byte(keyString), &key)
		if err != nil {
			return nil, fmt.Errorf("error in unmarshalling expired key #%d: %w", index+1, err)
		}

		keyBytes, err := os.ReadFile(key.KeyFilename)
		if err != nil {
			return nil, fmt.Errorf("error in opening current key file: %w", err)
		}

		expiredAt := key.ExpiredAt
		expiredKey := proxy.KeyConfig{
			ID:        key.KeyID,
			Bytes:     keyBytes,
			ExpiredAt: &expiredAt,
		}
		expiredKeys = append(expiredKeys, expiredKey)
	}

	return expiredKeys, nil
}
