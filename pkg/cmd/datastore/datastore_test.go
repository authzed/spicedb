package datastore

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jzelinskie/cobrautil/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/datastore"
)

func TestDefaults(t *testing.T) {
	f := pflag.FlagSet{}
	expected := NewConfigWithOptionsAndDefaults()
	err := RegisterDatastoreFlagsWithPrefix(&f, "", expected)
	require.NoError(t, err)
	received := DefaultDatastoreConfig()
	require.Equal(t, expected, received)
}

func TestLoadDatastoreFromFileContents(t *testing.T) {
	ctx := t.Context()
	ds, err := NewDatastore(ctx,
		SetBootstrapFileContents(map[string][]byte{"test": []byte("schema: definition user{}")}),
		WithEngine(MemoryEngine))
	require.NoError(t, err)
	t.Cleanup(func() {
		ds.Close()
	})

	revisionResult, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	namespaces, err := ds.SnapshotReader(revisionResult.Revision).LegacyListAllNamespaces(ctx)
	require.NoError(t, err)
	require.Len(t, namespaces, 1)
	require.Equal(t, "user", namespaces[0].Definition.Name)
}

func TestLoadDatastoreFromFile(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "")
	require.NoError(t, err)
	_, err = file.Write([]byte("schema: definition user{}"))
	require.NoError(t, err)

	ctx := t.Context()
	ds, err := NewDatastore(ctx,
		SetBootstrapFiles([]string{file.Name()}),
		WithEngine(MemoryEngine))
	require.NoError(t, err)
	t.Cleanup(func() {
		ds.Close()
	})

	revisionResult, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	namespaces, err := ds.SnapshotReader(revisionResult.Revision).LegacyListAllNamespaces(ctx)
	require.NoError(t, err)
	require.Len(t, namespaces, 1)
	require.Equal(t, "user", namespaces[0].Definition.Name)
}

// NOTE: this test captured a segfault in https://github.com/authzed/spicedb/issues/2783
func TestLoadDatastoreFromFileWithCaveats(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "")
	require.NoError(t, err)
	_, err = file.Write([]byte(`
schema: |-
  
  definition user {}
  
  caveat mfa_match_multi(acceptable_amr list<string>, provided_amr list<string>) {
     size(acceptable_amr) == 0 || (size(provided_amr) > 0 && acceptable_amr.exists(x, x in provided_amr))
  }

  definition organization {
    relation mfa_guard: organization with mfa_match_multi
    relation check: user:*
      
    permission secured_access = mfa_guard->check
  }
  
relationships: |-
  organization:orga#mfa_guard@organization:orga[mfa_match_multi:{"acceptable_amr": ["mfa"]}]`))
	require.NoError(t, err)

	ctx := t.Context()
	ds, err := NewDatastore(ctx,
		SetBootstrapFiles([]string{file.Name()}),
		WithEngine(MemoryEngine))
	require.NoError(t, err)
	t.Cleanup(func() {
		ds.Close()
	})

	revisionResult, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	namespaces, err := ds.SnapshotReader(revisionResult.Revision).LegacyListAllNamespaces(ctx)
	require.NoError(t, err)
	require.Len(t, namespaces, 2)
	require.Equal(t, "organization", namespaces[0].Definition.Name)
}

func TestLoadDatastoreFromFileAndContents(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "")
	require.NoError(t, err)
	_, err = file.Write([]byte("schema: definition repository{}"))
	require.NoError(t, err)

	ctx := t.Context()
	ds, err := NewDatastore(ctx,
		SetBootstrapFiles([]string{file.Name()}),
		SetBootstrapFileContents(map[string][]byte{"test": []byte("schema: definition user{}")}),
		WithEngine(MemoryEngine))
	require.NoError(t, err)

	revisionResult, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	namespaces, err := ds.SnapshotReader(revisionResult.Revision).LegacyListAllNamespaces(ctx)
	require.NoError(t, err)
	require.Len(t, namespaces, 2)
	namespaceNames := []string{namespaces[0].Definition.Name, namespaces[1].Definition.Name}
	require.Contains(t, namespaceNames, "user")
	require.Contains(t, namespaceNames, "repository")
}

// hangingOptimizedRevisionDatastore is a minimal datastore whose OptimizedRevision blocks until its context is cancelled.
type hangingOptimizedRevisionDatastore struct {
	datastore.Datastore
	sawDeadline atomic.Bool
}

func (h *hangingOptimizedRevisionDatastore) OptimizedRevision(ctx context.Context) (datastore.RevisionWithSchemaHashAndValidity, error) {
	if _, ok := ctx.Deadline(); ok {
		h.sawDeadline.Store(true)
	}
	<-ctx.Done()
	return datastore.RevisionWithSchemaHashAndValidity{}, ctx.Err()
}

// TestOptimizedRevisionTimeoutReachesSQLDatastore drives the real NewDatastore
// proxy stack against a fake engine wired the way the SQL engines are: the
// constructor wraps the concrete datastore in
// datastore.NewSeparatingContextDatastoreProxy. That proxy severs deadlines for
// most methods; if it did so for OptimizedRevision, the shared and fallback
// bounds imposed by the optimized-revision proxy above it would never reach
// the query and a hung datastore call would block every waiting caller
// forever.
//
// Using NewDatastore rather than stacking the proxies by hand keeps the test
// from diverging from production wiring as further layers are added.
func TestOptimizedRevisionTimeoutReachesSQLDatastore(t *testing.T) {
	const engineName = "test-hanging-optimized-revision"

	fake := &hangingOptimizedRevisionDatastore{}
	RegisterEngine(engineName, func(_ context.Context, _ Config) (datastore.Datastore, error) {
		// Mirror the SQL constructors (see NewCRDBDatastore, NewPostgresDatastore,
		// NewMySQLDatastore), which all return the concrete datastore wrapped in
		// the separating-context proxy.
		return datastore.NewSeparatingContextDatastoreProxy(fake), nil
	})
	t.Cleanup(func() { delete(BuilderForEngine, engineName) })

	synctest.Test(t, func(t *testing.T) {
		ds, err := NewDatastore(t.Context(), WithEngine(engineName))
		require.NoError(t, err)

		// The caller has no deadline of its own, so only the optimized-revision
		// proxy's default bounds can unblock the call. synctest's fake clock lets
		// them fire without waiting. If a layer strips them, every goroutine in
		// the bubble is durably blocked and synctest fails the test.
		_, err = ds.OptimizedRevision(t.Context())
		require.Error(t, err, "hung revision call must return an error rather than block forever")
		require.True(t, fake.sawDeadline.Load(), "the optimized-revision proxy's deadline must reach the concrete datastore")
	})
}

//nolint:gosec // the credentials in the table below are fixtures, not real secrets
func TestBuildConnectionURI(t *testing.T) {
	tests := []struct {
		name        string
		engine      string
		host        string
		port        string
		username    string
		password    string
		database    string
		connParams  []string
		expected    string
		expectedErr string
	}{
		{
			name:     "postgres with all params",
			engine:   PostgresEngine,
			host:     "localhost",
			port:     "5432",
			username: "testuser",
			password: "testpass",
			database: "testdb",
			expected: "postgres://testuser:testpass@localhost:5432/testdb",
		},
		{
			name:     "postgres with default port",
			engine:   PostgresEngine,
			host:     "localhost",
			username: "testuser",
			password: "testpass",
			database: "testdb",
			expected: "postgres://testuser:testpass@localhost:5432/testdb",
		},
		{
			name:     "postgres without password",
			engine:   PostgresEngine,
			host:     "localhost",
			port:     "5432",
			username: "testuser",
			database: "testdb",
			expected: "postgres://testuser@localhost:5432/testdb",
		},
		{
			name:     "postgres without username or password",
			engine:   PostgresEngine,
			host:     "localhost",
			port:     "5432",
			database: "testdb",
			expected: "postgres://localhost:5432/testdb",
		},
		{
			name:     "postgres without database",
			engine:   PostgresEngine,
			host:     "localhost",
			port:     "5432",
			username: "testuser",
			password: "testpass",
			expected: "postgres://testuser:testpass@localhost:5432",
		},
		{
			name:     "cockroachdb with all params",
			engine:   CockroachEngine,
			host:     "localhost",
			port:     "26257",
			username: "root",
			password: "rootpass",
			database: "defaultdb",
			expected: "postgres://root:rootpass@localhost:26257/defaultdb",
		},
		{
			name:     "cockroachdb with default port",
			engine:   CockroachEngine,
			host:     "localhost",
			username: "root",
			password: "rootpass",
			database: "defaultdb",
			expected: "postgres://root:rootpass@localhost:26257/defaultdb",
		},
		{
			name:     "mysql with all params",
			engine:   MySQLEngine,
			host:     "localhost",
			port:     "3306",
			username: "root",
			password: "rootpass",
			database: "mydb",
			expected: "root:rootpass@tcp(localhost:3306)/mydb?parseTime=true",
		},
		{
			name:     "mysql with default port",
			engine:   MySQLEngine,
			host:     "localhost",
			username: "root",
			password: "rootpass",
			database: "mydb",
			expected: "root:rootpass@tcp(localhost:3306)/mydb?parseTime=true",
		},
		{
			name:     "mysql without password",
			engine:   MySQLEngine,
			host:     "localhost",
			port:     "3306",
			username: "root",
			database: "mydb",
			expected: "root@tcp(localhost:3306)/mydb?parseTime=true",
		},
		{
			name:       "postgres with connection params",
			engine:     PostgresEngine,
			host:       "localhost",
			port:       "5432",
			username:   "testuser",
			password:   "testpass",
			database:   "testdb",
			connParams: []string{"sslmode=require", "application_name=spicedb"},
			expected:   "postgres://testuser:testpass@localhost:5432/testdb?application_name=spicedb&sslmode=require",
		},
		{
			name:       "cockroachdb with connection params",
			engine:     CockroachEngine,
			host:       "localhost",
			port:       "26257",
			username:   "root",
			database:   "defaultdb",
			connParams: []string{"sslmode=verify-full", "sslrootcert=/certs/ca.crt"},
			expected:   "postgres://root@localhost:26257/defaultdb?sslmode=verify-full&sslrootcert=%2Fcerts%2Fca.crt",
		},
		{
			name:       "mysql with connection params",
			engine:     MySQLEngine,
			host:       "localhost",
			port:       "3306",
			username:   "root",
			password:   "rootpass",
			database:   "mydb",
			connParams: []string{"tls=skip-verify", "timeout=5s", "readTimeout=30s", "writeTimeout=1m"},
			expected:   "root:rootpass@tcp(localhost:3306)/mydb?parseTime=true&readTimeout=30s&timeout=5s&tls=skip-verify&writeTimeout=1m0s",
		},
		{
			name:        "mysql rejects parseTime=false, which the datastore cannot use",
			engine:      MySQLEngine,
			host:        "localhost",
			port:        "3306",
			username:    "root",
			database:    "mydb",
			connParams:  []string{"parseTime=false"},
			expectedErr: `connection parameter "parseTime" must be true`,
		},
		{
			name:       "mysql accepts an explicit parseTime=true",
			engine:     MySQLEngine,
			host:       "localhost",
			port:       "3306",
			username:   "root",
			database:   "mydb",
			connParams: []string{"parseTime=true"},
			expected:   "root@tcp(localhost:3306)/mydb?parseTime=true",
		},
		{
			name:        "mysql rejects a non-boolean parseTime",
			engine:      MySQLEngine,
			host:        "localhost",
			port:        "3306",
			username:    "root",
			database:    "mydb",
			connParams:  []string{"parseTime=yes-please"},
			expectedErr: `invalid value for connection parameter "parseTime"`,
		},
		{
			name:        "mysql rejects a username that a DSN cannot represent",
			engine:      MySQLEngine,
			host:        "localhost",
			username:    "svc:reader",
			password:    "rootpass",
			database:    "mydb",
			expectedErr: "the value of --datastore-username cannot be represented in a MySQL DSN",
		},
		{
			name:        "a connection param without a value separator is rejected",
			engine:      PostgresEngine,
			host:        "localhost",
			connParams:  []string{"sslmode=require", "sslmode"},
			expectedErr: "--datastore-conn-param value 2 must be a comma-separated list of key=value pairs",
		},
		{
			name:        "a connection param without a key is rejected",
			engine:      PostgresEngine,
			host:        "localhost",
			connParams:  []string{"=require"},
			expectedErr: "--datastore-conn-param value 1 must be a comma-separated list of key=value pairs",
		},
		{
			name:       "one conn param value can hold several comma-separated pairs",
			engine:     PostgresEngine,
			host:       "localhost",
			database:   "testdb",
			connParams: []string{"application_name=spicedb, sslmode=require", "connect_timeout=5"},
			expected:   "postgres://localhost:5432/testdb?application_name=spicedb&connect_timeout=5&sslmode=require",
		},
		{
			name:       "a quoted pair keeps its comma",
			engine:     PostgresEngine,
			host:       "localhost",
			database:   "testdb",
			connParams: []string{`"application_name=spicedb,primary",sslmode=require`},
			expected:   "postgres://localhost:5432/testdb?application_name=spicedb%2Cprimary&sslmode=require",
		},
		{
			name:        "an unquoted comma inside a value is rejected rather than read as part of it",
			engine:      PostgresEngine,
			host:        "localhost",
			connParams:  []string{"application_name=spicedb,primary"},
			expectedErr: "--datastore-conn-param value 1 must be a comma-separated list of key=value pairs; wrap a pair that contains a comma in double quotes",
		},
		{
			name:        "a trailing comma is rejected",
			engine:      PostgresEngine,
			host:        "localhost",
			connParams:  []string{"sslmode=require,"},
			expectedErr: "--datastore-conn-param value 1 must be a comma-separated list of key=value pairs",
		},
		{
			name:        "a pair repeated within one value is rejected",
			engine:      PostgresEngine,
			host:        "localhost",
			connParams:  []string{"sslmode=require,sslmode=disable"},
			expectedErr: `connection parameter "sslmode" is specified more than once`,
		},
		{
			name:       "empty conn param values are ignored",
			engine:     PostgresEngine,
			host:       "localhost",
			database:   "testdb",
			connParams: []string{"", "sslmode=require"},
			expected:   "postgres://localhost:5432/testdb?sslmode=require",
		},
		{
			name:        "postgres rejects a password without a username",
			engine:      PostgresEngine,
			host:        "localhost",
			password:    "testpass",
			database:    "testdb",
			expectedErr: "--datastore-password requires --datastore-username",
		},
		{
			name:        "cockroachdb rejects a password without a username",
			engine:      CockroachEngine,
			host:        "localhost",
			password:    "testpass",
			expectedErr: "--datastore-password requires --datastore-username",
		},
		{
			name:        "mysql rejects a password without a username",
			engine:      MySQLEngine,
			host:        "localhost",
			password:    "testpass",
			expectedErr: "--datastore-password requires --datastore-username",
		},
		{
			name:        "postgres rejects a unix socket directory as the host",
			engine:      PostgresEngine,
			host:        "/var/run/postgresql",
			database:    "testdb",
			expectedErr: "--datastore-host must be a hostname or an IP address; use --datastore-conn-uri to connect through a unix socket",
		},
		{
			name:        "mysql rejects a unix socket path as the host",
			engine:      MySQLEngine,
			host:        "/var/run/mysqld/mysqld.sock",
			expectedErr: "--datastore-host must be a hostname or an IP address",
		},
		{
			name:       "a connection param value may contain an equals sign",
			engine:     PostgresEngine,
			host:       "localhost",
			database:   "testdb",
			connParams: []string{"application_name=role=primary"},
			expected:   "postgres://localhost:5432/testdb?application_name=role%3Dprimary",
		},
		{
			name:        "mysql rejects an invalid timeout",
			engine:      MySQLEngine,
			host:        "localhost",
			connParams:  []string{"timeout=soon"},
			expectedErr: `invalid value for connection parameter "timeout"`,
		},
		{
			name:        "mysql rejects the name of a custom tls config, since none are registered",
			engine:      MySQLEngine,
			host:        "localhost",
			connParams:  []string{"tls=custom"},
			expectedErr: `invalid value for connection parameter "tls"`,
		},
		{
			name:       "mysql reads tls and parseTime as the driver does",
			engine:     MySQLEngine,
			host:       "localhost",
			username:   "root",
			database:   "mydb",
			connParams: []string{"tls=Skip-Verify", "parseTime=True"},
			expected:   "root@tcp(localhost:3306)/mydb?parseTime=true&tls=skip-verify",
		},
		{
			name:        "a repeated connection param is rejected",
			engine:      PostgresEngine,
			host:        "localhost",
			connParams:  []string{"sslmode=require", "sslmode=disable"},
			expectedErr: `connection parameter "sslmode" is specified more than once`,
		},
		{
			name:        "unsupported engine returns an error",
			engine:      MemoryEngine,
			host:        "localhost",
			port:        "1234",
			username:    "user",
			password:    "pass",
			database:    "db",
			expectedErr: `datastore engine "memory" does not support granular connection parameters`,
		},
		{
			name:     "postgres with special characters in credentials",
			engine:   PostgresEngine,
			host:     "localhost",
			port:     "5432",
			username: "user@domain",
			password: "pass@word:with/special",
			database: "testdb",
			expected: "postgres://user%40domain:pass%40word%3Awith%2Fspecial@localhost:5432/testdb",
		},
		{
			name:     "postgres with a space in the password",
			engine:   PostgresEngine,
			host:     "localhost",
			port:     "5432",
			username: "testuser",
			password: "pass word",
			database: "testdb",
			// url.QueryEscape would encode the space as "+", which userinfo reads literally.
			expected: "postgres://testuser:pass%20word@localhost:5432/testdb",
		},
		{
			name:     "mysql credentials are written verbatim",
			engine:   MySQLEngine,
			host:     "localhost",
			port:     "3306",
			username: "user@domain",
			password: "pass@word:with/special",
			database: "mydb",
			// The MySQL DSN is not a URL and the driver does not percent-decode,
			// so encoding the credentials here would change them.
			expected: "user@domain:pass@word:with/special@tcp(localhost:3306)/mydb?parseTime=true",
		},
		{
			name:     "postgres with an IPv6 host",
			engine:   PostgresEngine,
			host:     "::1",
			port:     "5432",
			username: "testuser",
			database: "testdb",
			expected: "postgres://testuser@[::1]:5432/testdb",
		},
		{
			name:     "mysql with an IPv6 host",
			engine:   MySQLEngine,
			host:     "::1",
			port:     "3306",
			username: "root",
			database: "mydb",
			expected: "root@tcp([::1]:3306)/mydb?parseTime=true",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := buildConnectionURI(tt.engine, tt.host, tt.port, tt.username, tt.password, tt.database, tt.connParams)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

// TestBuildConnectionURIParsesForDriver asserts that the URIs produced from granular
// parameters are actually understood by the drivers that consume them, including the
// credentials, which are the easiest part to encode incorrectly.
func TestBuildConnectionURIParsesForDriver(t *testing.T) {
	const (
		username = "user@domain"
		password = "pass@word:with/special"
	)

	t.Run("postgres", func(t *testing.T) {
		uri, err := buildConnectionURI(PostgresEngine, "localhost", "5432", username, password, "testdb", []string{"sslmode=require"})
		require.NoError(t, err)

		cfg, err := pgx.ParseConfig(uri)
		require.NoError(t, err)
		require.Equal(t, username, cfg.User)
		require.Equal(t, password, cfg.Password)
		require.Equal(t, "testdb", cfg.Database)
		require.Equal(t, "localhost", cfg.Host)
		require.Equal(t, uint16(5432), cfg.Port)
	})

	t.Run("mysql", func(t *testing.T) {
		dsn, err := buildConnectionURI(MySQLEngine, "localhost", "3306", username, password, "mydb", []string{"tls=true", "timeout=5s"})
		require.NoError(t, err)

		cfg, err := mysqldriver.ParseDSN(dsn)
		require.NoError(t, err)
		require.Equal(t, username, cfg.User)
		require.Equal(t, password, cfg.Passwd)
		require.Equal(t, "mydb", cfg.DBName)
		require.Equal(t, "localhost:3306", cfg.Addr)
		require.True(t, cfg.ParseTime)
		require.Equal(t, "true", cfg.TLSConfig)
		require.Equal(t, 5*time.Second, cfg.Timeout)
	})
}

// TestBuildConnectionURIAcceptsOnlyAllowedParams asserts that the connection params are
// an allowlist. A param that is not on it could redirect the connection (host,
// hostaddr, service), change the schema it works on (options), supply credentials
// (passfile, sslpassword), or do something else that the granular flags do not show.
func TestBuildConnectionURIAcceptsOnlyAllowedParams(t *testing.T) {
	allowed := map[string][]string{
		PostgresEngine:  {"sslmode=verify-full", "sslrootcert=/certs/ca.crt", "sslcert=/certs/tls.crt", "sslkey=/certs/tls.key", "sslsni=0", "application_name=spicedb", "connect_timeout=5", "default_query_exec_mode=exec"},
		CockroachEngine: {"sslmode=verify-full", "sslrootcert=/certs/ca.crt", "sslcert=/certs/tls.crt", "sslkey=/certs/tls.key", "sslsni=0", "application_name=spicedb", "connect_timeout=5", "default_query_exec_mode=exec"},
		MySQLEngine:     {"tls=true", "parseTime=true", "timeout=5s", "readTimeout=5s", "writeTimeout=5s"},
	}
	for engine, params := range allowed {
		for _, param := range params {
			t.Run(engine+"/allowed/"+param, func(t *testing.T) {
				_, err := buildConnectionURI(engine, "localhost", "", "testuser", "", "testdb", []string{param})
				require.NoError(t, err)
			})
		}
	}

	rejected := map[string][]string{
		PostgresEngine: {
			// The target and credentials, which the granular flags set.
			"host", "hostaddr", "port", "user", "password", "dbname", "database",
			// Settings read from a file, or that select what is read from one.
			"service", "servicefile", "passfile", "sslpassword",
			// Settings that change which server or schema is used.
			"options", "search_path", "target_session_attrs",
			// Keys are case-sensitive, so these are not the allowed or the dangerous ones.
			"SSLMODE", "SslRootCert", "Host", "OPTIONS",
			// Aliases and options that are simply not on the list.
			"ssl", "sslcertmode", "krbsrvname", "pool_max_conns", "statement_cache_capacity",
		},
		MySQLEngine: {
			"strict", "allowAllFiles", "allowCleartextPasswords", "multiStatements", "interpolateParams",
			"serverPubKey", "charset", "loc", "sql_mode",
			"TLS", "parsetime", "Timeout",
		},
	}
	rejected[CockroachEngine] = rejected[PostgresEngine]
	for engine, keys := range rejected {
		for _, key := range keys {
			t.Run(engine+"/rejected/"+key, func(t *testing.T) {
				_, err := buildConnectionURI(engine, "staging", "", "testuser", "", "testdb", []string{key + "=some-value"})
				require.EqualError(t, err, fmt.Sprintf("connection parameter %q is not supported with --datastore-conn-param; use --datastore-conn-uri instead", key))
			})
		}
	}
}

// TestBuildConnectionURIParamsCannotChangeTheTarget asserts, through the drivers' own
// parsers, that every allowed param together leaves the target and credentials as the
// granular flags set them.
func TestBuildConnectionURIParamsCannotChangeTheTarget(t *testing.T) {
	t.Run("postgres", func(t *testing.T) {
		uri, err := buildConnectionURI(PostgresEngine, "db.example.com", "6432", "testuser", "testpass", "testdb", []string{
			"sslmode=disable", "sslsni=0", "application_name=Spice DB+1", "connect_timeout=5", "default_query_exec_mode=exec",
		})
		require.NoError(t, err)

		cfg, err := pgx.ParseConfig(uri)
		require.NoError(t, err)
		require.Equal(t, "db.example.com", cfg.Host)
		require.Equal(t, uint16(6432), cfg.Port)
		require.Equal(t, "testuser", cfg.User)
		require.Equal(t, "testpass", cfg.Password)
		require.Equal(t, "testdb", cfg.Database)
		require.Empty(t, cfg.Fallbacks)
		require.Equal(t, map[string]string{"application_name": "Spice DB+1"}, cfg.RuntimeParams)
		require.Equal(t, 5*time.Second, cfg.ConnectTimeout)
		require.Equal(t, pgx.QueryExecModeExec, cfg.DefaultQueryExecMode)
	})

	t.Run("mysql", func(t *testing.T) {
		dsn, err := buildConnectionURI(MySQLEngine, "db.example.com", "3307", "root", "rootpass", "mydb", []string{
			"tls=preferred", "parseTime=1", "timeout=5s", "readTimeout=6s", "writeTimeout=7s",
		})
		require.NoError(t, err)

		cfg, err := mysqldriver.ParseDSN(dsn)
		require.NoError(t, err)
		require.Equal(t, "tcp", cfg.Net)
		require.Equal(t, "db.example.com:3307", cfg.Addr)
		require.Equal(t, "root", cfg.User)
		require.Equal(t, "rootpass", cfg.Passwd)
		require.Equal(t, "mydb", cfg.DBName)
		require.Empty(t, cfg.Params)
		require.Equal(t, "preferred", cfg.TLSConfig)
		require.True(t, cfg.ParseTime)
	})
}

// TestBuildMySQLDSNValuesCannotAddParams asserts that a value cannot smuggle a second
// DSN parameter past the allowlist.
func TestBuildMySQLDSNValuesCannotAddParams(t *testing.T) {
	for _, param := range []string{
		"tls=true&allowAllFiles=true",
		"timeout=5s&allowAllFiles=true",
		"parseTime=true&strict=true",
	} {
		t.Run(param, func(t *testing.T) {
			_, err := buildConnectionURI(MySQLEngine, "localhost", "", "root", "", "mydb", []string{param})
			require.ErrorContains(t, err, "invalid value for connection parameter")
		})
	}
}

// TestParseMySQLDSNTurnsDriverPanicsIntoErrors asserts that a parameter the driver
// panics on cannot crash the process, whether or not it is rejected beforehand.
func TestParseMySQLDSNTurnsDriverPanicsIntoErrors(t *testing.T) {
	require.Panics(t, func() { _, _ = mysqldriver.ParseDSN("/?strict=false") })

	cfg, err := parseMySQLDSN("/?strict=false")
	require.ErrorContains(t, err, "the MySQL driver rejected the connection parameters")
	require.Nil(t, cfg)
}

// TestBuildConnectionURIErrorsOmitValues asserts that a rejected connection param is
// identified by key or position only, since its value can be a secret.
func TestBuildConnectionURIErrorsOmitValues(t *testing.T) {
	const secret = "s3cr3t-value"

	for name, tc := range map[string]struct {
		engine string
		param  string
	}{
		"no separator":             {PostgresEngine, secret},
		"unsupported postgres key": {PostgresEngine, "password=" + secret},
		"unsupported mysql key":    {MySQLEngine, "loc=" + secret},
		"invalid mysql bool":       {MySQLEngine, "parseTime=" + secret},
		"invalid mysql tls":        {MySQLEngine, "tls=" + secret},
		"invalid mysql timeout":    {MySQLEngine, "timeout=" + secret},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := buildConnectionURI(tc.engine, "localhost", "", "testuser", "", "testdb", []string{tc.param})
			require.Error(t, err)
			require.NotContains(t, err.Error(), secret)
		})
	}
}

//nolint:gosec // the credentials below are fixtures, not real secrets
func TestConnectionURI(t *testing.T) {
	tests := []struct {
		name        string
		config      *Config
		expectedURI string
		expectedErr string
	}{
		{
			name:        "no uri and no granular params leaves the uri empty",
			config:      &Config{Engine: PostgresEngine},
			expectedURI: "",
		},
		{
			name:        "uri alone is left untouched",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://user:pass@example.com:5432/spicedb"},
			expectedURI: "postgres://user:pass@example.com:5432/spicedb",
		},
		{
			name:        "granular params alone build the uri",
			config:      &Config{Engine: PostgresEngine, Host: "localhost", Username: "testuser", Password: "testpass", Database: "testdb"},
			expectedURI: "postgres://testuser:testpass@localhost:5432/testdb",
		},
		{
			name:        "uri and host together are rejected",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://example.com/spicedb", Host: "localhost"},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-host",
		},
		{
			name:        "uri and password together are rejected",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://example.com/spicedb", Password: "testpass"},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-password",
		},
		{
			name:        "uri and conn params together are rejected",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://example.com/spicedb", ConnParams: []string{"sslmode=require"}},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-conn-param",
		},
		{
			name:        "every conflicting flag is named",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://example.com/spicedb", Host: "localhost", Port: "5432", Username: "u", Password: "p", Database: "d", ConnParams: []string{"sslmode=require"}},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-host, --datastore-port, --datastore-username, --datastore-password, --datastore-database, --datastore-conn-param",
		},
		{
			name:        "empty granular values are treated as unset",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://example.com/spicedb", Host: "", Password: "", ConnParams: []string{""}},
			expectedURI: "postgres://example.com/spicedb",
		},
		{
			name:        "uri and a malformed conn param together are rejected",
			config:      &Config{Engine: PostgresEngine, URI: "postgres://example.com/spicedb", ConnParams: []string{"sslmode"}},
			expectedErr: "cannot specify both --datastore-conn-uri and --datastore-conn-param",
		},
		{
			name:        "granular params without a host are rejected",
			config:      &Config{Engine: PostgresEngine, Username: "testuser", Password: "testpass"},
			expectedErr: "--datastore-host is required when configuring the connection with --datastore-username, --datastore-password",
		},
		{
			name:        "an engine without granular support is rejected",
			config:      &Config{Engine: SpannerEngine, Host: "localhost"},
			expectedErr: `datastore engine "spanner" does not support granular connection parameters`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uri, err := ConnectionURI(tt.config)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expectedURI, uri)
		})
	}
}

func TestNewDatastoreRejectsURIWithGranularParams(t *testing.T) {
	_, err := NewDatastore(t.Context(),
		WithEngine(MemoryEngine),
		WithURI("memory://test"),
		WithHost("localhost"),
	)
	require.ErrorContains(t, err, "cannot specify both --datastore-conn-uri and --datastore-host")
}

func TestNewDatastoreRejectsUnsupportedEngineForGranularParams(t *testing.T) {
	_, err := NewDatastore(t.Context(),
		WithEngine(MemoryEngine),
		WithHost("localhost"),
	)
	require.ErrorContains(t, err, `datastore engine "memory" does not support granular connection parameters`)
}

func TestNewDatastoreAcceptsConnParamsOptionOnDefaultConfig(t *testing.T) {
	_, err := NewDatastore(t.Context(),
		WithEngine(MemoryEngine),
		WithHost("localhost"),
		WithConnParams("sslmode=require"),
	)
	require.ErrorContains(t, err, `datastore engine "memory" does not support granular connection parameters`)
}

// TestGranularFlagsFromEnvironmentAreValidated asserts that a malformed value supplied
// through the environment is reported rather than dropped, which would leave the
// connection without an option such as sslmode.
func TestGranularFlagsFromEnvironmentAreValidated(t *testing.T) {
	t.Setenv("SPICEDB_DATASTORE_HOST", "db.example.com")
	t.Setenv("SPICEDB_DATASTORE_CONN_PARAM", "sslmode")

	cmd := &cobra.Command{Use: "test"}
	opts := DefaultDatastoreConfig()
	require.NoError(t, RegisterDatastoreFlags(cmd.Flags(), opts))
	require.NoError(t, cmd.Flags().Parse([]string{"--datastore-engine=postgres"}))
	require.NoError(t, cobrautil.SyncViperPreRunE("spicedb")(cmd, nil))

	_, err := ConnectionURI(opts)
	require.ErrorContains(t, err, "--datastore-conn-param value 1 must be a comma-separated list of key=value pairs")
}

// TestConnParamsFromEnvironmentAreSplitOnCommas asserts that one environment variable
// can carry several connection params, each of which reaches the driver.
func TestConnParamsFromEnvironmentAreSplitOnCommas(t *testing.T) {
	t.Setenv("SPICEDB_DATASTORE_HOST", "db.example.com")
	t.Setenv("SPICEDB_DATASTORE_CONN_PARAM", "application_name=spicedb,sslmode=disable")

	cmd := &cobra.Command{Use: "test"}
	opts := DefaultDatastoreConfig()
	require.NoError(t, RegisterDatastoreFlags(cmd.Flags(), opts))
	require.NoError(t, cmd.Flags().Parse([]string{"--datastore-engine=postgres"}))
	require.NoError(t, cobrautil.SyncViperPreRunE("spicedb")(cmd, nil))

	uri, err := ConnectionURI(opts)
	require.NoError(t, err)
	require.Equal(t, "postgres://db.example.com:5432?application_name=spicedb&sslmode=disable", uri)

	cfg, err := pgx.ParseConfig(uri)
	require.NoError(t, err)
	require.Equal(t, "spicedb", cfg.RuntimeParams["application_name"])
	require.Nil(t, cfg.TLSConfig, "sslmode=disable must reach the driver")
}

func TestGranularFlagsFromEnvironmentConflictWithURI(t *testing.T) {
	t.Setenv("SPICEDB_DATASTORE_CONN_URI", "postgres://example.com/spicedb")
	t.Setenv("SPICEDB_DATASTORE_HOST", "db.example.com")

	cmd := &cobra.Command{Use: "test"}
	opts := DefaultDatastoreConfig()
	require.NoError(t, RegisterDatastoreFlags(cmd.Flags(), opts))
	require.NoError(t, cmd.Flags().Parse([]string{"--datastore-engine=postgres"}))
	require.NoError(t, cobrautil.SyncViperPreRunE("spicedb")(cmd, nil))

	_, err := ConnectionURI(opts)
	require.ErrorContains(t, err, "cannot specify both --datastore-conn-uri and --datastore-host")
}

func TestRegisterDatastoreFlagsIncludesGranularFlags(t *testing.T) {
	flagSet := pflag.NewFlagSet("test", pflag.ContinueOnError)
	opts := DefaultDatastoreConfig()
	require.NoError(t, RegisterDatastoreFlagsWithPrefix(flagSet, "", opts))

	for _, name := range []string{
		"datastore-host",
		"datastore-port",
		"datastore-username",
		"datastore-password",
		"datastore-database",
		"datastore-conn-param",
	} {
		require.NotNil(t, flagSet.Lookup(name), "expected flag %s to be registered", name)
	}

	require.NoError(t, flagSet.Parse([]string{
		"--datastore-engine=postgres",
		"--datastore-host=db.example.com",
		"--datastore-port=6432",
		"--datastore-username=spicedb",
		"--datastore-password=secret",
		"--datastore-database=spicedb",
		"--datastore-conn-param=sslmode=require",
	}))

	uri, err := ConnectionURI(opts)
	require.NoError(t, err)
	require.Equal(t, "postgres://spicedb:secret@db.example.com:6432/spicedb?sslmode=require", uri)
}
