package datastore

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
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
			name:       "mysql reads tls and parseTime as the driver does",
			engine:     MySQLEngine,
			host:       "localhost",
			username:   "root",
			database:   "mydb",
			connParams: []string{"tls=Skip-Verify", "parseTime=True"},
			expected:   "root@tcp(localhost:3306)/mydb?parseTime=true&tls=skip-verify",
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
			result, _, err := buildConnectionURI(tt.engine, tt.host, tt.port, tt.username, tt.password, tt.database, tt.connParams)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

// TestBuildConnectionURIValidatesFields asserts that each granular value is checked as
// what it is before anything is built from it, so that none of them can add a second
// server, change the database, or be left for the driver to take from the environment.
//
//nolint:gosec // the credentials below are fixtures, not real secrets
func TestBuildConnectionURIValidatesFields(t *testing.T) {
	const (
		invalidHost = "--datastore-host must be a single hostname or IP address, without a port"
		invalidPort = "--datastore-port must be a number from 1 to 65535"

		invalidUsername = "--datastore-username must not contain control or invisible formatting characters"
		invalidDatabase = "--datastore-database must not contain control or invisible formatting characters"
	)

	type fields struct {
		engine, host, port, username, password, database string
	}
	valid := func(change func(f *fields)) fields {
		f := fields{engine: PostgresEngine, host: "localhost", username: "testuser", database: "testdb"}
		change(&f)
		return f
	}

	tests := []struct {
		name        string
		fields      fields
		expected    string
		expectedErr string
	}{
		{name: "a hostname with underscores, dots and dashes", fields: valid(func(f *fields) { f.host = "db_1.internal-svc.example.com" }), expected: "postgres://testuser@db_1.internal-svc.example.com:5432/testdb"},
		{name: "an IPv4 address", fields: valid(func(f *fields) { f.host = "192.168.1.10" }), expected: "postgres://testuser@192.168.1.10:5432/testdb"},
		{name: "a bare IPv6 address", fields: valid(func(f *fields) { f.host = "2001:db8::1" }), expected: "postgres://testuser@[2001:db8::1]:5432/testdb"},
		{name: "a bracketed IPv6 address", fields: valid(func(f *fields) { f.host = "[2001:db8::1]" }), expected: "postgres://testuser@[2001:db8::1]:5432/testdb"},
		{name: "a bracketed IPv6 address for mysql", fields: valid(func(f *fields) { f.engine, f.host = MySQLEngine, "[::1]" }), expected: "testuser@tcp([::1]:3306)/testdb?parseTime=true"},
		{name: "a list of hosts", fields: valid(func(f *fields) { f.host = "staging,prod" }), expectedErr: invalidHost},
		{name: "a host with a port", fields: valid(func(f *fields) { f.host = "staging:5432" }), expectedErr: invalidHost},
		{name: "a unix socket directory", fields: valid(func(f *fields) { f.host = "/var/run/postgresql" }), expectedErr: invalidHost},
		{name: "a unix socket path for mysql", fields: valid(func(f *fields) { f.engine, f.host = MySQLEngine, "/var/run/mysqld/mysqld.sock" }), expectedErr: invalidHost},
		{name: "a host with userinfo", fields: valid(func(f *fields) { f.host = "admin@staging" }), expectedErr: invalidHost},
		{name: "a host with a query", fields: valid(func(f *fields) { f.host = "staging?host=prod" }), expectedErr: invalidHost},
		{name: "a host with a fragment", fields: valid(func(f *fields) { f.host = "staging#prod" }), expectedErr: invalidHost},
		{name: "a host with a space", fields: valid(func(f *fields) { f.host = "staging prod" }), expectedErr: invalidHost},
		{name: "a host with leading whitespace", fields: valid(func(f *fields) { f.host = " staging" }), expectedErr: invalidHost},
		{name: "a host with a line break", fields: valid(func(f *fields) { f.host = "staging\nprod" }), expectedErr: invalidHost},
		{name: "a bracketed hostname", fields: valid(func(f *fields) { f.host = "[staging]" }), expectedErr: invalidHost},
		{name: "an unterminated bracket", fields: valid(func(f *fields) { f.host = "[::1" }), expectedErr: invalidHost},
		{name: "an IPv6 address with a zone", fields: valid(func(f *fields) { f.host = "fe80::1%eth0" }), expectedErr: invalidHost},

		{name: "the highest port", fields: valid(func(f *fields) { f.port = "65535" }), expected: "postgres://testuser@localhost:65535/testdb"},
		{name: "a port with a leading zero is normalized", fields: valid(func(f *fields) { f.port = "05432" }), expected: "postgres://testuser@localhost:5432/testdb"},
		{name: "a port that adds a second server", fields: valid(func(f *fields) { f.port = "5432,prod:5432" }), expectedErr: invalidPort},
		{name: "a port that adds a unix socket", fields: valid(func(f *fields) { f.port = "5432,/var/run/postgresql:5432" }), expectedErr: invalidPort},
		{name: "a service name as the port", fields: valid(func(f *fields) { f.engine, f.port = MySQLEngine, "http" }), expectedErr: invalidPort},
		{name: "port zero", fields: valid(func(f *fields) { f.port = "0" }), expectedErr: invalidPort},
		{name: "a port above the range", fields: valid(func(f *fields) { f.port = "65536" }), expectedErr: invalidPort},
		{name: "a negative port", fields: valid(func(f *fields) { f.port = "-1" }), expectedErr: invalidPort},
		{name: "a port with whitespace", fields: valid(func(f *fields) { f.port = "5432 " }), expectedErr: invalidPort},

		{name: "no username", fields: valid(func(f *fields) { f.username = "" }), expectedErr: "--datastore-username is required with --datastore-host"},
		{name: "a blank username", fields: valid(func(f *fields) { f.username = "  " }), expectedErr: "--datastore-username is required with --datastore-host"},
		{name: "a password without a username", fields: valid(func(f *fields) { f.username, f.password = "", "testpass" }), expectedErr: "--datastore-username is required with --datastore-host"},
		{name: "a password without a username for mysql", fields: valid(func(f *fields) { f.engine, f.username, f.password = MySQLEngine, "", "testpass" }), expectedErr: "--datastore-username is required with --datastore-host"},
		{name: "a username with a control character", fields: valid(func(f *fields) { f.username = "test\nuser" }), expectedErr: invalidUsername},

		{name: "no database", fields: valid(func(f *fields) { f.database = "" }), expectedErr: "--datastore-database is required with --datastore-host"},
		{name: "no database for mysql", fields: valid(func(f *fields) { f.engine, f.database = MySQLEngine, "" }), expectedErr: "--datastore-database is required with --datastore-host"},
		{name: "a database with a control character", fields: valid(func(f *fields) { f.database = "test\x00db" }), expectedErr: invalidDatabase},
		{name: "a database with a leading slash", fields: valid(func(f *fields) { f.database = "/archive" }), expectedErr: "--datastore-database must not contain a slash"},
		{name: "a database that is only a slash", fields: valid(func(f *fields) { f.database = "/" }), expectedErr: "--datastore-database must not contain a slash"},
		{name: "a cockroachdb database with a slash", fields: valid(func(f *fields) { f.engine, f.database = CockroachEngine, "a/b" }), expectedErr: "--datastore-database must not contain a slash"},
		{name: "a mysql database with a slash is escaped", fields: valid(func(f *fields) { f.engine, f.database = MySQLEngine, "a/b" }), expected: "testuser@tcp(localhost:3306)/a%2Fb?parseTime=true"},

		{name: "a username with a no-break space", fields: valid(func(f *fields) { f.username = "test\u00a0user" }), expected: "postgres://test%C2%A0user@localhost:5432/testdb"},
		{name: "a database with a no-break space", fields: valid(func(f *fields) { f.database = "test\u00a0db" }), expected: "postgres://testuser@localhost:5432/test%C2%A0db"},
		{name: "a mysql username with a no-break space", fields: valid(func(f *fields) { f.engine, f.username = MySQLEngine, "test\u00a0user" }), expected: "test\u00a0user@tcp(localhost:3306)/testdb?parseTime=true"},
		{name: "a username with a C1 control character", fields: valid(func(f *fields) { f.username = "test\u0085user" }), expectedErr: invalidUsername},
		{name: "a username with a line separator", fields: valid(func(f *fields) { f.username = "test\u2028user" }), expectedErr: invalidUsername},
		{name: "a database with a paragraph separator", fields: valid(func(f *fields) { f.database = "test\u2029db" }), expectedErr: invalidDatabase},
		{name: "a username with a zero-width space", fields: valid(func(f *fields) { f.username = "test\u200buser" }), expectedErr: invalidUsername},
		{name: "a database with a right-to-left override", fields: valid(func(f *fields) { f.database = "test\u202edb" }), expectedErr: invalidDatabase},
		{name: "a mysql database with a zero-width joiner", fields: valid(func(f *fields) { f.engine, f.database = MySQLEngine, "test\u200ddb" }), expectedErr: invalidDatabase},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := tt.fields
			uri, _, err := buildConnectionURI(f.engine, f.host, f.port, f.username, f.password, f.database, nil)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, uri)
		})
	}
}

// TestBuildConnectionURIConnParams covers the syntax of the connection params and the
// validation of their values.
func TestBuildConnectionURIConnParams(t *testing.T) {
	const (
		notAList  = "must be a comma-separated list of key=value pairs; wrap a pair that contains a comma in double quotes"
		lineBreak = "--datastore-conn-param value 1 must not contain a line break"
	)

	tests := []struct {
		name        string
		engine      string
		connParams  []string
		expected    string
		expectedErr string
	}{
		{name: "several comma-separated pairs in one value", engine: PostgresEngine, connParams: []string{"application_name=spicedb,sslmode=require", "connect_timeout=5"}, expected: "postgres://testuser@localhost:5432/testdb?application_name=spicedb&connect_timeout=5&sslmode=require"},
		{name: "a quoted pair keeps its comma", engine: PostgresEngine, connParams: []string{`"application_name=spicedb,primary",sslmode=require`}, expected: "postgres://testuser@localhost:5432/testdb?application_name=spicedb%2Cprimary&sslmode=require"},
		{name: "a value may contain an equals sign", engine: PostgresEngine, connParams: []string{"application_name=role=primary"}, expected: "postgres://testuser@localhost:5432/testdb?application_name=role%3Dprimary"},
		{name: "empty values of the flag are ignored", engine: PostgresEngine, connParams: []string{"", "sslmode=require"}, expected: "postgres://testuser@localhost:5432/testdb?sslmode=require"},

		{name: "a pair without a separator", engine: PostgresEngine, connParams: []string{"sslmode=require", "sslmode"}, expectedErr: "--datastore-conn-param value 2 " + notAList},
		{name: "a pair without a key", engine: PostgresEngine, connParams: []string{"=require"}, expectedErr: "--datastore-conn-param value 1 " + notAList},
		{name: "an unquoted comma inside a value", engine: PostgresEngine, connParams: []string{"application_name=spicedb,primary"}, expectedErr: "--datastore-conn-param value 1 " + notAList},
		{name: "a trailing comma", engine: PostgresEngine, connParams: []string{"sslmode=require,"}, expectedErr: "--datastore-conn-param value 1 " + notAList},
		{name: "an unterminated quote", engine: PostgresEngine, connParams: []string{`"application_name=client,sslmode=verify-full`}, expectedErr: "--datastore-conn-param value 1 is not a comma-separated list of key=value pairs"},
		{name: "a quote inside an unquoted pair", engine: PostgresEngine, connParams: []string{`application_name="client"`}, expectedErr: "--datastore-conn-param value 1 is not a comma-separated list of key=value pairs"},
		{name: "a line break between pairs", engine: PostgresEngine, connParams: []string{"sslmode=require\napplication_name=client"}, expectedErr: lineBreak},
		{name: "a pair surrounded by line breaks", engine: PostgresEngine, connParams: []string{"\nsslmode=require\n\n"}, expectedErr: lineBreak},
		{name: "a pair followed by a carriage return", engine: PostgresEngine, connParams: []string{"sslmode=require\r"}, expectedErr: lineBreak},
		{name: "a line break inside a quoted pair", engine: PostgresEngine, connParams: []string{"\"application_name=spice\ndb\""}, expectedErr: lineBreak},
		{name: "only a line break", engine: MySQLEngine, connParams: []string{"\n"}, expectedErr: lineBreak},
		{name: "whitespace before a key", engine: PostgresEngine, connParams: []string{"application_name=spicedb, sslmode=require"}, expectedErr: `connection parameter " sslmode" is not supported with --datastore-conn-param`},
		{name: "whitespace after a key", engine: PostgresEngine, connParams: []string{"sslmode =require"}, expectedErr: `connection parameter "sslmode " is not supported with --datastore-conn-param`},
		{name: "a pair repeated within one value", engine: PostgresEngine, connParams: []string{"sslmode=require,sslmode=disable"}, expectedErr: `connection parameter "sslmode" is specified more than once`},
		{name: "a pair repeated across values", engine: PostgresEngine, connParams: []string{"sslmode=require", "sslmode=disable"}, expectedErr: `connection parameter "sslmode" is specified more than once`},

		{name: "an empty postgres value", engine: PostgresEngine, connParams: []string{"sslmode="}, expectedErr: `connection parameter "sslmode" must have a value`},
		{name: "an empty mysql value", engine: MySQLEngine, connParams: []string{"tls="}, expectedErr: `connection parameter "tls" must have a value`},
		{name: "an unknown sslmode", engine: PostgresEngine, connParams: []string{"sslmode=verify"}, expectedErr: `invalid value for connection parameter "sslmode"`},
		{name: "a differently-cased sslmode value", engine: CockroachEngine, connParams: []string{"sslmode=Require"}, expectedErr: `invalid value for connection parameter "sslmode"`},
		{name: "an unknown sslsni", engine: PostgresEngine, connParams: []string{"sslsni=true"}, expectedErr: `invalid value for connection parameter "sslsni"`},
		{name: "an unknown default_query_exec_mode", engine: PostgresEngine, connParams: []string{"default_query_exec_mode=fast"}, expectedErr: `invalid value for connection parameter "default_query_exec_mode"`},
		{name: "a zero connect_timeout", engine: PostgresEngine, connParams: []string{"connect_timeout=0"}, expectedErr: `invalid value for connection parameter "connect_timeout"`},
		{name: "a negative connect_timeout", engine: PostgresEngine, connParams: []string{"connect_timeout=-5"}, expectedErr: `invalid value for connection parameter "connect_timeout"`},
		{name: "a connect_timeout with a unit", engine: PostgresEngine, connParams: []string{"connect_timeout=5s"}, expectedErr: `invalid value for connection parameter "connect_timeout"`},
		{name: "a connect_timeout that overflows a duration", engine: PostgresEngine, connParams: []string{"connect_timeout=9223372036854775807"}, expectedErr: `invalid value for connection parameter "connect_timeout"`},
		{name: "an application_name with a control character", engine: PostgresEngine, connParams: []string{"application_name=spice\tdb"}, expectedErr: `invalid value for connection parameter "application_name"`},
		{name: "a file path with a control character", engine: PostgresEngine, connParams: []string{"sslrootcert=/certs/ca\x00.crt"}, expectedErr: `invalid value for connection parameter "sslrootcert"`},

		{name: "an invalid mysql timeout", engine: MySQLEngine, connParams: []string{"timeout=soon"}, expectedErr: `invalid value for connection parameter "timeout"`},
		{name: "a negative mysql timeout", engine: MySQLEngine, connParams: []string{"timeout=-1s"}, expectedErr: `invalid value for connection parameter "timeout"`},
		{name: "a zero mysql readTimeout", engine: MySQLEngine, connParams: []string{"readTimeout=0s"}, expectedErr: `invalid value for connection parameter "readTimeout"`},
		{name: "a negative mysql writeTimeout", engine: MySQLEngine, connParams: []string{"writeTimeout=-5m"}, expectedErr: `invalid value for connection parameter "writeTimeout"`},
		{name: "the name of a custom mysql tls config, since none are registered", engine: MySQLEngine, connParams: []string{"tls=custom"}, expectedErr: `invalid value for connection parameter "tls"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uri, _, err := buildConnectionURI(tt.engine, "localhost", "", "testuser", "", "testdb", tt.connParams)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, uri)
		})
	}
}

// TestBuildConnectionURIIgnoresOrRejectsThePostgresEnvironment asserts that nothing the
// connection uses is taken from the PG* environment variables that pgx reads: the ones
// that the granular flags set are overridden, and the ones that would add a session
// setting are reported.
func TestBuildConnectionURIIgnoresOrRejectsThePostgresEnvironment(t *testing.T) {
	build := func() (string, string, error) {
		return buildConnectionURI(PostgresEngine, "db.example.com", "", "testuser", "", "testdb", []string{"sslmode=disable"})
	}

	t.Run("target and credentials are not taken from the environment", func(t *testing.T) {
		t.Setenv("PGHOST", "prod.example.com")
		t.Setenv("PGPORT", "6432")
		t.Setenv("PGUSER", "admin")
		t.Setenv("PGDATABASE", "archive")

		uri, target, err := build()
		require.NoError(t, err)
		require.Equal(t, "postgres://testuser@db.example.com:5432/testdb?sslmode=disable", uri)
		require.Equal(t, "db.example.com:5432/testdb", target)

		cfg, err := pgx.ParseConfig(uri)
		require.NoError(t, err)
		require.Equal(t, "db.example.com", cfg.Host)
		require.Equal(t, uint16(5432), cfg.Port)
		require.Equal(t, "testuser", cfg.User)
		require.Equal(t, "testdb", cfg.Database)
		require.Empty(t, cfg.Fallbacks)
	})

	t.Run("a password may come from the environment", func(t *testing.T) {
		t.Setenv("PGPASSWORD", "from-the-environment")

		_, _, err := build()
		require.NoError(t, err)
	})

	for variable, setting := range map[string]string{
		"PGOPTIONS": "options",
		"PGAPPNAME": "application_name",
		"PGTZ":      "timezone",
	} {
		t.Run(variable+" is reported", func(t *testing.T) {
			t.Setenv(variable, "-c search_path=archive")

			_, _, err := build()
			require.EqualError(t, err, fmt.Sprintf("the Postgres driver would set %q from a PG* environment variable or a service file; unset it or use --datastore-conn-uri instead", setting))
		})
	}
}

// TestPostgresReadBackDoesNotDependOnTLSSettings asserts that the check of the built URI
// against the driver gives the same answer for every combination of the TLS connection
// params and the PGSSL* environment variables, without reading any of the files they
// name. The TLS settings cannot change the server, user or database, so the URI must be
// accepted every time, and what pgx makes of it must be the server the flags name.
func TestPostgresReadBackDoesNotDependOnTLSSettings(t *testing.T) {
	// Keep the developer's own PG* settings and ~/.postgresql out of the test.
	t.Setenv("HOME", t.TempDir())
	for _, variable := range []string{"PGHOST", "PGPORT", "PGUSER", "PGDATABASE", "PGPASSWORD", "PGPASSFILE", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS", "PGAPPNAME", "PGTZ", "PGSSLSNI", "PGSSLNEGOTIATION", "PGSSLPASSWORD", "PGTARGETSESSIONATTRS", "PGCONNECT_TIMEOUT"} {
		t.Setenv(variable, "")
	}

	certFile, keyFile := writeTestCertificate(t)
	missing := filepath.Join(t.TempDir(), "missing.pem")

	for _, files := range []struct {
		name            string
		ca, cert, key   string
		filesAreMissing bool
	}{
		{name: "files that exist", ca: certFile, cert: certFile, key: keyFile},
		{name: "files that do not exist", ca: missing, cert: missing, key: missing, filesAreMissing: true},
	} {
		t.Run(files.name, func(t *testing.T) {
			for _, sslmode := range []string{"", "disable", "allow", "prefer", "require", "verify-ca", "verify-full"} {
				for _, sslrootcert := range []string{"", "system", files.ca} {
					for _, clientCert := range []bool{false, true} {
						for _, envSSLMode := range []string{"", "disable", "verify-full"} {
							for _, envSSLRootCert := range []string{"", "system", files.ca} {
								for _, envSSLCert := range []string{"", files.cert} {
									for _, envSSLKey := range []string{"", files.key} {
										var connParams []string
										if sslmode != "" {
											connParams = append(connParams, "sslmode="+sslmode)
										}
										if sslrootcert != "" {
											connParams = append(connParams, "sslrootcert="+sslrootcert)
										}
										if clientCert {
											connParams = append(connParams, "sslcert="+files.cert, "sslkey="+files.key)
										}
										t.Setenv("PGSSLMODE", envSSLMode)
										t.Setenv("PGSSLROOTCERT", envSSLRootCert)
										t.Setenv("PGSSLCERT", envSSLCert)
										t.Setenv("PGSSLKEY", envSSLKey)
										description := fmt.Sprintf("conn params %q with PGSSLMODE=%q PGSSLROOTCERT=%q PGSSLCERT=%q PGSSLKEY=%q", connParams, envSSLMode, envSSLRootCert, envSSLCert, envSSLKey)

										uri, _, err := buildConnectionURI(PostgresEngine, "db.example.com", "6432", "testuser", "testpass", "testdb", connParams)
										require.NoError(t, err, description)

										cfg, err := pgx.ParseConfig(uri)
										if err != nil {
											// Only the TLS settings can be wrong, and only where a
											// file is missing or half of a client certificate is set.
											require.ErrorContains(t, err, "failed to configure TLS", description)
											require.True(t, files.filesAreMissing || (!clientCert && (envSSLCert == "") != (envSSLKey == "")), description)
											continue
										}
										require.Equal(t, "db.example.com", cfg.Host, description)
										require.Equal(t, uint16(6432), cfg.Port, description)
										require.Equal(t, "testuser", cfg.User, description)
										require.Equal(t, "testpass", cfg.Password, description)
										require.Equal(t, "testdb", cfg.Database, description)
										for _, fallback := range cfg.Fallbacks {
											require.Equal(t, "db.example.com", fallback.Host, description)
											require.Equal(t, uint16(6432), fallback.Port, description)
										}
									}
								}
							}
						}
					}
				}
			}
		})
	}
}

// writeTestCertificate writes a self-signed certificate and its key as PEM files.
func writeTestCertificate(t *testing.T) (certFile, keyFile string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	dir := t.TempDir()
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certFile, keyFile
}

// TestCheckPostgresURI asserts that a URI which pgx reads differently from the granular
// flags is rejected by the check itself, whatever the validation of the flags lets by.
func TestCheckPostgresURI(t *testing.T) {
	const (
		host     = "db.example.com"
		port     = uint16(5432)
		username = "testuser"
		password = "testpass"
		database = "testdb"
	)

	tests := []struct {
		name        string
		change      func(uri *url.URL, query url.Values)
		expectedErr string
	}{
		{name: "the URI the flags describe", change: func(*url.URL, url.Values) {}},
		{name: "another host", change: func(uri *url.URL, _ url.Values) { uri.Host = "prod.example.com:5432" }, expectedErr: "the value of --datastore-host is not what the Postgres driver would use"},
		{name: "another port", change: func(uri *url.URL, _ url.Values) { uri.Host = "db.example.com:6432" }, expectedErr: "the value of --datastore-port is not what the Postgres driver would use"},
		{name: "another username", change: func(uri *url.URL, _ url.Values) { uri.User = url.UserPassword("admin", password) }, expectedErr: "the value of --datastore-username is not what the Postgres driver would use"},
		{name: "another password", change: func(uri *url.URL, _ url.Values) { uri.User = url.UserPassword(username, "other") }, expectedErr: "the value of --datastore-password is not what the Postgres driver would use"},
		{name: "another database", change: func(uri *url.URL, _ url.Values) { uri.Path = "archive" }, expectedErr: "the value of --datastore-database is not what the Postgres driver would use"},
		{name: "a host in the query", change: func(_ *url.URL, query url.Values) { query.Set("host", "prod.example.com") }, expectedErr: "the value of --datastore-host is not what the Postgres driver would use"},
		{name: "a second server", change: func(uri *url.URL, _ url.Values) { uri.Host = "db.example.com:5432,prod.example.com:5432" }, expectedErr: "the Postgres driver would connect to more than one server"},
		{name: "a session setting", change: func(_ *url.URL, query url.Values) { query.Set("search_path", "archive") }, expectedErr: `the Postgres driver would set "search_path"`},
		{name: "a URI pgx cannot parse", change: func(uri *url.URL, _ url.Values) { uri.Host = "db.example.com:port" }, expectedErr: "the Postgres driver rejected the connection"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uri := url.URL{Scheme: "postgres", User: url.UserPassword(username, password), Host: "db.example.com:5432", Path: database}
			query := url.Values{"application_name": {"spicedb"}}
			tt.change(&uri, query)

			err := checkPostgresURI(uri, query, host, port, username, password, database)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestCheckMySQLDSN asserts that a DSN which the driver reads differently from the
// granular flags is rejected by the check itself, whatever the validation of the flags
// lets by.
func TestCheckMySQLDSN(t *testing.T) {
	const expectedAddr = "db.example.com:3306"

	tests := []struct {
		name        string
		dsn         string
		expectedErr string
	}{
		{name: "the DSN the flags describe", dsn: "testuser:testpass@tcp(db.example.com:3306)/testdb?parseTime=true"},
		{name: "another address", dsn: "testuser:testpass@tcp(prod.example.com:3306)/testdb", expectedErr: "the value of --datastore-host or --datastore-port cannot be represented in a MySQL DSN"},
		{name: "a unix socket", dsn: "testuser:testpass@unix(db.example.com:3306)/testdb", expectedErr: "the value of --datastore-host or --datastore-port cannot be represented in a MySQL DSN"},
		{name: "another username", dsn: "admin:testpass@tcp(db.example.com:3306)/testdb", expectedErr: "the value of --datastore-username cannot be represented in a MySQL DSN"},
		{name: "another password", dsn: "testuser:other@tcp(db.example.com:3306)/testdb", expectedErr: "the value of --datastore-password cannot be represented in a MySQL DSN"},
		{name: "another database", dsn: "testuser:testpass@tcp(db.example.com:3306)/archive", expectedErr: "the value of --datastore-database cannot be represented in a MySQL DSN"},
		{name: "a parameter the driver passes to the server", dsn: "testuser:testpass@tcp(db.example.com:3306)/testdb?sql_mode=ANSI", expectedErr: "the value of --datastore-conn-param cannot be represented in a MySQL DSN"},
		{name: "a DSN the driver panics on", dsn: "testuser:testpass@tcp(db.example.com:3306)/testdb?strict=false", expectedErr: "the granular connection parameters cannot be represented in a MySQL DSN"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkMySQLDSN(tt.dsn, expectedAddr, "testuser", "testpass", "testdb")
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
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
		uri, _, err := buildConnectionURI(PostgresEngine, "localhost", "5432", username, password, "testdb", []string{"sslmode=require"})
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
		dsn, _, err := buildConnectionURI(MySQLEngine, "localhost", "3306", username, password, "mydb", []string{"tls=true", "timeout=5s"})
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
				_, _, err := buildConnectionURI(engine, "localhost", "", "testuser", "", "testdb", []string{param})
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
				_, _, err := buildConnectionURI(engine, "staging", "", "testuser", "", "testdb", []string{key + "=some-value"})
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
		uri, _, err := buildConnectionURI(PostgresEngine, "db.example.com", "6432", "testuser", "testpass", "testdb", []string{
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
		dsn, _, err := buildConnectionURI(MySQLEngine, "db.example.com", "3307", "root", "rootpass", "mydb", []string{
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
			_, _, err := buildConnectionURI(MySQLEngine, "localhost", "", "root", "", "mydb", []string{param})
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
			_, _, err := buildConnectionURI(tc.engine, "localhost", "", "testuser", "", "testdb", []string{tc.param})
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
	t.Setenv("SPICEDB_DATASTORE_USERNAME", "spicedb")
	t.Setenv("SPICEDB_DATASTORE_DATABASE", "spicedb")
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
	t.Setenv("SPICEDB_DATASTORE_USERNAME", "spicedb")
	t.Setenv("SPICEDB_DATASTORE_DATABASE", "spicedb")
	t.Setenv("SPICEDB_DATASTORE_CONN_PARAM", "application_name=spicedb,sslmode=disable")

	cmd := &cobra.Command{Use: "test"}
	opts := DefaultDatastoreConfig()
	require.NoError(t, RegisterDatastoreFlags(cmd.Flags(), opts))
	require.NoError(t, cmd.Flags().Parse([]string{"--datastore-engine=postgres"}))
	require.NoError(t, cobrautil.SyncViperPreRunE("spicedb")(cmd, nil))

	uri, err := ConnectionURI(opts)
	require.NoError(t, err)
	require.Equal(t, "postgres://spicedb@db.example.com:5432/spicedb?application_name=spicedb&sslmode=disable", uri)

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
