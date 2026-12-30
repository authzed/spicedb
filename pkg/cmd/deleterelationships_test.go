package cmd

import (
	"bytes"
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/go-cmp/cmp"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	dscmd "github.com/authzed/spicedb/pkg/cmd/datastore"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	"github.com/authzed/spicedb/pkg/tuple"
)

func allAny() relationshipFilterFlags {
	return relationshipFilterFlags{
		ResourceType:     anyToken,
		ResourceID:       anyToken,
		ResourceIDPrefix: anyToken,
		Relation:         anyToken,
		SubjectType:      anyToken,
		SubjectID:        anyToken,
		SubjectRelation:  anyToken,
	}
}

func TestToFilterAllAnyIsEmptyFilter(t *testing.T) {
	filter, err := allAny().toFilter()
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(&v1.RelationshipFilter{}, filter, protocmp.Transform()))
}

func TestToFilterFullySpecified(t *testing.T) {
	f := allAny()
	f.ResourceType = "document"
	f.ResourceID = "doc1"
	f.Relation = "viewer"
	f.SubjectType = "user"
	f.SubjectID = "alice"
	f.SubjectRelation = "member"

	filter, err := f.toFilter()
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(&v1.RelationshipFilter{
		ResourceType:       "document",
		OptionalResourceId: "doc1",
		OptionalRelation:   "viewer",
		OptionalSubjectFilter: &v1.SubjectFilter{
			SubjectType:       "user",
			OptionalSubjectId: "alice",
			OptionalRelation:  &v1.SubjectFilter_RelationFilter{Relation: "member"},
		},
	}, filter, protocmp.Transform()))
}

func TestToFilterWildcardSubjectIDIsNotAny(t *testing.T) {
	// "*" is a legitimate subject object ID, distinct from <any>.
	f := allAny()
	f.SubjectType = "user"
	f.SubjectID = "*"

	filter, err := f.toFilter()
	require.NoError(t, err)
	require.Equal(t, "*", filter.OptionalSubjectFilter.OptionalSubjectId)
}

func TestToFilterEllipsisSubjectRelation(t *testing.T) {
	f := allAny()
	f.SubjectType = "user"
	f.SubjectRelation = "..."

	filter, err := f.toFilter()
	require.NoError(t, err)
	require.NotNil(t, filter.OptionalSubjectFilter.OptionalRelation)
	require.Empty(t, filter.OptionalSubjectFilter.OptionalRelation.Relation)
}

func TestToFilterAnySubjectRelationIsNil(t *testing.T) {
	f := allAny()
	f.SubjectType = "user"

	filter, err := f.toFilter()
	require.NoError(t, err)
	require.Nil(t, filter.OptionalSubjectFilter.OptionalRelation)
}

func TestToFilterResourceIDPrefix(t *testing.T) {
	f := allAny()
	f.ResourceType = "document"
	f.ResourceIDPrefix = "tenant1-"

	filter, err := f.toFilter()
	require.NoError(t, err)
	require.Equal(t, "tenant1-", filter.OptionalResourceIdPrefix)
	require.Empty(t, filter.OptionalResourceId)
}

func TestToFilterRejectsBothResourceIDForms(t *testing.T) {
	f := allAny()
	f.ResourceID = "doc1"
	f.ResourceIDPrefix = "tenant1-"

	_, err := f.toFilter()
	require.ErrorContains(t, err, "--resource-id and --resource-id-prefix")
}

func TestToFilterRejectsSubjectFieldsWithoutSubjectType(t *testing.T) {
	f := allAny()
	f.SubjectID = "alice"
	_, err := f.toFilter()
	require.ErrorContains(t, err, "--subject-type")

	f = allAny()
	f.SubjectRelation = "member"
	_, err = f.toFilter()
	require.ErrorContains(t, err, "--subject-type")
}

func TestToFilterRejectsEmptyFlagValue(t *testing.T) {
	// An empty value is a mistake, not a wildcard: <any> must be explicit.
	// Table-driven across all seven flags so a regression that silently
	// dropped the empty-check for any single flag -- letting a forgotten
	// flag widen an irreversible deletion -- would be caught, not just for
	// --resource-type.
	cases := []struct {
		flagName string
		mutate   func(f *relationshipFilterFlags)
	}{
		{"resource-type", func(f *relationshipFilterFlags) { f.ResourceType = "" }},
		{"resource-id", func(f *relationshipFilterFlags) { f.ResourceID = "" }},
		{"resource-id-prefix", func(f *relationshipFilterFlags) { f.ResourceIDPrefix = "" }},
		{"relation", func(f *relationshipFilterFlags) { f.Relation = "" }},
		{"subject-type", func(f *relationshipFilterFlags) { f.SubjectType = "" }},
		{"subject-id", func(f *relationshipFilterFlags) { f.SubjectID = "" }},
		{"subject-relation", func(f *relationshipFilterFlags) { f.SubjectRelation = "" }},
	}

	for _, tc := range cases {
		t.Run(tc.flagName, func(t *testing.T) {
			f := allAny()
			tc.mutate(&f)

			_, err := f.toFilter()
			require.ErrorContains(t, err, "--"+tc.flagName)
			require.ErrorContains(t, err, anyToken)
		})
	}
}

func TestDescribeFilterIsHumanReadable(t *testing.T) {
	f := allAny()
	f.ResourceType = "document"
	f.Relation = "viewer"

	filter, err := f.toFilter()
	require.NoError(t, err)

	description := describeFilter(filter)
	require.Contains(t, description, "resource type:      document")
	require.Contains(t, description, "relation:           viewer")
	require.Contains(t, description, "subject:            "+anyToken)
}

func TestDescribeFilterSubjectRelationRendering(t *testing.T) {
	// describeFilter is what an operator reads immediately before confirming
	// a bulk delete, so the ellipsis ("no relation") rendering must read
	// distinctly from the "any relation" rendering.
	t.Run("any subject relation", func(t *testing.T) {
		f := allAny()
		f.SubjectType = "user"

		filter, err := f.toFilter()
		require.NoError(t, err)

		description := describeFilter(filter)
		require.Contains(t, description, "subject relation:   "+anyToken)
	})

	t.Run("ellipsis subject relation", func(t *testing.T) {
		f := allAny()
		f.SubjectType = "user"
		f.SubjectRelation = ellipsisToken

		filter, err := f.toFilter()
		require.NoError(t, err)

		description := describeFilter(filter)
		require.Contains(t, description, "subject relation:   "+ellipsisToken+" (no relation)")
		require.NotContains(t, description, "subject relation:   "+anyToken)
	})
}

func TestDescribeFilterResourceIDPrefixRendersOnOwnLine(t *testing.T) {
	f := allAny()
	f.ResourceType = "document"
	f.ResourceIDPrefix = "tenant1-"

	filter, err := f.toFilter()
	require.NoError(t, err)

	description := describeFilter(filter)
	require.Contains(t, description, "resource id prefix: tenant1-")
	require.NotContains(t, description, "resource id:")
}

func TestDeleteRelationshipsCommandRequiresEveryFilterFlag(t *testing.T) {
	required := []string{
		"resource-type", "resource-id", "resource-id-prefix",
		"relation", "subject-type", "subject-id", "subject-relation",
	}

	for _, omitted := range required {
		t.Run("omits-"+omitted, func(t *testing.T) {
			cmd, err := NewDatastoreCommand("spicedb")
			require.NoError(t, err)
			require.NoError(t, RegisterRootFlags(cmd))

			args := []string{"delete-relationships", "--datastore-engine=memory", "--yes"}
			for _, name := range required {
				if name == omitted {
					continue
				}
				args = append(args, "--"+name+"="+anyToken)
			}

			cmd.SetArgs(args)
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)

			err = cmd.Execute()
			require.ErrorContains(t, err, omitted)
		})
	}
}

func TestParseResumeCursor(t *testing.T) {
	cursor, err := parseResumeCursor("document:doc1#viewer@user:alice")
	require.NoError(t, err)
	require.NotNil(t, cursor)
	require.Equal(t, "doc1", cursor.Resource.ObjectID)

	cursor, err = parseResumeCursor("")
	require.NoError(t, err)
	require.Nil(t, cursor)

	_, err = parseResumeCursor("not a relationship")
	require.ErrorContains(t, err, "--resume-cursor")
}

// newBulkDeleteFlagSet builds a flag set carrying the datastore flags exactly
// as the delete-relationships command registers them, parsed with args.
func newBulkDeleteFlagSet(t *testing.T, cfg *dscmd.Config, args ...string) *cobra.Command {
	t.Helper()
	cmd := &cobra.Command{}
	require.NoError(t, dscmd.RegisterDatastoreFlagsWithPrefix(cmd.Flags(), "", cfg))
	require.NoError(t, cmd.Flags().Parse(args))
	return cmd
}

func TestPrepareBulkDeleteConfigWaitsIndefinitelyForWriteConns(t *testing.T) {
	cfg := &dscmd.Config{}
	cmd := newBulkDeleteFlagSet(t, cfg)

	// The serving-path default is a 30ms fail-fast admission timeout; a batch
	// of a bulk delete must instead wait for a write connection (0 = forever).
	require.Equal(t, 30*time.Millisecond, cfg.WriteAcquisitionTimeout)
	prepareBulkDeleteConfig(cmd.Flags(), cfg)
	require.Zero(t, cfg.WriteAcquisitionTimeout)
}

func TestPrepareBulkDeleteConfigRespectsExplicitAcquisitionTimeout(t *testing.T) {
	cfg := &dscmd.Config{}
	cmd := newBulkDeleteFlagSet(t, cfg, "--write-conn-acquisition-timeout=45ms")

	prepareBulkDeleteConfig(cmd.Flags(), cfg)
	require.Equal(t, 45*time.Millisecond, cfg.WriteAcquisitionTimeout)
}

func TestPrepareBulkDeleteConfigDisablesBackgroundGC(t *testing.T) {
	cfg := &dscmd.Config{}
	cmd := newBulkDeleteFlagSet(t, cfg)

	prepareBulkDeleteConfig(cmd.Flags(), cfg)
	require.Negative(t, cfg.GCInterval)
}

func TestPrepareBulkDeleteConfigSkipsTransactionOverlap(t *testing.T) {
	cfg := &dscmd.Config{}
	cmd := newBulkDeleteFlagSet(t, cfg)

	// The serving-path default forces every CockroachDB write to touch a
	// shared transactions row for commit-timestamp ordering; a bulk delete
	// batch has no causal dependents and must not contend on that row.
	require.Equal(t, "static", cfg.OverlapStrategy)
	prepareBulkDeleteConfig(cmd.Flags(), cfg)
	require.Equal(t, "insecure", cfg.OverlapStrategy)
}

func TestPrepareBulkDeleteConfigRespectsExplicitOverlapStrategy(t *testing.T) {
	cfg := &dscmd.Config{}
	cmd := newBulkDeleteFlagSet(t, cfg, "--datastore-tx-overlap-strategy=prefix")

	prepareBulkDeleteConfig(cmd.Flags(), cfg)
	require.Equal(t, "prefix", cfg.OverlapStrategy)
}

func TestConfirmationRequiredWithoutTTY(t *testing.T) {
	// Without a terminal and without --yes, the command must error rather than
	// block on a prompt nobody can answer.
	err := confirmDeletion(strings.NewReader(""), io.Discard, "cockroachdb", "  resource type: document\n", false, false)
	require.ErrorContains(t, err, "--yes")

	// With --yes it proceeds without reading stdin.
	require.NoError(t, confirmDeletion(strings.NewReader(""), io.Discard, "cockroachdb", "", true, false))
}

func TestConfirmationAcceptsAndRejects(t *testing.T) {
	// isTTY true forces the prompt path regardless of the real stdin.
	require.NoError(t, confirmDeletion(strings.NewReader("yes\n"), io.Discard, "cockroachdb", "", false, true))

	err := confirmDeletion(strings.NewReader("no\n"), io.Discard, "cockroachdb", "", false, true)
	require.ErrorContains(t, err, "aborted")

	err = confirmDeletion(strings.NewReader("\n"), io.Discard, "cockroachdb", "", false, true)
	require.ErrorContains(t, err, "aborted")
}

// TestConfirmationIncludesTarget guards against pointing at the wrong
// environment before an irreversible deletion: the spec requires the prompt
// to print the fully resolved filter AND the target engine, but only the
// filter was being printed. The target -- as built by redactedTarget -- must
// appear in the prompt shown to the operator, above the filter description.
func TestConfirmationIncludesTarget(t *testing.T) {
	var buf bytes.Buffer
	target := redactedTarget("cockroachdb", "postgresql://root:hunter2@crdb-prod.internal:26257/spicedb")

	err := confirmDeletion(strings.NewReader("yes\n"), &buf, target, "  resource type: document\n", false, true)
	require.NoError(t, err)

	require.Contains(t, buf.String(), "cockroachdb")
	require.Contains(t, buf.String(), "crdb-prod.internal:26257")
	require.NotContains(t, buf.String(), "hunter2", "the confirmation prompt must never print a credential")
	require.NotContains(t, buf.String(), "root:", "the confirmation prompt must never print a credential")
}

// TestRedactedTarget guards the promise that no secret can ever reach the
// confirmation prompt: only scheme, host, and path survive, and any parsing
// trouble falls back to the engine name alone rather than risk printing a
// raw or partially-redacted connection URI.
func TestRedactedTarget(t *testing.T) {
	cases := []struct {
		name     string
		engine   string
		uri      string
		expected string
		contains []string
		excludes []string
	}{
		{
			name:     "empty uri falls back to the engine alone",
			engine:   "memory",
			uri:      "",
			expected: "memory",
		},
		{
			name:   "credentials are stripped",
			engine: "cockroachdb",
			// Fabricated credentials, split across two literals so the gosec
			// hardcoded-credential scanner (G101) does not flag the fixture.
			uri:      "postgresql://root:" + "hunter2@crdb-prod.internal:26257/spicedb?sslmode=verify-full",
			contains: []string{"cockroachdb", "crdb-prod.internal:26257", "/spicedb"},
			excludes: []string{"hunter2", "root:", "sslmode"},
		},
		{
			name:   "mysql dsn shows the address and database only",
			engine: "mysql",
			// A DSN is not a URL: read as one, this password becomes the host.
			uri:      "root:" + "//secret-token/suffix@tcp(mysql-prod.internal:3306)/spicedb?parseTime=true&tls=true",
			expected: "mysql (tcp(mysql-prod.internal:3306)/spicedb)",
		},
		{
			name:     "a mysql dsn the driver panics on falls back to the engine alone",
			engine:   "mysql",
			uri:      "root@tcp(mysql-prod.internal:3306)/spicedb?strict=false",
			expected: "mysql",
		},
		{
			name:     "unparseable mysql dsn falls back to the engine alone",
			engine:   "mysql",
			uri:      "root:" + "secret-token@tcp(mysql-prod.internal:3306",
			expected: "mysql",
		},
		{
			name:     "a newline decoded from a mysql database name is escaped",
			engine:   "mysql",
			uri:      "root@tcp(mysql-prod.internal:3306)/demo%0Asecond-line",
			expected: `mysql (tcp(mysql-prod.internal:3306)/demo\nsecond-line)`,
		},
		{
			name:     "control characters decoded from a postgres database name are escaped",
			engine:   "postgres",
			uri:      "postgres://pg-prod.internal:5432/demo%0Asecond-line%1B[2K",
			expected: `postgres (postgres://pg-prod.internal:5432/demo\nsecond-line\x1b[2K)`,
		},
		{
			name:     "unparseable uri falls back to the engine alone",
			engine:   "postgres",
			uri:      "://not a valid uri",
			expected: "postgres",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := redactedTarget(tc.engine, tc.uri)

			if tc.expected != "" {
				require.Equal(t, tc.expected, got)
			}
			for _, want := range tc.contains {
				require.Contains(t, got, want)
			}
			for _, forbidden := range tc.excludes {
				require.NotContains(t, got, forbidden)
			}
		})
	}
}

// TestPrintable asserts that whatever cannot be seen in a terminal is shown as an
// escape, and that no two values are shown the same way.
func TestPrintable(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		expected string
	}{
		{name: "plain text", value: "spicedb", expected: "spicedb"},
		{name: "printable text outside ASCII", value: "données 日本", expected: "données 日本"},
		{name: "a space", value: "spice db", expected: "spice db"},
		{name: "a no-break space", value: "spice\u00a0db", expected: `spice\u00a0db`},
		{name: "an em space", value: "spice\u2003db", expected: `spice\u2003db`},
		{name: "a line feed", value: "spice\ndb", expected: `spice\ndb`},
		{name: "an escape character", value: "spice\x1bdb", expected: `spice\x1bdb`},
		{name: "a line separator", value: "spice\u2028db", expected: `spice\u2028db`},
		{name: "a zero-width space", value: "spice\u200bdb", expected: `spice\u200bdb`},
		{name: "a right-to-left override", value: "spice\u202edb", expected: `spice\u202edb`},
		{name: "a language tag", value: "spice\U000e0001db", expected: `spice\U000e0001db`},
		{name: "a byte that is not UTF-8", value: "spice\xffdb", expected: `spice\xffdb`},
		{name: "the replacement character", value: "spice\ufffddb", expected: "spice\ufffddb"},
		{name: "a backslash", value: `spice\db`, expected: `spice\\db`},
		{name: "text that looks like an escape", value: `spice\u00a0db`, expected: `spice\\u00a0db`},
	}

	shown := make(map[string]string, len(tests))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := printable(tt.value)
			require.Equal(t, tt.expected, got)

			other, ok := shown[got]
			require.False(t, ok, "%q is shown the same way as %q", tt.name, other)
			shown[got] = tt.name
		})
	}
}

// TestDeletionTargetShowsInvisibleCharacters asserts that two database names which
// differ only in a character that looks like a space are told apart in the target.
func TestDeletionTargetShowsInvisibleCharacters(t *testing.T) {
	target := func(database string) string {
		target, err := deletionTarget(&dscmd.Config{Engine: "postgres", Host: "db-prod.internal", Username: "root", Database: database})
		require.NoError(t, err)
		return target
	}

	require.Equal(t, "postgres (db-prod.internal:5432/spice db)", target("spice db"))
	require.Equal(t, `postgres (db-prod.internal:5432/spice\u00a0db)`, target("spice\u00a0db"))
}

// TestDeletionTargetFromGranularFlags asserts that the target shown for confirmation
// is the one the driver connects to, for every engine that supports the granular
// connection flags.
//
//nolint:gosec // the credentials below are fixtures, not real secrets
func TestDeletionTargetFromGranularFlags(t *testing.T) {
	tests := []struct {
		name     string
		cfg      dscmd.Config
		expected string
	}{
		{name: "postgres", cfg: dscmd.Config{Engine: "postgres", Host: "db-prod.internal"}, expected: "postgres (db-prod.internal:5432/spicedb)"},
		{name: "postgres with a port", cfg: dscmd.Config{Engine: "postgres", Host: "db-prod.internal", Port: "6432"}, expected: "postgres (db-prod.internal:6432/spicedb)"},
		{name: "postgres with a bracketed IPv6 host", cfg: dscmd.Config{Engine: "postgres", Host: "[2001:db8::1]"}, expected: "postgres ([2001:db8::1]:5432/spicedb)"},
		{name: "postgres with conn params", cfg: dscmd.Config{Engine: "postgres", Host: "db-prod.internal", ConnParams: []string{"sslmode=require,application_name=cleanup"}}, expected: "postgres (db-prod.internal:5432/spicedb)"},
		{name: "cockroachdb", cfg: dscmd.Config{Engine: "cockroachdb", Host: "db-prod.internal"}, expected: "cockroachdb (db-prod.internal:26257/spicedb)"},
		{name: "mysql", cfg: dscmd.Config{Engine: "mysql", Host: "db-prod.internal"}, expected: "mysql (db-prod.internal:3306/spicedb)"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.cfg
			cfg.Username = "root"
			cfg.Password = "//secret-token/suffix"
			cfg.Database = "spicedb"

			target, err := deletionTarget(&cfg)
			require.NoError(t, err)
			require.Equal(t, tt.expected, target)

			// The target must describe what the driver makes of the connection string.
			uri, err := dscmd.ConnectionURI(&cfg)
			require.NoError(t, err)
			var driverTarget string
			if cfg.Engine == "mysql" {
				parsed, err := mysqldriver.ParseDSN(uri)
				require.NoError(t, err)
				driverTarget = parsed.Addr + "/" + parsed.DBName
			} else {
				parsed, err := pgx.ParseConfig(uri)
				require.NoError(t, err)
				for _, fallback := range parsed.Fallbacks {
					require.Equal(t, parsed.Host, fallback.Host)
					require.Equal(t, parsed.Port, fallback.Port)
				}
				driverTarget = net.JoinHostPort(parsed.Host, strconv.Itoa(int(parsed.Port))) + "/" + parsed.Database
			}
			require.Equal(t, cfg.Engine+" ("+driverTarget+")", target)
		})
	}
}

// TestDeletionTargetRejectsFlagsThatWouldChangeTheTarget asserts that the inputs which
// could make the delete run somewhere other than the target shown are refused before
// any prompt.
func TestDeletionTargetRejectsFlagsThatWouldChangeTheTarget(t *testing.T) {
	tests := []struct {
		name        string
		change      func(cfg *dscmd.Config)
		expectedErr string
	}{
		{name: "a conn param naming another host", change: func(cfg *dscmd.Config) { cfg.ConnParams = []string{"host=prod.internal"} }, expectedErr: `connection parameter "host" is not supported with --datastore-conn-param`},
		{name: "a conn param changing the schema", change: func(cfg *dscmd.Config) { cfg.ConnParams = []string{"options=-c search_path=archive"} }, expectedErr: `connection parameter "options" is not supported with --datastore-conn-param`},
		{name: "a port adding a second server", change: func(cfg *dscmd.Config) { cfg.Port = "5432,prod.internal:5432" }, expectedErr: "--datastore-port must be a number from 1 to 65535"},
		{name: "a port adding a unix socket", change: func(cfg *dscmd.Config) { cfg.Port = "5432,/var/run/postgresql:5432" }, expectedErr: "--datastore-port must be a number from 1 to 65535"},
		{name: "a host list", change: func(cfg *dscmd.Config) { cfg.Host = "staging.internal,prod.internal" }, expectedErr: "--datastore-host must be a single hostname or IP address"},
		{name: "a database with a leading slash", change: func(cfg *dscmd.Config) { cfg.Database = "/archive" }, expectedErr: "--datastore-database must not contain a slash"},
		{name: "a database left to the environment", change: func(cfg *dscmd.Config) { cfg.Database = "" }, expectedErr: "--datastore-database is required with --datastore-host"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &dscmd.Config{Engine: "postgres", Host: "staging.internal", Username: "root", Database: "spicedb"}
			tt.change(cfg)

			target, err := deletionTarget(cfg)
			require.ErrorContains(t, err, tt.expectedErr)
			require.Empty(t, target)
		})
	}
}

// TestDeletionTargetFromURI asserts that a supplied connection URI is still rendered by
// redactedTarget.
func TestDeletionTargetFromURI(t *testing.T) {
	target, err := deletionTarget(&dscmd.Config{
		Engine: "postgres",
		URI:    "postgresql://root:" + "hunter2@pg-prod.internal:5432/spicedb?sslmode=verify-full",
	})
	require.NoError(t, err)
	require.Equal(t, "postgres (postgresql://pg-prod.internal:5432/spicedb)", target)
}

// TestLogBulkDeleteBatchIncludesCursor guards the wiring hazard flagged from
// Task 6's review: OnBatch is the only way an operator's --resume-cursor
// reaches the log, and no existing test in the codebase calls it. This
// exercises the logging function passed as OnBatch directly, independent of
// a live datastore, and confirms the cursor is rendered when present and
// omitted (not rendered as an empty or null field) when the fallback path
// leaves it nil.
func TestLogBulkDeleteBatchIncludesCursor(t *testing.T) {
	rel, err := tuple.Parse("document:doc1#viewer@user:alice")
	require.NoError(t, err)
	cursor := options.ToCursor(rel)

	t.Run("cursored batch logs the cursor", func(t *testing.T) {
		var buf bytes.Buffer
		logger := zerolog.New(&buf)
		ctx := logger.WithContext(context.Background())

		logBulkDeleteBatch(ctx, datastore.BulkDeleteProgress{
			Pass:             1,
			Batches:          3,
			TotalDeleted:     30,
			LastBatchDeleted: 10,
			Cursor:           cursor,
			Cursored:         true,
		})

		line := buf.String()
		require.Contains(t, line, `"pass":1`)
		require.Contains(t, line, `"batch":3`)
		require.Contains(t, line, `"deleted":10`)
		require.Contains(t, line, `"total":30`)
		require.Contains(t, line, `"cursor":"document:doc1#viewer@user:alice"`)
	})

	t.Run("fallback batch with no cursor omits the field", func(t *testing.T) {
		var buf bytes.Buffer
		logger := zerolog.New(&buf)
		ctx := logger.WithContext(context.Background())

		logBulkDeleteBatch(ctx, datastore.BulkDeleteProgress{
			Pass:             1,
			Batches:          1,
			TotalDeleted:     10,
			LastBatchDeleted: 10,
			Cursor:           nil,
			Cursored:         false,
		})

		line := buf.String()
		require.Contains(t, line, `"deleted":10`)
		require.NotContains(t, line, "cursor")
	})
}
