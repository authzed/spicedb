//go:build datastore && postgres
// +build datastore,postgres

package postgres

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	pgxcommon "github.com/authzed/spicedb/internal/datastore/postgres/common"
)

// TestCheckFirstGuardOnStandby covers reads at revisions that carry their own
// transaction ID (write revisions and quantized revisions), which check the
// replica before reading instead of inside the read. Every check-first read
// runs once per pgx query exec mode a read pool can be configured with.
func TestCheckFirstGuardOnStandby(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cluster := runPGReplicaCluster(t)

	primary, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(t, err)
	defer primary.Close(ctx)

	_, err = primary.Exec(ctx, `CREATE TABLE nsdemo (name text NOT NULL, created_xid xid8 NOT NULL)`)
	require.NoError(t, err)
	cluster.waitForReplicaCaughtUp(ctx, t)

	replicas := connectReplicaInEachExecMode(ctx, t, cluster.replicaURI)

	// begin starts a write that records its xid and statement snapshot, as
	// createNewTransaction does. commit returns the revision SpiceDB returns
	// for it.
	begin := func(name string) (commit func() postgresRevision) {
		conn, err := pgx.Connect(ctx, cluster.primaryURI)
		require.NoError(t, err)
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)

		var xidText, snapshotText string
		require.NoError(t, tx.QueryRow(ctx,
			`INSERT INTO nsdemo (name, created_xid) VALUES ($1, pg_current_xact_id()) RETURNING created_xid::text, pg_current_snapshot()::text`,
			name,
		).Scan(&xidText, &snapshotText))

		return func() postgresRevision {
			require.NoError(t, tx.Commit(ctx))
			require.NoError(t, conn.Close(ctx))
			xid := mustUint64(t, xidText)
			return postgresRevision{
				snapshot:     snapshotFromText(ctx, t, primary, snapshotText).markComplete(xid),
				optionalTxID: xid8{Uint64: xid, Valid: true},
			}
		}
	}
	selectFor := func(name string, rev postgresRevision) string {
		return fmt.Sprintf(
			`SELECT name FROM nsdemo WHERE name = '%s' AND pg_visible_in_snapshot(created_xid, '%s'::pg_snapshot) = true`,
			name, rev.snapshot,
		)
	}
	requireFound := func(t *testing.T, name string, rev postgresRevision) {
		t.Helper()
		for _, replica := range replicas {
			found, err := runCheckFirstGuardedSelect(ctx, replica.conn, rev, selectFor(name, rev))
			require.NoError(t, err, replica.mode)
			require.Equal(t, []string{name}, found, replica.mode)
		}
	}
	requireFallback := func(t *testing.T, name string, rev postgresRevision, why string) {
		t.Helper()
		for _, replica := range replicas {
			found, err := runCheckFirstGuardedSelect(ctx, replica.conn, rev, selectFor(name, rev))
			require.ErrorAs(t, err, &common.RevisionUnavailableError{}, "%s (%s); got rows %v", why, replica.mode, found)
		}
	}

	// An unrelated transaction with an xid stays open on the primary for the
	// rest of the test, holding the replica's xmin below every later write.
	holder, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(t, err)
	defer holder.Close(ctx)
	holderTx, err := holder.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = holderTx.Rollback(ctx) }()
	var holderXid string
	require.NoError(t, holderTx.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&holderXid))

	t.Run("caught-up standby with an older transaction open", func(t *testing.T) {
		rev := begin("caught-up")()
		cluster.waitForReplicaCaughtUp(ctx, t)
		t.Logf("open xid=%s, revision=%s", holderXid, rev.snapshot)

		// The inline guard can only use the replica's xmin, which the open
		// transaction holds back, so it sends the read to the primary.
		_, err := runStrictGuardedSelect(ctx, replicas[0].conn, rev, selectFor("caught-up", rev))
		require.ErrorAs(t, err, &common.RevisionUnavailableError{})

		// The replica reports the write committed, so the read is served there.
		requireFound(t, "caught-up", rev)
	})

	t.Run("standby applied a later commit but not the write", func(t *testing.T) {
		commit := begin("out-of-order")
		_, err := primary.Exec(ctx, `INSERT INTO nsdemo (name, created_xid) VALUES ('later', pg_current_xact_id())`)
		require.NoError(t, err)
		cluster.waitForReplicaCaughtUp(ctx, t)

		cluster.pauseReplica(ctx, t)
		rev := commit()

		requireFallback(t, "out-of-order", rev, "the replica has not applied the write's commit")

		cluster.resumeReplica(ctx, t)
		cluster.waitForReplicaCaughtUp(ctx, t)

		requireFound(t, "out-of-order", rev)
	})

	t.Run("standby has not seen the write's xid", func(t *testing.T) {
		cluster.pauseReplica(ctx, t)
		rev := begin("unseen")()

		requireFallback(t, "unseen", rev, "pg_xact_status raises for an xid the replica has not seen")

		cluster.resumeReplica(ctx, t)
		cluster.waitForReplicaCaughtUp(ctx, t)

		requireFound(t, "unseen", rev)
	})

	// Under cache_statement pgx prepares each statement text once per
	// connection, so this counts the distinct guard texts the reads above, and
	// reads at a few more revisions here, have used on that connection.
	t.Run("guard text is the same at every revision", func(t *testing.T) {
		for i := range 3 {
			name := fmt.Sprintf("revision-%d", i)
			rev := begin(name)()
			cluster.waitForReplicaCaughtUp(ctx, t)
			requireFound(t, name, rev)
		}

		conn := replicaInExecMode(t, replicas, "cache_statement")
		var guards int
		require.NoError(t, conn.QueryRow(ctx,
			`SELECT count(*) FROM pg_prepared_statements WHERE statement LIKE 'SELECT CASE WHEN %pg_xact_status%'`,
		).Scan(&guards))
		require.Equal(t, 1, guards)
	})

	t.Run("query interceptor keeps the inline guard", func(t *testing.T) {
		withInterceptor, err := newPostgresDatastore(ctx, cluster.replicaURI, 1,
			ReadStrictMode(true), WithQueryInterceptor(&withQueryInterceptor{explanations: map[string]string{}}))
		require.NoError(t, err)
		defer func() { require.NoError(t, withInterceptor.Close()) }()
		require.Nil(t, withInterceptor.(*pgDatastore).strictReadBatcher)

		withoutInterceptor, err := newPostgresDatastore(ctx, cluster.replicaURI, 1, ReadStrictMode(true))
		require.NoError(t, err)
		defer func() { require.NoError(t, withoutInterceptor.Close()) }()
		require.NotNil(t, withoutInterceptor.(*pgDatastore).strictReadBatcher)
	})
}

// runCheckFirstGuardedSelect runs innerSelect through the strict reader the way
// SnapshotReader builds it, so revisions with a transaction ID take the
// check-first path.
func runCheckFirstGuardedSelect(ctx context.Context, conn *pgx.Conn, rev postgresRevision, innerSelect string, args ...any) ([]string, error) {
	srqf := strictReaderQueryFuncs{wrapped: pgxcommon.QuerierFuncsFor(conn), batcher: conn, revision: rev}
	var found []string
	err := srqf.QueryFunc(ctx, func(ctx context.Context, rows pgx.Rows) error {
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			found = append(found, name)
		}
		return rows.Err()
	}, innerSelect, args...)
	return found, err
}

func TestMergedWatchCheckpointRejectsStandbyMissingAnEarlierXid(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cluster := runPGReplicaCluster(t)

	primary, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(t, err)
	defer primary.Close(ctx)
	_, err = primary.Exec(ctx, `CREATE TABLE nsdemo (name text NOT NULL, created_xid xid8 NOT NULL)`)
	require.NoError(t, err)
	cluster.waitForReplicaCaughtUp(ctx, t)

	lateConn, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(t, err)
	defer lateConn.Close(ctx)
	lateTx, err := lateConn.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = lateTx.Rollback(ctx) }()
	var lateXidText, lateSnapshotText string
	require.NoError(t, lateTx.QueryRow(ctx,
		`INSERT INTO nsdemo (name, created_xid) VALUES ('late', pg_current_xact_id()) RETURNING created_xid::text, pg_current_snapshot()::text`,
	).Scan(&lateXidText, &lateSnapshotText))

	earlyConn, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(t, err)
	defer earlyConn.Close(ctx)
	earlyTx, err := earlyConn.Begin(ctx)
	require.NoError(t, err)
	var earlyXidText, earlySnapshotText string
	require.NoError(t, earlyTx.QueryRow(ctx,
		`INSERT INTO nsdemo (name, created_xid) VALUES ('early', pg_current_xact_id()) RETURNING created_xid::text, pg_current_snapshot()::text`,
	).Scan(&earlyXidText, &earlySnapshotText))
	require.NoError(t, earlyTx.Commit(ctx))
	cluster.waitForReplicaCaughtUp(ctx, t)
	cluster.pauseReplica(ctx, t)
	require.NoError(t, lateTx.Commit(ctx))

	lateXid := mustUint64(t, lateXidText)
	earlyXid := mustUint64(t, earlyXidText)
	require.Less(t, lateXid, earlyXid)
	// This is the order watch uses when the two commit timestamps tie: xid
	// breaks the tie, so the retained xid belongs to the earlier commit.
	// The watch cursor before the poll sees neither transaction.
	beforeBoth := postgresRevision{snapshot: snapshotFromText(ctx, t, primary, lateSnapshotText)}
	checkpoint := mergeWatchRevisions(beforeBoth, []postgresRevision{
		{snapshot: snapshotFromText(ctx, t, primary, lateSnapshotText).markComplete(lateXid), optionalTxID: NewXid8(lateXid)},
		{snapshot: snapshotFromText(ctx, t, primary, earlySnapshotText).markComplete(earlyXid), optionalTxID: NewXid8(earlyXid)},
	})

	replica, err := pgx.Connect(ctx, cluster.replicaURI)
	require.NoError(t, err)
	defer replica.Close(ctx)
	selectLate := fmt.Sprintf(`SELECT name FROM nsdemo WHERE name = 'late' AND pg_visible_in_snapshot(created_xid, '%s'::pg_snapshot)`, checkpoint.snapshot)
	found, err := runCheckFirstGuardedSelect(ctx, replica, checkpoint, selectLate)
	require.ErrorAs(t, err, &common.RevisionUnavailableError{}, "replica has not replayed xid %d; got rows %v", lateXid, found)

	cluster.resumeReplica(ctx, t)
	cluster.waitForReplicaCaughtUp(ctx, t)
	found, err = runCheckFirstGuardedSelect(ctx, replica, checkpoint, selectLate)
	require.NoError(t, err)
	require.Equal(t, []string{"late"}, found)
}

// connectReplicaLikeDatastore connects to the replica the way the datastore
// configures its read pool: pgx's exec query mode unless the URI overrides it.
func connectReplicaLikeDatastore(ctx context.Context, tb testing.TB, uri string) *pgx.Conn {
	tb.Helper()
	config, err := pgx.ParseConfig(uri)
	require.NoError(tb, err)
	pgxcommon.ConfigureDefaultQueryExecMode(config)
	conn, err := pgx.ConnectConfig(ctx, config)
	require.NoError(tb, err)
	return conn
}

// replicaConn is a connection to the replica in one pgx query exec mode.
type replicaConn struct {
	mode string
	conn *pgx.Conn
}

// connectReplicaInEachExecMode connects to the replica once per pgx query exec
// mode, set the way an operator would, with default_query_exec_mode in the
// datastore URI. The first is exec, the datastore's default. A batch's
// statements go out differently in each: cache_statement and cache_describe
// first prepare or describe any statement whose text the connection has not
// cached, describe_exec describes every statement, and simple_protocol sends
// the batch as one multi-statement query.
func connectReplicaInEachExecMode(ctx context.Context, tb testing.TB, uri string) []replicaConn {
	tb.Helper()
	replicas := make([]replicaConn, 0, 5)
	for _, mode := range []string{"exec", "cache_statement", "cache_describe", "describe_exec", "simple_protocol"} {
		parsed, err := url.Parse(uri)
		require.NoError(tb, err)
		query := parsed.Query()
		query.Set("default_query_exec_mode", mode)
		parsed.RawQuery = query.Encode()
		replicas = append(replicas, replicaConn{mode: mode, conn: connectReplicaLikeDatastore(ctx, tb, parsed.String())})
	}
	tb.Cleanup(func() {
		for _, replica := range replicas {
			_ = replica.conn.Close(context.Background())
		}
	})
	return replicas
}

func replicaInExecMode(tb testing.TB, replicas []replicaConn, mode string) *pgx.Conn {
	tb.Helper()
	for _, replica := range replicas {
		if replica.mode == mode {
			return replica.conn
		}
	}
	require.FailNow(tb, "no replica connection in query exec mode "+mode)
	return nil
}

// BenchmarkStrictReadGuardPaths compares a guarded read through the inline
// guard (wrapped SELECT plus trailing DO block) with the same read through
// checkThenRead in each pgx query exec mode, against a caught-up standby.
// Consecutive reads are at different revisions, cycling through more than
// pgx's default statement cache holds, as reads at successive write and
// quantized revisions do. The read itself takes the revision as a parameter,
// so only the guard's text could change between reads. "older transaction
// open" keeps an unrelated transaction open on the primary, so check-first has
// to fall through to pg_xact_status (the inline guard raises there, so it is
// not run).
func BenchmarkStrictReadGuardPaths(b *testing.B) {
	ctx := b.Context()
	cluster := runPGReplicaCluster(b)

	primary, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(b, err)
	defer primary.Close(ctx)
	_, err = primary.Exec(ctx, `CREATE TABLE nsdemo (name text NOT NULL, created_xid xid8 NOT NULL)`)
	require.NoError(b, err)
	_, err = primary.Exec(ctx, `INSERT INTO nsdemo (name, created_xid) SELECT 'seed' || i, pg_current_xact_id() FROM generate_series(1, 1000) i`)
	require.NoError(b, err)
	_, err = primary.Exec(ctx, `INSERT INTO nsdemo (name, created_xid) VALUES ('bench', pg_current_xact_id())`)
	require.NoError(b, err)

	// pgx's default statement cache holds 512 statements per connection.
	const revisionCount = 1000
	writeRevisions := func() []postgresRevision {
		revisions := make([]postgresRevision, 0, revisionCount)
		for range revisionCount {
			var xidText, snapshotText string
			require.NoError(b, primary.QueryRow(ctx,
				`INSERT INTO nsdemo (name, created_xid) VALUES ('filler', pg_current_xact_id()) RETURNING created_xid::text, pg_current_snapshot()::text`,
			).Scan(&xidText, &snapshotText))
			xid := mustUint64(b, xidText)
			revisions = append(revisions, postgresRevision{
				snapshot:     snapshotFromText(ctx, b, primary, snapshotText).markComplete(xid),
				optionalTxID: xid8{Uint64: xid, Valid: true},
			})
		}
		cluster.waitForReplicaCaughtUp(ctx, b)
		return revisions
	}

	const query = `SELECT name FROM nsdemo WHERE name = 'bench' AND pg_visible_in_snapshot(created_xid, $1::pg_snapshot) = true`
	read := func(b *testing.B, conn *pgx.Conn, revisions []postgresRevision, run func(context.Context, *pgx.Conn, postgresRevision, string, ...any) ([]string, error)) {
		i := 0
		for b.Loop() {
			rev := revisions[i%len(revisions)]
			i++
			found, err := run(ctx, conn, rev, query, rev.snapshot.String())
			if err != nil || len(found) != 1 {
				b.Fatalf("read failed: rows=%v err=%v", found, err)
			}
		}
	}

	replicas := connectReplicaInEachExecMode(ctx, b, cluster.replicaURI)

	revisions := writeRevisions()
	b.Run("inline", func(b *testing.B) { read(b, replicas[0].conn, revisions, runStrictGuardedSelect) })
	for _, replica := range replicas {
		b.Run("check-first/"+replica.mode, func(b *testing.B) { read(b, replica.conn, revisions, runCheckFirstGuardedSelect) })
	}

	holder, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(b, err)
	defer holder.Close(ctx)
	holderTx, err := holder.Begin(ctx)
	require.NoError(b, err)
	defer func() { _ = holderTx.Rollback(ctx) }()
	_, err = holderTx.Exec(ctx, `INSERT INTO nsdemo (name, created_xid) VALUES ('held', pg_current_xact_id())`)
	require.NoError(b, err)

	revisions = writeRevisions()
	for _, replica := range replicas {
		b.Run("check-first, older transaction open/"+replica.mode, func(b *testing.B) {
			read(b, replica.conn, revisions, runCheckFirstGuardedSelect)
		})
	}
}
