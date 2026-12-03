//go:build datastore && postgres
// +build datastore,postgres

package postgres

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	pgxcommon "github.com/authzed/spicedb/internal/datastore/postgres/common"
)

// TestCheckFirstGuardOnStandby covers reads at revisions that carry their own
// transaction ID (write revisions and quantized revisions), which check the
// replica before reading instead of inside the read.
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

	replica := connectReplicaLikeDatastore(ctx, t, cluster.replicaURI)
	defer replica.Close(ctx)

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
		_, err := runStrictGuardedSelect(ctx, replica, rev, selectFor("caught-up", rev))
		require.ErrorAs(t, err, &common.RevisionUnavailableError{})

		// The replica reports the write committed, so the read is served there.
		found, err := runCheckFirstGuardedSelect(ctx, replica, rev, selectFor("caught-up", rev))
		require.NoError(t, err)
		require.Equal(t, []string{"caught-up"}, found)
	})

	t.Run("standby applied a later commit but not the write", func(t *testing.T) {
		commit := begin("out-of-order")
		_, err := primary.Exec(ctx, `INSERT INTO nsdemo (name, created_xid) VALUES ('later', pg_current_xact_id())`)
		require.NoError(t, err)
		cluster.waitForReplicaCaughtUp(ctx, t)

		cluster.pauseReplica(ctx, t)
		rev := commit()

		found, err := runCheckFirstGuardedSelect(ctx, replica, rev, selectFor("out-of-order", rev))
		require.ErrorAs(t, err, &common.RevisionUnavailableError{},
			"the replica has not applied the write's commit; got rows %v", found)

		cluster.resumeReplica(ctx, t)
		cluster.waitForReplicaCaughtUp(ctx, t)

		found, err = runCheckFirstGuardedSelect(ctx, replica, rev, selectFor("out-of-order", rev))
		require.NoError(t, err)
		require.Equal(t, []string{"out-of-order"}, found)
	})

	t.Run("standby has not seen the write's xid", func(t *testing.T) {
		cluster.pauseReplica(ctx, t)
		rev := begin("unseen")()

		found, err := runCheckFirstGuardedSelect(ctx, replica, rev, selectFor("unseen", rev))
		require.ErrorAs(t, err, &common.RevisionUnavailableError{},
			"pg_xact_status raises for an xid the replica has not seen; got rows %v", found)

		cluster.resumeReplica(ctx, t)
		cluster.waitForReplicaCaughtUp(ctx, t)

		found, err = runCheckFirstGuardedSelect(ctx, replica, rev, selectFor("unseen", rev))
		require.NoError(t, err)
		require.Equal(t, []string{"unseen"}, found)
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
func runCheckFirstGuardedSelect(ctx context.Context, conn *pgx.Conn, rev postgresRevision, innerSelect string) ([]string, error) {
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
	}, innerSelect)
	return found, err
}

// connectReplicaLikeDatastore connects to the replica the way the datastore
// configures its read pool: pgx's exec query mode unless the URI overrides it,
// so no statement is prepared and cached between reads.
func connectReplicaLikeDatastore(ctx context.Context, tb testing.TB, uri string) *pgx.Conn {
	tb.Helper()
	config, err := pgx.ParseConfig(uri)
	require.NoError(tb, err)
	pgxcommon.ConfigureDefaultQueryExecMode(config)
	conn, err := pgx.ConnectConfig(ctx, config)
	require.NoError(tb, err)
	return conn
}

// BenchmarkStrictReadGuardPaths compares one guarded read through the inline
// guard (wrapped SELECT plus trailing DO block) with the same read through
// checkThenRead, against a caught-up standby. "older transaction open" keeps an
// unrelated transaction open on the primary, so check-first has to fall
// through to pg_xact_status (the inline guard raises there, so it is not run).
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

	write := func() postgresRevision {
		var xidText, snapshotText string
		require.NoError(b, primary.QueryRow(ctx,
			`INSERT INTO nsdemo (name, created_xid) VALUES ('bench', pg_current_xact_id()) RETURNING created_xid::text, pg_current_snapshot()::text`,
		).Scan(&xidText, &snapshotText))
		xid := mustUint64(b, xidText)
		return postgresRevision{
			snapshot:     snapshotFromText(ctx, b, primary, snapshotText).markComplete(xid),
			optionalTxID: xid8{Uint64: xid, Valid: true},
		}
	}

	replica := connectReplicaLikeDatastore(ctx, b, cluster.replicaURI)
	defer replica.Close(ctx)

	read := func(b *testing.B, rev postgresRevision, run func(context.Context, *pgx.Conn, postgresRevision, string) ([]string, error)) {
		query := fmt.Sprintf(
			`SELECT name FROM nsdemo WHERE name = 'bench' AND pg_visible_in_snapshot(created_xid, '%s'::pg_snapshot) = true`,
			rev.snapshot,
		)
		for b.Loop() {
			found, err := run(ctx, replica, rev, query)
			if err != nil || len(found) != 1 {
				b.Fatalf("read failed: rows=%v err=%v", found, err)
			}
		}
	}

	rev := write()
	cluster.waitForReplicaCaughtUp(ctx, b)
	b.Run("inline", func(b *testing.B) { read(b, rev, runStrictGuardedSelect) })
	b.Run("check-first", func(b *testing.B) { read(b, rev, runCheckFirstGuardedSelect) })

	holder, err := pgx.Connect(ctx, cluster.primaryURI)
	require.NoError(b, err)
	defer holder.Close(ctx)
	holderTx, err := holder.Begin(ctx)
	require.NoError(b, err)
	defer func() { _ = holderTx.Rollback(ctx) }()
	_, err = holderTx.Exec(ctx, `INSERT INTO nsdemo (name, created_xid) VALUES ('held', pg_current_xact_id())`)
	require.NoError(b, err)

	_, err = primary.Exec(ctx, `DELETE FROM nsdemo WHERE name = 'bench'`)
	require.NoError(b, err)
	rev = write()
	cluster.waitForReplicaCaughtUp(ctx, b)
	b.Run("check-first, older transaction open", func(b *testing.B) { read(b, rev, runCheckFirstGuardedSelect) })
}
