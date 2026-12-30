//go:build datastore && postgres

package postgres

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
)

func TestLegacyWatchCheckpointRejectsLaggingReplica(t *testing.T) {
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
	// Reproduce the checkpoint construction from c9e95eba0.
	var currentTxn postgresRevision
	newTxns := []postgresRevision{
		{snapshot: snapshotFromText(ctx, t, primary, lateSnapshotText).markComplete(lateXid), optionalTxID: NewXid8(lateXid)},
		{snapshot: snapshotFromText(ctx, t, primary, earlySnapshotText).markComplete(earlyXid), optionalTxID: NewXid8(earlyXid)},
	}
	currentTxn = newTxns[len(newTxns)-1]
	for _, newTx := range newTxns {
		currentTxn = postgresRevision{
			snapshot:                      currentTxn.snapshot.markComplete(newTx.optionalTxID.Uint64),
			optionalTxID:                  currentTxn.optionalTxID,
			optionalInexactNanosTimestamp: currentTxn.optionalInexactNanosTimestamp,
		}
	}

	decoded, err := ParseRevisionString(currentTxn.String())
	require.NoError(t, err)
	checkpoint := decoded.(postgresRevision)
	t.Logf("legacy checkpoint snapshot=%s, xid=%d", checkpoint.snapshot, checkpoint.optionalTxID.Uint64)
	replica, err := pgx.Connect(ctx, cluster.replicaURI)
	require.NoError(t, err)
	defer replica.Close(ctx)
	selectLate := fmt.Sprintf(`SELECT name FROM nsdemo WHERE name = 'late' AND pg_visible_in_snapshot(created_xid, '%s'::pg_snapshot)`, checkpoint.snapshot)
	fresh := mergeWatchRevisions(beforeBoth, newTxns)
	require.True(t, fresh.Equal(checkpoint))
	_, err = runCheckFirstGuardedSelect(ctx, replica, fresh, selectLate)
	require.ErrorAs(t, err, new(common.RevisionUnavailableError))
	t.Log("current checkpoint correctly rejected")
	found, err := runCheckFirstGuardedSelect(ctx, replica, checkpoint, selectLate)
	require.ErrorAs(t, err, &common.RevisionUnavailableError{}, "replica has not replayed xid %d; got rows %v", lateXid, found)

	cluster.resumeReplica(ctx, t)
	cluster.waitForReplicaCaughtUp(ctx, t)
	found, err = runCheckFirstGuardedSelect(ctx, replica, checkpoint, selectLate)
	require.NoError(t, err)
	require.Equal(t, []string{"late"}, found)
}
