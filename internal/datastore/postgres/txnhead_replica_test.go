//go:build datastore && postgres

package postgres

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/tuple"
)

// TestStableHeadRevisionRejectsStandbyMissingAnEarlierXid opens write A, commits write B and
// lets the standby replay it, then commits A while the standby's replay is paused. B's row is
// the newest in the transaction table, and the head revision also sees A. The standby reports
// B committed but has not replayed A's commit, so a strict read at the head revision must fall
// back to the primary instead of returning rows without A.
func TestStableHeadRevisionRejectsStandbyMissingAnEarlierXid(t *testing.T) {
	ctx := t.Context()
	cluster := runPGReplicaCluster(t)
	runMigrations(ctx, t, cluster.primaryURI)

	primary, err := newPostgresDatastore(ctx, cluster.primaryURI, primaryInstanceID,
		WithRevisionHeartbeat(false), WithStableHeadRevision(true))
	require.NoError(t, err)
	defer primary.Close()
	writeTestNamespaces(t, primary)

	releaseA, waitA := holdWrite(t, primary, "a")
	defer releaseA()

	_, err = primary.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{
			tuple.Touch(tuple.MustParse("resource:b#reader@user:1")),
		})
	})
	require.NoError(t, err)
	cluster.waitForReplicaCaughtUp(ctx, t)

	replica, err := newPostgresDatastore(ctx, cluster.replicaURI, 0, ReadStrictMode(true), WithRevisionHeartbeat(false))
	require.NoError(t, err)
	defer replica.Close()

	cluster.pauseReplica(ctx, t)
	releaseA()
	require.NoError(t, waitA())

	head, err := primary.HeadRevision(ctx)
	require.NoError(t, err)
	require.Len(t, readResource(t, primary, head.Revision, "a"), 1)

	readOnReplica := func() ([]tuple.Relationship, error) {
		it, err := replica.SnapshotReader(head.Revision).QueryRelationships(ctx, datastore.RelationshipsFilter{
			OptionalResourceType: "resource",
			OptionalResourceIds:  []string{"a"},
		})
		if err != nil {
			return nil, err
		}
		return datastore.IteratorToSlice(it)
	}

	found, err := readOnReplica()
	require.ErrorAs(t, err, &common.RevisionUnavailableError{}, "replica has not replayed write A; got rows %v", found)

	cluster.resumeReplica(ctx, t)
	cluster.waitForReplicaCaughtUp(ctx, t)

	found, err = readOnReplica()
	require.NoError(t, err)
	require.Len(t, found, 1)
}
