//go:build datastore && postgres

package postgres

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/internal/datastore/proxy"
	"github.com/authzed/spicedb/pkg/datastore"
)

func TestReplicaSchemaHashAtRevision(t *testing.T) {
	ctx := t.Context()
	cluster := runPGReplicaCluster(t)
	runMigrations(ctx, t, cluster.primaryURI)
	primary, err := newPostgresDatastore(ctx, cluster.primaryURI, primaryInstanceID, WithRevisionHeartbeat(false))
	require.NoError(t, err)
	defer primary.Close()

	writeSchema := func(text string) (datastore.Revision, string) {
		schema, hash := buildStoredSchemaForTest(t, text)
		rev, err := primary.ReadWriteTx(ctx, func(ctx context.Context, tx datastore.ReadWriteTransaction) error {
			return tx.WriteStoredSchema(ctx, schema)
		})
		require.NoError(t, err)
		return rev, hash
	}
	revA, hashA := writeSchema("definition user {}")
	cluster.waitForReplicaCaughtUp(ctx, t)
	replica, err := newPostgresDatastore(ctx, cluster.replicaURI, 0, ReadStrictMode(true), WithRevisionHeartbeat(false))
	require.NoError(t, err)
	defer replica.Close()
	replicated, err := proxy.NewStrictReplicatedDatastore(primary, replica)
	require.NoError(t, err)
	cluster.pauseReplica(ctx, t)
	revB, hashB := writeSchema("definition user {}\ndefinition document {}")
	require.NotEqual(t, hashA, hashB)

	assertHash := func(reader datastore.Reader, want string) {
		t.Helper()
		schema, err := reader.ReadStoredSchema(ctx)
		require.NoError(t, err)
		require.Equal(t, want, schema.Get().GetV1().GetSchemaHash())
	}
	assertHash(replica.SnapshotReader(revA), hashA)
	_, err = replica.SnapshotReader(revB).ReadStoredSchema(ctx)
	require.ErrorAs(t, err, new(common.RevisionUnavailableError))
	head, err := replicated.HeadRevision(ctx)
	require.NoError(t, err)
	require.Equal(t, hashB, head.SchemaHash)
	assertHash(replicated.SnapshotReader(head.Revision), hashB)
	assertHash(replicated.SnapshotReader(revB), hashB)
	cluster.resumeReplica(ctx, t)
	cluster.waitForReplicaCaughtUp(ctx, t)
	assertHash(replica.SnapshotReader(revB), hashB)
	assertHash(replica.SnapshotReader(revA), hashA)
}
