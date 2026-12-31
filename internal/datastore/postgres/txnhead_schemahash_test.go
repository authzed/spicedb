//go:build datastore && postgres

package postgres

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
)

const (
	txnHeadSchemaOldText = `definition user {}`
	txnHeadSchemaNewText = `definition user {}

definition document {
	relation viewer: user
}`
)

// holdSchemaWrite starts a ReadWriteTx that writes the stored schema and then blocks until
// released, so that the test can observe the head revision while the schema write is
// uncommitted. Callers must defer release so that a failed assertion does not leave the
// writer blocked.
func holdSchemaWrite(t *testing.T, ds datastore.Datastore, schema *core.StoredSchema) (release func(), wait func() error) {
	t.Helper()
	written := make(chan struct{})
	releaseCh := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := ds.ReadWriteTx(t.Context(), func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			err := rwt.WriteStoredSchema(ctx, schema)
			close(written)
			<-releaseCh
			return err
		}, options.WithDisableRetries(true))
		done <- err
	}()
	<-written

	var once sync.Once
	release = func() { once.Do(func() { close(releaseCh) }) }
	return release, func() error { return <-done }
}

// requireHeadSchemaHash asserts that HeadRevision returns expectedHash and that the stored
// schema read at that revision carries the same hash.
func requireHeadSchemaHash(t *testing.T, ds datastore.Datastore, expectedHash string) {
	t.Helper()
	ctx := t.Context()

	head, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	stored, err := ds.SnapshotReader(head.Revision).ReadStoredSchema(ctx)
	require.NoError(t, err)
	require.Equal(t, expectedHash, stored.Get().GetV1().SchemaHash, "stored schema read at the head revision")
	require.Equal(t, expectedHash, head.SchemaHash, "schema hash returned with the head revision")
}

// TxnHeadSchemaHashLaterXIDCommitsFirstTest opens schema write A, then commits transaction B,
// then commits A. B's journal row stays the newest, and its snapshot does not see A. Before A
// commits, the head revision and its schema hash must both reflect the old schema; after A
// commits, the head revision sees A and its schema hash must be the new schema's. With
// commitForeignBetween, A lies in the in-progress list of B's snapshot instead of past its xmax.
func TxnHeadSchemaHashLaterXIDCommitsFirstTest(commitForeignBetween bool) datastoreTestFunc {
	return func(t *testing.T, ds datastore.Datastore) {
		ctx := t.Context()
		pds := ds.(*pgDatastore)
		storedOld, hashOld := buildStoredSchemaForTest(t, txnHeadSchemaOldText)
		storedNew, hashNew := buildStoredSchemaForTest(t, txnHeadSchemaNewText)

		_, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			return rwt.WriteStoredSchema(ctx, storedOld)
		})
		require.NoError(t, err)

		releaseA, waitA := holdSchemaWrite(t, ds, storedNew)
		defer releaseA()

		if commitForeignBetween {
			_, err := pds.readPool.Exec(ctx, `SELECT pg_current_xact_id()`)
			require.NoError(t, err)
		}

		_, err = ds.ReadWriteTx(ctx, func(_ context.Context, _ datastore.ReadWriteTransaction) error {
			return nil
		})
		require.NoError(t, err)

		requireHeadSchemaHash(t, ds, hashOld)

		releaseA()
		require.NoError(t, waitA())

		requireHeadSchemaHash(t, ds, hashNew)
	}
}

// TxnHeadSchemaHashOfHeadTransactionTest covers the head transaction being the schema write
// itself.
func TxnHeadSchemaHashOfHeadTransactionTest(t *testing.T, ds datastore.Datastore) {
	ctx := t.Context()
	storedOld, hashOld := buildStoredSchemaForTest(t, txnHeadSchemaOldText)
	storedNew, hashNew := buildStoredSchemaForTest(t, txnHeadSchemaNewText)

	_, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.WriteStoredSchema(ctx, storedOld)
	})
	require.NoError(t, err)
	requireHeadSchemaHash(t, ds, hashOld)

	_, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.WriteStoredSchema(ctx, storedNew)
	})
	require.NoError(t, err)
	requireHeadSchemaHash(t, ds, hashNew)
}
