//go:build datastore && postgres

package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	testds "github.com/authzed/spicedb/internal/testserver/datastore"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/tuple"
)

func TestStoredSchemaWatchReportsSlowConsumerDisconnect(t *testing.T) {
	b := testds.RunPostgresForTesting(t, postgresTestVersion(), false)
	ds := b.NewDatastore(t, func(_, uri string) datastore.Datastore {
		ds, err := NewPostgresDatastore(t.Context(), uri, WithRevisionHeartbeat(false))
		require.NoError(t, err)
		return ds
	})
	dl := datalayer.NewDataLayer(ds, datalayer.WithSchemaMode(datalayer.SchemaModeReadNewWriteNew))
	rev, err := ds.HeadRevision(t.Context())
	require.NoError(t, err)
	for i := range 6 {
		_, err = ds.ReadWriteTx(t.Context(), func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			return rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{tuple.Create(tuple.MustParse(fmt.Sprintf("document:doc%d#viewer@user:tom", i)))})
		})
		require.NoError(t, err)
	}
	for _, schema := range []bool{false, true} {
		t.Run(map[bool]string{true: "with-schema", false: "relationships-only"}[schema], func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			opts := datastore.WatchOptions{Content: datastore.WatchRelationships, WatchBufferLength: 1, WatchBufferWriteTimeout: 100 * time.Millisecond}
			if schema {
				opts.Content |= datastore.WatchSchema
			}
			updates, errs := dl.Watch(ctx, rev.Revision, opts)
			require.Eventually(t, func() bool { return len(updates) == 1 }, 3*time.Second, 10*time.Millisecond)
			select {
			case err := <-errs:
				require.ErrorAs(t, err, new(datastore.WatchDisconnectedError))
			case <-time.After(1500 * time.Millisecond):
				t.Fatal("full watch did not disconnect after 15x the buffer timeout")
			}
		})
	}
}

type auditFailRead struct {
	datastore.Datastore
	stream <-chan datastore.RevisionChanges
}
type auditBrokenReader struct{ datastore.Reader }

func (auditBrokenReader) ReadStoredSchema(context.Context) (*datastore.ReadOnlyStoredSchema, error) {
	return nil, fmt.Errorf("injected schema read failure")
}

func (*auditFailRead) SnapshotReader(datastore.Revision) datastore.Reader { return auditBrokenReader{} }

func (a *auditFailRead) Watch(ctx context.Context, r datastore.Revision, o datastore.WatchOptions) (<-chan datastore.RevisionChanges, <-chan error) {
	u, e := a.Datastore.Watch(ctx, r, o)
	a.stream = u
	return u, e
}

func TestStoredSchemaWatchCancelsUnderlyingWatchAfterReadError(t *testing.T) {
	b := testds.RunPostgresForTesting(t, postgresTestVersion(), false)
	ds := b.NewDatastore(t, func(_, uri string) datastore.Datastore {
		ds, err := NewPostgresDatastore(t.Context(), uri, WithRevisionHeartbeat(false))
		require.NoError(t, err)
		return ds
	})
	w := &auditFailRead{Datastore: ds}
	dl := datalayer.NewDataLayer(w, datalayer.WithSchemaMode(datalayer.SchemaModeReadNewWriteNew))
	head, err := ds.HeadRevision(t.Context())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	updates, errs := dl.Watch(ctx, head.Revision, datastore.WatchOptions{Content: datastore.WatchRelationships | datastore.WatchSchema})
	require.ErrorContains(t, <-errs, "injected schema read failure")
	_, ok := <-updates
	require.False(t, ok)
	_, err = ds.ReadWriteTx(t.Context(), func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{tuple.Create(tuple.MustParse("document:later#viewer@user:tom"))})
	})
	require.NoError(t, err)
	select {
	case _, ok := <-w.stream:
		require.False(t, ok, "Postgres watch delivered a new write after both DataLayer channels had closed")
	case <-time.After(3 * time.Second):
		t.Fatal("Postgres watch failed to close")
	}
}
