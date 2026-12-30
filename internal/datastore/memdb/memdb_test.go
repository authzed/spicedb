package memdb

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	test "github.com/authzed/spicedb/pkg/datastore/test"
	ns "github.com/authzed/spicedb/pkg/namespace"
	corev1 "github.com/authzed/spicedb/pkg/proto/core/v1"
	"github.com/authzed/spicedb/pkg/tuple"
)

var memdbFactory = test.NewTesterFactory(ErrSerialization)

type memDBTest struct{}

func (memDBTest) New(_ testing.TB, revisionParameters test.RevisionParameters, watchBufferLength uint16) (datastore.Datastore, error) {
	return NewMemdbDatastore(watchBufferLength, revisionParameters.Quantization, time.Duration(revisionParameters.GCRetentionWindow))
}

func TestMemdbDatastore(t *testing.T) {
	// ConcurrentWrite tests require row-level locking; memdb uses a global write lock
	// and would deadlock if two write transactions were opened concurrently.
	// Migration tests are excluded because memdb has no schema migrations.
	test.AllWithExceptions(t, memdbFactory.NewTester(memDBTest{}), test.WithCategories(test.ConcurrentWriteCategory, test.MigrationCategory))
}

func TestConcurrentWritePanic(t *testing.T) {
	require := require.New(t)

	ds, err := NewMemdbDatastore(0, 1*time.Hour, 1*time.Hour)
	require.NoError(err)

	ctx := t.Context()
	recoverErr := errors.New("panic")

	// Make the namespace very large to increase the likelihood of overlapping
	relationList := make([]*corev1.Relation, 0, 1000)
	for i := range 1000 {
		relationList = append(relationList, ns.MustRelation(fmt.Sprintf("reader%d", i), nil))
	}

	numPanics := uint64(0)
	require.Eventually(func() bool {
		_, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			g := errgroup.Group{}
			g.Go(func() (err error) {
				defer func() {
					if rec := recover(); rec != nil {
						atomic.AddUint64(&numPanics, 1)
						err = recoverErr
					}
				}()

				return rwt.LegacyWriteNamespaces(ctx, ns.Namespace(
					"resource",
					relationList...,
				))
			})

			g.Go(func() (err error) {
				defer func() {
					if rec := recover(); rec != nil {
						atomic.AddUint64(&numPanics, 1)
						err = recoverErr
					}
				}()

				return rwt.LegacyWriteNamespaces(ctx, ns.Namespace("user", relationList...))
			})

			return g.Wait()
		})
		return numPanics > 0
	}, 3*time.Second, 10*time.Millisecond)
	require.ErrorIs(err, recoverErr)
}

func TestConcurrentWriteRelsSucceed(t *testing.T) {
	require := require.New(t)

	ds, err := NewMemdbDatastore(0, 1*time.Hour, 1*time.Hour)
	require.NoError(err)

	ctx := t.Context()

	// With sync.Cond serialization, concurrent writes block until the active write
	// finishes rather than failing immediately, so all goroutines succeed.
	g := errgroup.Group{}

	for i := range 50 {
		g.Go(func() error {
			_, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
				updates := []tuple.RelationshipUpdate{}
				for j := range 500 {
					updates = append(updates, tuple.Touch(tuple.MustParse(fmt.Sprintf("document:doc-%d-%d#viewer@user:tom", i, j))))
				}

				return rwt.WriteRelationships(ctx, updates)
			}, options.WithDisableRetries(true))
			return err
		})
	}

	require.NoError(g.Wait())
}

func TestAnythingAfterCloseDoesNotPanic(t *testing.T) {
	require := require.New(t)

	ds, err := NewMemdbDatastore(0, 1*time.Hour, 1*time.Hour)
	require.NoError(err)

	lowestRevision, err := ds.HeadRevision(t.Context())
	require.NoError(err)

	err = ds.Close()
	require.NoError(err)

	_, errChan := ds.Watch(t.Context(), lowestRevision.Revision, datastore.WatchJustRelationships())

	select {
	case err := <-errChan:
		require.ErrorIs(err, ErrMemDBIsClosed)
	case <-time.After(time.Second):
		require.Fail("expected an error but waited too long")
	}

	_, err = ds.Statistics(t.Context())
	require.ErrorIs(err, ErrMemDBIsClosed)

	err = ds.CheckRevision(t.Context(), lowestRevision.Revision)
	require.ErrorIs(err, ErrMemDBIsClosed)

	_, err = ds.OptimizedRevision(t.Context())
	require.ErrorIs(err, ErrMemDBIsClosed)

	requireAllReaderMethodsFail(t, ds.SnapshotReader(datastore.NoRevision), ErrMemDBIsClosed)
}

// TestErrorReaderDoesNotPanic covers the readers SnapshotReader returns when it
// cannot read the requested revision. Each method must return the error instead
// of panicking.
func TestErrorReaderDoesNotPanic(t *testing.T) {
	sentinel := errors.New("sentinel")
	requireAllReaderMethodsFail(t, newErrorReader(sentinel), sentinel)
}

func requireAllReaderMethodsFail(t *testing.T, reader datastore.Reader, expected error) {
	t.Helper()

	calls := map[string]func(ctx context.Context) error{
		"CountRelationships": func(ctx context.Context) error {
			_, err := reader.CountRelationships(ctx, "blah")
			return err
		},
		"LookupCounters": func(ctx context.Context) error {
			_, err := reader.LookupCounters(ctx)
			return err
		},
		"ReadStoredSchema": func(ctx context.Context) error {
			_, err := reader.ReadStoredSchema(ctx)
			return err
		},
		"QueryRelationships": func(ctx context.Context) error {
			_, err := reader.QueryRelationships(ctx, datastore.RelationshipsFilter{OptionalResourceType: "document"})
			return err
		},
		"ReverseQueryRelationships": func(ctx context.Context) error {
			_, err := reader.ReverseQueryRelationships(ctx, datastore.SubjectsFilter{SubjectType: "user"})
			return err
		},
		"LegacyReadNamespaceByName": func(ctx context.Context) error {
			_, _, err := reader.LegacyReadNamespaceByName(ctx, "document")
			return err
		},
		"LegacyListAllNamespaces": func(ctx context.Context) error {
			_, err := reader.LegacyListAllNamespaces(ctx)
			return err
		},
		"LegacyLookupNamespacesWithNames": func(ctx context.Context) error {
			_, err := reader.LegacyLookupNamespacesWithNames(ctx, []string{"document"})
			return err
		},
		"LegacyReadCaveatByName": func(ctx context.Context) error {
			_, _, err := reader.LegacyReadCaveatByName(ctx, "somecaveat")
			return err
		},
		"LegacyListAllCaveats": func(ctx context.Context) error {
			_, err := reader.LegacyListAllCaveats(ctx)
			return err
		},
		"LegacyLookupCaveatsWithNames": func(ctx context.Context) error {
			_, err := reader.LegacyLookupCaveatsWithNames(ctx, []string{"somecaveat"})
			return err
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() { err = call(t.Context()) })
			require.ErrorIs(t, err, expected)
		})
	}
}

// TestRevisionsPrunedOutsideGCWindow is a direct regression test for
// https://github.com/authzed/spicedb/issues/2048: every committed write
// appends a full MemDB snapshot to mdb.revisions, and without trimming that
// slice -- and the snapshots it pins -- grows without bound for the life of
// the datastore, even though nothing outside the GC window is ever read
// again. It writes well past the GC window and asserts the retained
// snapshot count stops growing, instead of asserting an exact count (which
// would make the test brittle to off-by-one changes in the trim boundary).
func TestRevisionsPrunedOutsideGCWindow(t *testing.T) {
	require := require.New(t)

	const gcWindow = 50 * time.Millisecond
	ds, err := NewMemdbDatastore(0, 1*time.Nanosecond, gcWindow)
	require.NoError(err)
	t.Cleanup(func() { _ = ds.Close() })

	mdb, ok := ds.(*memdbDatastore)
	require.True(ok)

	writeOne := func(i int) {
		_, err := ds.ReadWriteTx(t.Context(), func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			return rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{
				tuple.Touch(tuple.MustParse(fmt.Sprintf("document:doc-%d#viewer@user:tom", i))),
			})
		})
		require.NoError(err)
	}

	// Write enough revisions to cross the GC window several times over,
	// pausing partway through so some of the writes age out while others
	// are still being added -- this exercises the trim running repeatedly
	// against a live, growing slice, not just a one-shot cleanup.
	for i := range 20 {
		writeOne(i)
	}
	time.Sleep(3 * gcWindow)
	for i := 20; i < 40; i++ {
		writeOne(i)
	}

	mdb.RLock()
	prunedCount := len(mdb.revisions)
	mdb.RUnlock()

	// 40 writes with no trimming would retain 40 snapshots (plus the initial
	// one, i.e. 41). After sleeping 3x the GC window, every one of the first
	// 20 writes should have aged out except the single floor entry kept for
	// SnapshotReader lookups just below the cutoff -- so the retained count
	// should be close to (but not exceed) the 20 writes made after the
	// sleep, plus that one floor entry.
	require.LessOrEqual(prunedCount, 21, "expected roughly the post-sleep writes plus one floor entry, got %d retained entries", prunedCount)
	require.Less(prunedCount, 41, "revisions slice must not grow unbounded with every write")

	// The datastore must still be fully usable after pruning: HeadRevision
	// and a read at it must succeed, confirming the trim never removes the
	// one entry every read ultimately depends on.
	head, err := ds.HeadRevision(t.Context())
	require.NoError(err)

	reader := ds.SnapshotReader(head.Revision)
	it, err := reader.QueryRelationships(t.Context(), datastore.RelationshipsFilter{OptionalResourceType: "document"})
	require.NoError(err)
	count := 0
	for _, err := range it {
		require.NoError(err)
		count++
	}
	require.Equal(40, count)
}
