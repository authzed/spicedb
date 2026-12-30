package proxy

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/revisions"
	"github.com/authzed/spicedb/pkg/datastore"
)

// gatedHeadRevisionDatastore returns revision N from its Nth HeadRevision call.
// Each call waits until the test sends to release, or until its context stops.
type gatedHeadRevisionDatastore struct {
	datastore.Datastore

	release chan struct{}

	mu        sync.Mutex
	calls     uint64 // GUARDED_BY(mu)
	cancelled int    // GUARDED_BY(mu)
}

func newGatedHeadRevisionDatastore() *gatedHeadRevisionDatastore {
	return &gatedHeadRevisionDatastore{release: make(chan struct{})}
}

func (f *gatedHeadRevisionDatastore) HeadRevision(ctx context.Context) (datastore.RevisionWithSchemaHash, error) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	f.mu.Unlock()

	select {
	case <-f.release:
		return datastore.RevisionWithSchemaHash{Revision: revisions.NewForTransactionID(n)}, nil
	case <-ctx.Done():
		f.mu.Lock()
		f.cancelled++
		f.mu.Unlock()
		return datastore.RevisionWithSchemaHash{Revision: datastore.NoRevision}, ctx.Err()
	}
}

func (f *gatedHeadRevisionDatastore) callCount() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *gatedHeadRevisionDatastore) cancelledCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelled
}

type headRevisionResult struct {
	rev datastore.RevisionWithSchemaHash
	err error
}

func startHeadRevision(ctx context.Context, ds datastore.Datastore) <-chan headRevisionResult {
	ch := make(chan headRevisionResult, 1)
	go func() {
		rev, err := ds.HeadRevision(ctx)
		ch <- headRevisionResult{rev, err}
	}()
	return ch
}

func requireRevision(t *testing.T, ch <-chan headRevisionResult, txID uint64) {
	t.Helper()
	r := <-ch
	require.NoError(t, r.err)
	require.True(t, r.rev.Revision.Equal(revisions.NewForTransactionID(txID)), "got %s, want %d", r.rev.Revision, txID)
}

// TestHeadRevisionDoesNotShareCallStartedBeforeCaller tests the fully_consistent
// case. A call that is in progress can miss a write that was acknowledged
// during the call. A caller that arrives after the write must not get the
// result of that call.
func TestHeadRevisionDoesNotShareCallStartedBeforeCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newGatedHeadRevisionDatastore()
		ds := NewSingleflightDatastoreProxy(fake)

		first := startHeadRevision(t.Context(), ds)
		synctest.Wait()
		require.Equal(t, uint64(1), fake.callCount())

		second := startHeadRevision(t.Context(), ds)
		synctest.Wait()
		require.Equal(t, uint64(1), fake.callCount(), "the second caller must wait, not start its own call")

		fake.release <- struct{}{}
		requireRevision(t, first, 1)

		synctest.Wait()
		require.Equal(t, uint64(2), fake.callCount(), "the second caller needs a call that started after it arrived")
		fake.release <- struct{}{}
		requireRevision(t, second, 2)
	})
}

func TestHeadRevisionCallersArrivingDuringACallShareTheNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newGatedHeadRevisionDatastore()
		ds := NewSingleflightDatastoreProxy(fake)

		first := startHeadRevision(t.Context(), ds)
		synctest.Wait()

		const waiting = 10
		results := make([]<-chan headRevisionResult, 0, waiting)
		for range waiting {
			results = append(results, startHeadRevision(t.Context(), ds))
		}
		synctest.Wait()

		fake.release <- struct{}{}
		requireRevision(t, first, 1)
		synctest.Wait()
		fake.release <- struct{}{}
		for _, r := range results {
			requireRevision(t, r, 2)
		}
		require.Equal(t, uint64(2), fake.callCount())
	})
}

func TestHeadRevisionCallsWhenIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newGatedHeadRevisionDatastore()
		ds := NewSingleflightDatastoreProxy(fake)

		for i := range uint64(3) {
			r := startHeadRevision(t.Context(), ds)
			synctest.Wait()
			fake.release <- struct{}{}
			requireRevision(t, r, i+1)
		}
	})
}

// TestHeadRevisionCallerLeavesQueuedCall checks that a caller can leave before
// its call is made, and that other callers continue to use the queued call.
func TestHeadRevisionCallerLeavesQueuedCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newGatedHeadRevisionDatastore()
		ds := NewSingleflightDatastoreProxy(fake)

		first := startHeadRevision(t.Context(), ds)
		synctest.Wait()

		// B joins the queued call. Then B leaves.
		ctx, cancel := context.WithCancel(t.Context())
		second := startHeadRevision(ctx, ds)
		synctest.Wait()
		cancel()
		require.ErrorIs(t, (<-second).err, context.Canceled)

		// C joins the same queued call.
		third := startHeadRevision(t.Context(), ds)
		synctest.Wait()

		fake.release <- struct{}{}
		requireRevision(t, first, 1)
		synctest.Wait()
		fake.release <- struct{}{}
		requireRevision(t, third, 2)
		require.Equal(t, uint64(2), fake.callCount())
	})
}

// TestHeadRevisionCallTimeout checks that a call that does not return stops
// after the timeout, and that the next caller gets a new call.
func TestHeadRevisionCallTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newGatedHeadRevisionDatastore()
		ds := NewSingleflightDatastoreProxy(fake)

		start := time.Now()
		r := <-startHeadRevision(t.Context(), ds)
		require.ErrorIs(t, r.err, context.DeadlineExceeded)
		require.Equal(t, defaultHeadRevisionTimeout, time.Since(start))
		require.Equal(t, 1, fake.cancelledCount())

		next := startHeadRevision(t.Context(), ds)
		synctest.Wait()
		fake.release <- struct{}{}
		requireRevision(t, next, 2)
	})
}

// TestHeadRevisionCallTimeoutWithSeparatingContextProxy checks that the time
// limit gets to a datastore that is wrapped in the separating context proxy.
// The SQL datastores use that proxy.
func TestHeadRevisionCallTimeoutWithSeparatingContextProxy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := newGatedHeadRevisionDatastore()
		ds := NewSingleflightDatastoreProxy(datastore.NewSeparatingContextDatastoreProxy(fake))

		r := <-startHeadRevision(t.Context(), ds)
		require.ErrorIs(t, r.err, context.DeadlineExceeded)
		require.Equal(t, 1, fake.cancelledCount())
	})
}

// TestHeadRevisionNeverOlderThanCaller runs concurrent callers against a
// datastore with a real round trip. It checks that each caller gets a revision
// from a call that started after the caller asked. A group that gives a new
// caller the result of a finished call also fails this test.
func TestHeadRevisionNeverOlderThanCaller(t *testing.T) {
	fake := &sleepingHeadRevisionDatastore{roundTrip: 200 * time.Microsecond}
	ds := NewSingleflightDatastoreProxy(fake)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	var stale, total atomic.Uint64
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for ctx.Err() == nil {
				start := time.Now()
				rev, err := ds.HeadRevision(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				total.Add(1)
				if fake.callStart(rev.Revision).Before(start) {
					stale.Add(1)
				}
			}
		})
	}
	wg.Wait()

	require.NotZero(t, total.Load())
	require.Zero(t, stale.Load(), "%d of %d callers were given a revision read before they asked", stale.Load(), total.Load())
}
