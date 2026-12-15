package test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	"github.com/authzed/spicedb/pkg/datastore/queryshape"
	ns "github.com/authzed/spicedb/pkg/namespace"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
	dispatch "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/tuple"
)

// RevisionQuantizationTest tests that revision quantization works correctly
func RevisionQuantizationTest(t *testing.T, tester DatastoreTester) {
	quantizationRanges := []time.Duration{
		0 * time.Second,
		100 * time.Millisecond,
	}

	for _, quantizationRange := range quantizationRanges {
		t.Run(fmt.Sprintf("quantization%s", quantizationRange), func(t *testing.T) {
			require := require.New(t)

			ds, err := tester.New(t, DefaultRevisionParameters().WithQuantization(quantizationRange), 1)
			require.NoError(err)

			ctx := t.Context()
			veryFirstRevisionResult, err := ds.OptimizedRevision(ctx)
			require.NoError(err)
			veryFirstRevision := veryFirstRevisionResult.Revision

			postSetupRevision := setupDatastore(t, ds)
			require.True(postSetupRevision.GreaterThan(veryFirstRevision), "post-setup revision should be greater than the first revision")

			// Create some revisions (a brand new relationship each time to force a new revision)
			var writtenAt datastore.Revision

			for i := range 10 {
				tpl := makeTestRel(strconv.Itoa(i), "owner")
				writtenAt, err = common.WriteRelationships(ctx, ds, tuple.UpdateOperationTouch, tpl)
				require.NoError(err)
			}
			require.True(writtenAt.GreaterThan(postSetupRevision))

			// Get the new now revision
			nowRevisionResult, err := ds.HeadRevision(ctx)
			require.NoError(err)
			nowRevision := nowRevisionResult.Revision

			// Let the quantization window expire
			time.Sleep(quantizationRange)

			// Now we should ONLY get revisions later than the now revision
			for start := time.Now(); time.Since(start) < 10*time.Millisecond; {
				testRevisionResult, err := ds.OptimizedRevision(ctx)
				require.NoError(err)
				testRevision := testRevisionResult.Revision
				require.True(nowRevision.LessThan(testRevision) || nowRevision.Equal(testRevision))
			}
		})
	}
}

// SnapshotReadStabilityTest asserts that the revision returned by
// OptimizedRevision behaves like a snapshot: reads at it are repeatable, and
// they never observe a write committed after it.
func SnapshotReadStabilityTest(t *testing.T, tester DatastoreTester) {
	const quantization = 1 * time.Second

	ds, err := tester.New(t, DefaultRevisionParameters().WithQuantization(quantization), 1)
	require.NoError(t, err)

	ctx := t.Context()
	setupDatastore(t, ds)

	const docA = "stability-doc-a"
	const docB = "stability-doc-b"

	// docsAt reports which of the two documents are visible at the given revision.
	docsAt := func(rev datastore.Revision) map[string]bool {
		reader := ds.SnapshotReader(rev)
		it, err := reader.QueryRelationships(ctx, datastore.RelationshipsFilter{
			OptionalResourceType: testResourceNamespace,
			OptionalResourceIds:  []string{docA, docB},
		}, options.WithQueryShape(queryshape.Varying))
		require.NoError(t, err)
		rels, err := datastore.IteratorToSlice(it)
		require.NoError(t, err)

		seen := map[string]bool{}
		for _, rel := range rels {
			seen[rel.Resource.ObjectID] = true
		}
		return seen
	}

	// Wait for the optimized revision to advance past everything the datastore
	// has already done — its own migrations and this test's schema write —
	// before writing the relationships the assertions below depend on.
	postSetup, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	var optimizedRevision datastore.Revision
	for deadline := time.Now().Add(30 * time.Second); ; {
		candidate, err := ds.OptimizedRevision(ctx)
		require.NoError(t, err)
		if !candidate.Revision.LessThan(postSetup.Revision) {
			optimizedRevision = candidate.Revision
			break
		}
		require.False(t, time.Now().After(deadline), "optimized revision never advanced to the post-setup revision %v", postSetup.Revision)
		time.Sleep(10 * time.Millisecond)
	}

	// Every write below is newer than optimizedRevision, so a correct datastore shows none of them when reading at optimizedRevision.
	revA, err := common.WriteRelationships(ctx, ds, tuple.UpdateOperationTouch, makeTestRel(docA, "tom"))
	require.NoError(t, err)

	before := docsAt(optimizedRevision)

	revB, err := common.WriteRelationships(ctx, ds, tuple.UpdateOperationTouch, makeTestRel(docB, "tom"))
	require.NoError(t, err)

	after := docsAt(optimizedRevision)

	// Repeatability: the same revision must describe the same state twice.
	require.Equal(t, before, after,
		"two reads at the same revision %v returned different data (%v, then %v after an unrelated write at %v)",
		optimizedRevision, before, after, revB)

	// No future writes: neither relationship was committed as of optimizedRevision, so
	// neither may be visible there. Each is guarded on the revisions actually
	// being ordered, since a datastore may return revisions that are merely
	// concurrent rather than comparable.
	require.False(t, revA.GreaterThan(optimizedRevision) && before[docA],
		"%s was committed at revision %v, which is after the read revision %v, but is visible there",
		docA, revA, optimizedRevision)
	require.False(t, revB.GreaterThan(optimizedRevision) && after[docB],
		"%s was committed at revision %v, which is after the read revision %v, but is visible there",
		docB, revB, optimizedRevision)
}

// RevisionSerializationTest tests whether the revisions generated by this datastore can
// be serialized and sent through the dispatch layer.
func RevisionSerializationTest(t *testing.T, tester DatastoreTester) {
	require := require.New(t)

	ds, err := tester.New(t, DefaultRevisionParameters(), 1)
	require.NoError(err)

	// This test is about whether a revision survives serialization through the
	// dispatch layer, not about how quickly a write completes. The deadline is
	// only here so a hung write fails the test instead of hanging it, so it is
	// generous: one second was enough when the suite ran one test at a time, and
	// is not when a hundred of them share a database server.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	revToTest, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.LegacyWriteNamespaces(ctx, testNamespace)
	})
	require.NoError(err)

	meta := &dispatch.ResolverMeta{
		AtRevision:     revToTest.String(),
		DepthRemaining: 50,
		TraversalBloom: dispatch.MustNewTraversalBloomFilter(50),
		SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
	}
	require.NoError(protovalidate.Validate(meta))
}

// GCProcessRunTest tests whether the custom GC process runs for the datastore.
// For datastores that do not have custom GC processes, will no-op.
//
// This cannot use synctest: the GC process talks to a real database server, and
// a fake clock does not advance while a goroutine waits on the network.
func GCProcessRunTest(t *testing.T, tester DatastoreTester) {
	require := require.New(t)
	ds, err := tester.New(t, DefaultRevisionParameters().
		WithGCRunInterval(GCRunInterval(500*time.Millisecond)).
		WithGCRetentionWindow(GCRetentionWindow(300*time.Millisecond)), 1)
	require.NoError(err)

	// NOTE: this test runs for all datastores, but only some datastores have GC logic.
	gcable, ok := ds.(datastore.GarbageCollectableDatastore)
	if !ok {
		return
	}

	// Only here so a hung write fails the test instead of hanging it.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	testCaveat := createCoreCaveat(t)
	_, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		if err := rwt.LegacyWriteNamespaces(ctx, ns.Namespace("foo/createdtxgc")); err != nil {
			return err
		}
		return rwt.LegacyWriteCaveats(ctx, []*core.CaveatDefinition{
			testCaveat,
		})
	})
	require.NoError(err)

	_, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.LegacyWriteNamespaces(ctx, testNamespace)
	})
	require.NoError(err)

	// Reset that GC was run.
	gcable.ResetGCCompleted()

	// Wait for the GC process to run. This polls rather than sleeping for the
	// interval plus a fixed margin: the margin only has to be missed once, by a
	// background goroutine that was not scheduled promptly on a busy machine, for
	// the test to report that GC never ran when it was merely late. Polling waits
	// as long as GC actually needs and still fails if it genuinely never runs.
	require.Eventually(gcable.HasGCRun, 30*time.Second, 50*time.Millisecond,
		"GC was never run as expected")
}

const testGCWindow = 2 * time.Second

// RevisionGCTest makes sure revision GC takes place, revisions out-side of the GC window
// are invalid, and revisions inside the GC window are valid.
//
// This cannot use synctest: the suite runs against real database servers, and
// the server's clock decides when a revision goes stale. A fake clock here would
// make the sleeps return at once without moving the server's clock. Only memdb
// keeps time in this process.
func RevisionGCTest(t *testing.T, tester DatastoreTester) {
	require := require.New(t)

	// NOTE: we leave the background GC process disabled here and instead manually run it below.
	ds, err := tester.New(t, DefaultRevisionParameters().
		WithGCRetentionWindow(GCRetentionWindow(testGCWindow)), 1)
	require.NoError(err)

	// Only here so a hung call fails the test instead of hanging it, with room
	// for the retries below.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	testCaveat := createCoreCaveat(t)
	_, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		if err := rwt.LegacyWriteNamespaces(ctx, ns.Namespace("foo/createdtxgc")); err != nil {
			return err
		}
		return rwt.LegacyWriteCaveats(ctx, []*core.CaveatDefinition{
			testCaveat,
		})
	})
	require.NoError(err)

	// writeAndCheck writes and checks the revision of that write.
	writeAndCheck := func() (datastore.Revision, error) {
		rev, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			return rwt.LegacyWriteNamespaces(ctx, testNamespace)
		})
		if err != nil {
			return datastore.NoRevision, err
		}
		return rev, ds.CheckRevision(ctx, rev)
	}

	// headAndCheck fetches the head revision and checks it.
	headAndCheck := func() (datastore.Revision, error) {
		head, err := ds.HeadRevision(ctx)
		if err != nil {
			return datastore.NoRevision, err
		}
		return head.Revision, ds.CheckRevision(ctx, head.Revision)
	}

	previousRev := requireFreshRevision(t, writeAndCheck, "expected latest write revision to be within GC window")
	requireFreshRevision(t, headAndCheck, "expected head revision to be valid in GC Window")

	// Sleep to ensure we're past the GC window.
	time.Sleep(testGCWindow)

	gcable, ok := ds.(datastore.GarbageCollectableDatastore)
	// NOTE: CRDB and Spanner both do garbage collection with row-level TTLs
	if ok {
		// Run garbage collection.
		gcable.ResetGCCompleted()
		err := datastore.RunGarbageCollection(ctx, gcable, testGCWindow)
		require.NoError(err)
		require.True(gcable.HasGCRun(), "GC was never run as expected")
	}

	// FIXME currently the various datastores behave differently when a revision was requested and GC Window elapses.
	// this is due to the fact MySQL and PostgreSQL implement revisions as a snapshot, while CRDB, Spanner and MemDB
	// implement it as a timestamp.
	//
	// previous head revision is not valid if outside GC Window
	// require.Error(ds.CheckRevision(ctx, head), "expected head revision to be valid if out of GC window")
	//
	// latest state of the system is invalid if head revision is out of GC window
	// _, _, err = ds.SnapshotReader(head).LegacyReadNamespaceByName(ctx, "foo/bar")
	// require.Error(err, "expected previously written schema to exist at out-of-GC window head")

	// A freshly fetched head revision is valid and readable, even after a GC
	// window without writes elapsed. The retries must not write either, or they
	// would hide a datastore that rejects its head once the last write is old.
	requireFreshRevision(t, func() (datastore.Revision, error) {
		head, err := headAndCheck()
		if err != nil {
			return head, err
		}
		reader := ds.SnapshotReader(head)

		// TODO: these reads are taking a significant amount of time on CRDB, on the order
		// of 100ms for a row read. We need to ascertain whether this is a test artifact
		// or a performance regression.
		// check that we can read a caveat whose revision has been garbage collectged
		if _, _, err := reader.LegacyReadCaveatByName(ctx, testCaveat.Name); err != nil {
			return head, fmt.Errorf("expected previously written caveat should exist at head: %w", err)
		}

		// check that we can read the namespace which had its revision garbage collected
		if _, _, err := reader.LegacyReadNamespaceByName(ctx, "foo/createdtxgc"); err != nil {
			return head, fmt.Errorf("expected previously written namespace should exist at head: %w", err)
		}

		// state of the system is also consistent at a recent call to head
		if _, _, err := reader.LegacyReadNamespaceByName(ctx, "foo/bar"); err != nil {
			return head, fmt.Errorf("expected previously written schema to exist at head: %w", err)
		}
		return head, nil
	}, "expected freshly obtained head revision to be valid")

	// write happens, we get a new head revision
	requireFreshRevision(t, writeAndCheck, "expected newer head revision to be within GC Window")
	require.Error(ds.CheckRevision(ctx, previousRev), "expected revision head-1 to be outside GC Window")
}

const revisionAcquisitionDeadline = 30 * time.Second

// requireFreshRevision calls obtain, which gets a new revision and uses it,
// until the revision does not go stale in the process, and returns it.
//
// Any revision goes stale once the GC window passes, so on a loaded machine one
// can age out between the call that returned it and the call that checks it.
// That says nothing about the datastore, so obtain runs again with a new
// revision. It retries on the stale error itself rather than on how long
// obtain took: a datastore whose clock only advances on commit can move further
// between two calls than the time between them. A datastore that rejects every
// fresh revision still fails, and any other error fails at once.
func requireFreshRevision(t *testing.T, obtain func() (datastore.Revision, error), msg string) datastore.Revision {
	t.Helper()

	for deadline := time.Now().Add(revisionAcquisitionDeadline); ; {
		rev, err := obtain()
		invalid, ok := errors.AsType[datastore.InvalidRevisionError](err)
		if !ok || invalid.Reason() != datastore.RevisionStale || time.Now().After(deadline) {
			require.NoError(t, err, msg)
			return rev
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// QuantizedRevisionStaysReadableTest asserts that
// OptimizedRevision never hands out a revision that CheckRevision would reject,
// i.e. quantization must stay smaller than the GC retention window.
//
// This cannot use synctest; see RevisionGCTest.
func QuantizedRevisionStaysReadableTest(t *testing.T, tester DatastoreTester) {
	const (
		quantization = 1 * time.Second

		// How far the sleeps below stay clear of a bucket boundary, instead of
		// landing right on it. This test picks its timings from its own clock,
		// but Postgres, MySQL and CRDB derive buckets from the database's clock:
		// a write this test believes is just inside a new bucket can land just
		// before it in the datastore, which would put it in the previous bucket
		// and test nothing. This margin absorbs any skew smaller than itself.
		clockSkewBuffer = 100 * time.Millisecond

		// How many times to retry a pass that ran too slowly to conclude
		// anything. See onePass below.
		maxAttempts = 5
	)

	require := require.New(t)

	ds, err := tester.New(t, DefaultRevisionParameters().
		WithQuantization(quantization).
		WithGCRetentionWindow(GCRetentionWindow(testGCWindow)), 1)
	require.NoError(err)

	// Only here so a hung call fails the test instead of hanging it, with room
	// for every attempt below.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	setupDatastore(t, ds)

	// onePass writes at the top of a quantization bucket and then, at the far end
	// of that same bucket, checks that the revision advertised there is still
	// readable.
	//
	// Every revision goes stale once it is older than the GC window, so a step of
	// this test that takes that long ages its own revision out whatever
	// quantization does. onePass therefore times its steps and returns a reason
	// rather than failing when they ran too slowly to conclude anything: the GC
	// window is deliberately only twice the quantization, and a loaded machine
	// overshoots that on its own.
	onePass := func(attempt int) (tuple.Relationship, datastore.Revision, string) {
		// Land just inside a fresh bucket and write there, so that what gets
		// advertised for the rest of the bucket dates from the top of it. Postgres
		// and MySQL advertise the first transaction in the bucket, which is this
		// write; memdb, CRDB and Spanner advertise the bucket start itself.
		time.Sleep(time.Until(nextQuantizationBoundary(time.Now(), quantization)) + clockSkewBuffer)

		rel := makeTestRel(fmt.Sprintf("photo%d", attempt), "owner")
		started := time.Now()
		writtenAt, err := common.WriteRelationships(ctx, ds, tuple.UpdateOperationCreate, rel)
		require.NoError(err)

		// The write's revision was assigned somewhere inside that call, so it is
		// at most this old once the check has run.
		checkErr := ds.CheckRevision(ctx, writtenAt)
		if elapsed := time.Since(started); checkErr != nil && elapsed >= testGCWindow {
			return rel, writtenAt, fmt.Sprintf("writing a relationship and checking its revision took %s, a whole %s GC window", elapsed, testGCWindow)
		}
		require.NoError(checkErr, "a revision that was just written must be readable")

		// Sleep to the far end of the bucket, where the advertised revision is at
		// its oldest and closest to aging out.
		time.Sleep(time.Until(nextQuantizationBoundary(time.Now(), quantization)) - clockSkewBuffer)

		// Sample a few times: every request in this bucket gets the same revision,
		// so an aged-out one fails for all of them, not just one.
		for range 5 {
			started := time.Now()
			optimized, err := ds.OptimizedRevision(ctx)
			require.NoError(err)

			// The advertised revision dates from the start of its bucket at the
			// oldest, so it is at most a quantization plus this sample old.
			checkErr := ds.CheckRevision(ctx, optimized.Revision)
			if elapsed := time.Since(started); checkErr != nil && quantization+elapsed >= testGCWindow {
				return rel, writtenAt, fmt.Sprintf("reading the advertised revision and checking it took %s, which on top of the %s quantization reaches the %s GC window", elapsed, quantization, testGCWindow)
			}
			require.NoError(checkErr,
				"revision advertised at the end of the quantization window must still be within the GC window")
		}

		return rel, writtenAt, ""
	}

	var rel tuple.Relationship
	var writtenAt datastore.Revision
	var tooSlow []string
	for attempt := range maxAttempts {
		var reason string
		rel, writtenAt, reason = onePass(attempt)
		if reason == "" {
			break
		}
		tooSlow = append(tooSlow, reason)
	}
	require.Less(len(tooSlow), maxAttempts, "no attempt ran fast enough to test anything: %v", tooSlow)

	// Now age the write out of the retention window. The second write gives the
	// datastores that read the oldest valid revision off the transaction log a
	// newer transaction to compare against.
	time.Sleep(testGCWindow)

	_, err = common.WriteRelationships(ctx, ds, tuple.UpdateOperationTouch, rel)
	require.NoError(err)

	// This stale error is what every request would get, for the tail of every
	// bucket, if quantization outgrew the retention window.
	revisionErr := datastore.InvalidRevisionError{}
	require.ErrorAs(ds.CheckRevision(ctx, writtenAt), &revisionErr)
	require.Equal(datastore.RevisionStale, revisionErr.Reason())
}

// RevisionQuantizationGridTest checks that OptimizedRevision always returns a boundary of the
// datastore's grid, and that a written revision falls in the window of the first boundary at or
// after it.
func RevisionQuantizationGridTest(t *testing.T, tester DatastoreTester) {
	const quantization = 100 * time.Millisecond

	ds, err := tester.New(t, DefaultRevisionParameters().WithQuantization(quantization), 1)
	require.NoError(t, err)

	provider := datastore.UnwrapAs[datastore.RevisionQuantizationGridProvider](ds)
	if provider == nil {
		t.Skip("datastore has no revision quantization grid")
	}
	grid := provider.RevisionQuantizationGrid()
	require.NotNil(t, grid)

	unquantized, err := tester.New(t, DefaultRevisionParameters(), 1)
	require.NoError(t, err)
	require.Nil(t, datastore.UnwrapAs[datastore.RevisionQuantizationGridProvider](unquantized).RevisionQuantizationGrid())

	written := setupDatastore(t, ds)
	writtenWindow, ok := grid.Window(written)
	require.True(t, ok)
	require.True(t, grid.Boundary(writtenWindow-1).LessThan(written))
	require.False(t, written.GreaterThan(grid.Boundary(writtenWindow)))

	// memdb returns its head revision until its first write is older than a boundary, so wait for that.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		optimized, err := ds.OptimizedRevision(t.Context())
		require.NoError(c, err)

		k, ok := grid.Window(optimized.Revision)
		require.True(c, ok)
		require.True(c, grid.Boundary(k).Equal(optimized.Revision), "optimized revision %s is not the grid boundary %s", optimized.Revision, grid.Boundary(k))
		require.GreaterOrEqual(c, k, writtenWindow)
	}, 10*time.Second, quantization/4)

	_, ok = grid.Window(datastore.NoRevision)
	require.False(t, ok)
}

// nextQuantizationBoundary returns the start of the bucket after the one
// containing now.
func nextQuantizationBoundary(now time.Time, quantization time.Duration) time.Time {
	return now.Truncate(quantization).Add(quantization)
}

func CheckRevisionsTest(t *testing.T, tester DatastoreTester) {
	require := require.New(t)
	gcRunInterval := 10 * time.Second
	ds, err := tester.New(t, DefaultRevisionParameters().
		WithGCRunInterval(GCRunInterval(gcRunInterval)), 1)
	require.NoError(err)

	ctx, cancel := context.WithTimeout(t.Context(), gcRunInterval)
	defer cancel()

	// Write a new revision.
	writtenRev, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.LegacyWriteNamespaces(ctx, ns.Namespace("foo/somethingnew1"))
	})
	require.NoError(err)
	require.NoError(ds.CheckRevision(ctx, writtenRev), "expected written revision to be valid in GC Window")

	headResult, err := ds.HeadRevision(ctx)
	require.NoError(err)
	head := headResult.Revision

	// Check the head revision is valid
	require.NoError(ds.CheckRevision(ctx, head), "expected head revision to be valid in GC Window")

	// Write a new revision.
	writtenRev, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.LegacyWriteNamespaces(ctx, ns.Namespace("foo/somethingnew2"))
	})
	require.NoError(err)
	require.NoError(ds.CheckRevision(ctx, writtenRev), "expected written revision to be valid in GC Window")

	// Check the previous head revision is still valid
	require.NoError(ds.CheckRevision(ctx, head), "expected previous revision to be valid in GC Window")

	// Get the updated head revision.
	headResult, err = ds.HeadRevision(ctx)
	require.NoError(err)
	head = headResult.Revision

	// Check the new head revision is valid.
	require.NoError(ds.CheckRevision(ctx, head), "expected head revision to be valid in GC Window")
}

// SequentialRevisionsTest asserts that calls to HeadRevision move the revision forward
func SequentialRevisionsTest(t *testing.T, tester DatastoreTester) {
	require := require.New(t)
	gcRunInterval := 10 * time.Second
	ds, err := tester.New(t, DefaultRevisionParameters().
		WithGCRunInterval(GCRunInterval(gcRunInterval)), 1)
	require.NoError(err)

	ctx, cancel := context.WithTimeout(t.Context(), gcRunInterval)
	defer cancel()

	var previous datastore.Revision
	for range 50 {
		headResult, err := ds.HeadRevision(ctx)
		require.NoError(err)
		head := headResult.Revision
		require.NoError(ds.CheckRevision(ctx, head), "expected head revision to be valid in GC Window")

		if previous != nil {
			require.True(head.GreaterThan(previous) || head.Equal(previous))
		}

		previous = head
	}
}

// ConcurrentRevisionsTest asserts that concurrent calls to HeadRevision move the revision forward
func ConcurrentRevisionsTest(t *testing.T, tester DatastoreTester) {
	require := require.New(t)
	gcRunInterval := 10 * time.Second
	ds, err := tester.New(t, DefaultRevisionParameters().
		WithGCRunInterval(GCRunInterval(gcRunInterval)), 1)
	require.NoError(err)

	ctx, cancel := context.WithTimeout(t.Context(), gcRunInterval)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(10)

	startingRevResult, err := ds.HeadRevision(ctx)
	require.NoError(err)
	startingRev := startingRevResult.Revision

	errCh := make(chan error, 10*5)

	for range 10 {
		go func() {
			defer wg.Done()

			for range 5 {
				headResult, err := ds.HeadRevision(ctx)
				if err != nil {
					errCh <- fmt.Errorf("HeadRevision error: %w", err)
					continue
				}
				head := headResult.Revision
				if err := ds.CheckRevision(ctx, head); err != nil {
					errCh <- fmt.Errorf("CheckRevision error: %w", err)
					continue
				}
				if !head.GreaterThan(startingRev) && !head.Equal(startingRev) {
					errCh <- errors.New("head revision is not greater than or equal to startingRev")
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(err)
	}
}
