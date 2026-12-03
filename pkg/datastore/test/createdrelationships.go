package test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	"github.com/authzed/spicedb/pkg/datastore/queryshape"
	ns "github.com/authzed/spicedb/pkg/namespace"
	"github.com/authzed/spicedb/pkg/schemadsl/compiler"
	"github.com/authzed/spicedb/pkg/schemadsl/generator"
	"github.com/authzed/spicedb/pkg/tuple"
)

// setUpCreatedRelationshipsReader returns the datastore's CreatedRelationshipsReader, skipping
// the test if it has none, after writing a schema so that there is a schema hash lock.
func setUpCreatedRelationshipsReader(t *testing.T, tester DatastoreTester) (datastore.Datastore, datastore.CreatedRelationshipsReader) {
	ds, err := tester.New(t, DefaultRevisionParameters(), 1)
	require.NoError(t, err)

	reader := datastore.UnwrapAs[datastore.CreatedRelationshipsReader](ds)
	if reader == nil {
		t.Skip("datastore does not implement CreatedRelationshipsReader")
	}

	defs := []compiler.SchemaDefinition{ns.Namespace("user")}
	schemaText, _, err := generator.GenerateSchema(t.Context(), defs)
	require.NoError(t, err)
	writeSchema(t.Context(), t, ds, defs, schemaText)

	return ds, reader
}

// relationshipStringCollector returns a function that collects the results of a relationship
// query as strings, failing t on an error.
func relationshipStringCollector(t *testing.T) func(it datastore.RelationshipIterator, err error) []string {
	return func(it datastore.RelationshipIterator, err error) []string {
		t.Helper()
		require.NoError(t, err)
		var rels []string
		for rel, err := range it {
			require.NoError(t, err)
			rels = append(rels, tuple.MustString(rel))
		}
		return rels
	}
}

// CreatedRelationshipsReaderTest tests that the querier from RelationshipsCreatedAfter returns
// the live relationships created after the baseline revision, filtered and limited in the query.
func CreatedRelationshipsReaderTest(t *testing.T, tester DatastoreTester) {
	ctx := t.Context()
	ds, reader := setUpCreatedRelationshipsReader(t, tester)
	collect := relationshipStringCollector(t)

	write := func(updates ...tuple.RelationshipUpdate) {
		t.Helper()
		_, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			return rwt.WriteRelationships(ctx, updates)
		})
		require.NoError(t, err)
	}

	write(tuple.Create(tuple.MustParse("document:before#viewer@user:tom")))

	baseline, err := reader.CreatedRelationshipsBaseline(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, baseline.SchemaHash)

	write(
		tuple.Create(tuple.MustParse("document:after#viewer@user:tom")),
		tuple.Create(tuple.MustParse("document:after#editor@user:sarah")),
		tuple.Create(tuple.MustParse("document:caveated#viewer@user:tom[somecaveat:{\"a\":1}]")),
		tuple.Create(tuple.MustParse("document:expired#viewer@user:tom[expiration:2000-01-01T00:00:00Z]")),
		tuple.Create(tuple.MustParse("document:deleted#viewer@user:tom")),
		tuple.Create(tuple.MustParse("folder:after#parent@document:after#viewer")),
	)
	write(tuple.Delete(tuple.MustParse("document:deleted#viewer@user:tom")))

	querier, err := reader.RelationshipsCreatedAfter(baseline.Revision)
	require.NoError(t, err)

	t.Run("resource type", func(t *testing.T) {
		// Not "before", which the baseline includes, nor the expired or deleted relationships.
		require.ElementsMatch(t, []string{
			"document:after#viewer@user:tom",
			"document:after#editor@user:sarah",
			"document:caveated#viewer@user:tom[somecaveat:{\"a\":1}]",
		}, collect(querier.QueryRelationships(ctx, datastore.RelationshipsFilter{OptionalResourceType: "document"})))
	})

	t.Run("relation and subject", func(t *testing.T) {
		require.ElementsMatch(t, []string{"document:after#editor@user:sarah"}, collect(querier.QueryRelationships(ctx, datastore.RelationshipsFilter{
			OptionalResourceType:     "document",
			OptionalResourceRelation: "editor",
			OptionalSubjectsSelectors: []datastore.SubjectsSelector{{
				OptionalSubjectType: "user",
				RelationFilter:      datastore.SubjectRelationFilter{}.WithEllipsisRelation(),
			}},
		})))
	})

	t.Run("caveat", func(t *testing.T) {
		require.ElementsMatch(t, []string{"document:caveated#viewer@user:tom[somecaveat:{\"a\":1}]"}, collect(querier.QueryRelationships(ctx, datastore.RelationshipsFilter{
			OptionalResourceType:     "document",
			OptionalCaveatNameFilter: datastore.WithCaveatName("somecaveat"),
		})))
	})

	t.Run("limit", func(t *testing.T) {
		require.Len(t, collect(querier.QueryRelationships(ctx, datastore.RelationshipsFilter{OptionalResourceType: "document"},
			options.WithLimit(options.LimitOne))), 1)
	})

	t.Run("reverse", func(t *testing.T) {
		require.ElementsMatch(t, []string{"folder:after#parent@document:after#viewer"}, collect(querier.ReverseQueryRelationships(ctx, datastore.SubjectsFilter{
			SubjectType:    "document",
			RelationFilter: datastore.SubjectRelationFilter{}.WithRelation("viewer"),
		})))
	})

	t.Run("nothing created after baseline", func(t *testing.T) {
		latest, err := reader.CreatedRelationshipsBaseline(ctx)
		require.NoError(t, err)
		querier, err := reader.RelationshipsCreatedAfter(latest.Revision)
		require.NoError(t, err)
		require.Empty(t, collect(querier.QueryRelationships(ctx, datastore.RelationshipsFilter{OptionalResourceType: "document"})))
	})
}

// CreatedRelationshipsBaselineInFlightTest tests that a relationship write in flight when the
// baseline is taken is either visible at the baseline, as read then, or returned by
// RelationshipsCreatedAfter once it commits: a schema write that checks the relationships at the
// baseline and then those created after it must see every relationship.
//
// The in-flight write holds the schema hash lock while a later write commits, so that the head
// revision is past it. On MySQL, whose revisions are transaction IDs allocated at transaction
// start, the in-flight write's relationships would then be neither visible at the head revision
// when read nor created after it.
func CreatedRelationshipsBaselineInFlightTest(t *testing.T, tester DatastoreTester) {
	ctx := t.Context()
	ds, reader := setUpCreatedRelationshipsReader(t, tester)

	head, err := ds.HeadRevision(ctx)
	require.NoError(t, err)

	inFlightInside := make(chan struct{})
	releaseInFlight := make(chan struct{})
	inFlightDone := make(chan error, 1)
	go func() {
		_, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
			if err := rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{
				tuple.Create(tuple.MustParse("document:inflight#viewer@user:tom")),
			}); err != nil {
				return err
			}
			close(inFlightInside)
			<-releaseInFlight
			return nil
		}, options.WithSchemaHashPrecondition(head.SchemaHash), options.WithDisableRetries(true))
		inFlightDone <- err
	}()
	<-inFlightInside

	_, err = ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{
			tuple.Create(tuple.MustParse("document:later#viewer@user:tom")),
		})
	}, options.WithSchemaHashPrecondition(head.SchemaHash), options.WithDisableRetries(true))
	require.NoError(t, err)

	// Take the baseline and read at it, as a schema write's checks at a snapshot would. This may
	// wait for the in-flight write.
	type baselineRead struct {
		revision datastore.Revision
		visible  []string
		err      error
	}
	readDone := make(chan baselineRead, 1)
	go func() {
		baseline, err := reader.CreatedRelationshipsBaseline(ctx)
		if err != nil {
			readDone <- baselineRead{err: err}
			return
		}
		it, err := ds.SnapshotReader(baseline.Revision).QueryRelationships(ctx, datastore.RelationshipsFilter{OptionalResourceType: "document"},
			options.WithQueryShape(queryshape.FindResourceOfType))
		if err != nil {
			readDone <- baselineRead{err: err}
			return
		}
		var visible []string
		for rel, err := range it {
			if err != nil {
				readDone <- baselineRead{err: err}
				return
			}
			visible = append(visible, tuple.MustString(rel))
		}
		readDone <- baselineRead{revision: baseline.Revision, visible: visible}
	}()

	// Give the baseline time to be taken and read, if it does not wait, before the in-flight
	// write commits.
	time.Sleep(200 * time.Millisecond)
	close(releaseInFlight)
	require.NoError(t, <-inFlightDone)

	read := <-readDone
	require.NoError(t, read.err)

	querier, err := reader.RelationshipsCreatedAfter(read.revision)
	require.NoError(t, err)
	createdAfter := relationshipStringCollector(t)(querier.QueryRelationships(ctx, datastore.RelationshipsFilter{OptionalResourceType: "document"}))

	all := append(append([]string{}, read.visible...), createdAfter...)
	require.ElementsMatch(t, []string{
		"document:inflight#viewer@user:tom",
		"document:later#viewer@user:tom",
	}, all, "visible at the baseline: %v; created after it: %v", read.visible, createdAfter)
}
