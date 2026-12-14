//go:build integration || datastoreconsistency

package integrationtesting_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/services/integrationtesting/consistencytestutil"
	"github.com/authzed/spicedb/internal/testserver"
	"github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/cmd/server"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/development"
	"github.com/authzed/spicedb/pkg/schema"
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/validationfile"
)

const testTimedelta = 1 * time.Second

type selfKeywordLookupResources struct {
	resourceRelation    tuple.RelationReference
	subjectID           string
	expectedResourceIDs []string
}

type selfKeywordLookupSubjects struct {
	resource           tuple.ObjectAndRelation
	expectedSubjectIDs []string
}

// TestConsistencyWithSelfKeyword exercises schemas using the `self` keyword, which
// cannot flow through the generic consistency suite (TestConsistencyPerDatastore)
// because the integration test harness can't deal with logic that doesn't have a
// concrete relation associated with it as of time of writing. It runs against the
// in-memory datastore only, as the behavior under test is engine-independent.
// TODO: remove this test and rename the self*.yaml.skip files to drop the .skip suffix
func TestConsistencyWithSelfKeyword(t *testing.T) {
	testCases := []struct {
		file            string
		lookupResources []selfKeywordLookupResources
		lookupSubjects  []selfKeywordLookupSubjects
	}{
		{
			file: "testconfigs/self.yaml.skip",
			lookupResources: []selfKeywordLookupResources{
				// alice is related to herself and to bob
				{tuple.RelationReference{ObjectType: "user", Relation: "me_or_related"}, "alice", []string{"alice", "bob"}},
				// bob is related only to himself
				{tuple.RelationReference{ObjectType: "user", Relation: "me_or_related"}, "bob", []string{"bob"}},
			},
			lookupSubjects: []selfKeywordLookupSubjects{
				{tuple.ONR("user", "alice", "me_or_related"), []string{"alice"}},
				{tuple.ONR("user", "bob", "me_or_related"), []string{"bob", "alice"}},
			},
		},
		{
			file: "testconfigs/selfsetoperations.yaml.skip",
			lookupResources: []selfKeywordLookupResources{
				// self in an intersection, reached through an arrow: only tom has the role
				{tuple.RelationReference{ObjectType: "meeting", Relation: "edit"}, "tom", []string{"m1", "m2"}},
				{tuple.RelationReference{ObjectType: "meeting", Relation: "edit"}, "fred", []string{}},
				{tuple.RelationReference{ObjectType: "user", Relation: "as_participant"}, "tom", []string{"tom"}},
				{tuple.RelationReference{ObjectType: "user", Relation: "as_participant"}, "fred", []string{}},
				// self in an exclusion: fred is blocked
				{tuple.RelationReference{ObjectType: "user", Relation: "eligible"}, "tom", []string{"tom"}},
				{tuple.RelationReference{ObjectType: "user", Relation: "eligible"}, "fred", []string{}},
			},
			lookupSubjects: []selfKeywordLookupSubjects{
				{tuple.ONR("meeting", "m2", "edit"), []string{"tom"}},
				{tuple.ONR("meeting", "m3", "edit"), []string{}},
				{tuple.ONR("user", "tom", "as_participant"), []string{"tom"}},
				{tuple.ONR("user", "tom", "eligible"), []string{"tom"}},
				{tuple.ONR("user", "fred", "eligible"), []string{}},
			},
		},
	}

	for _, tc := range testCases {
		for _, lrVersion := range []string{"lr2", "lr3"} {
			t.Run(tc.file+"/"+lrVersion, func(t *testing.T) {
				runSelfKeywordConsistency(t, tc.file, lrVersion, tc.lookupResources, tc.lookupSubjects)
			})
		}
	}
}

func runSelfKeywordConsistency(t *testing.T, file string, lrVersion string, lookupResources []selfKeywordLookupResources, lookupSubjects []selfKeywordLookupSubjects) {
	options := []server.ConfigOption{
		server.WithDispatchChunkSize(5),
		server.WithEnableExperimentalLookupResources(true),
		server.WithExperimentalLookupResourcesVersion(lrVersion),
	}

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, testTimedelta, memdb.DisableGC)
	require.NoError(t, err)

	dl := datalayer.NewDataLayer(ds)
	dsCtx := datalayer.ContextWithHandle(t.Context())
	require.NoError(t, datalayer.SetInContext(dsCtx, dl))

	populated, _, err := validationfile.PopulateFromFiles(t.Context(), dl, types.Default.TypeSet, []string{file})
	require.NoError(t, err)

	connections := testserver.TestClusterWithDispatch(t, 1, ds, options...)

	cad := consistencytestutil.ConsistencyClusterAndData{
		Conn:      connections[0],
		DataStore: ds,
		Ctx:       dsCtx,
		Populated: populated,
	}

	// Validate the type system for each namespace.
	headRevisionResult, err := ds.HeadRevision(cad.Ctx)
	require.NoError(t, err)
	headRevision := headRevisionResult.Revision

	ts := schema.NewTypeSystem(schema.ResolverForDatastoreReader(ds.SnapshotReader(headRevision)))

	for _, nsDef := range cad.Populated.NamespaceDefinitions {
		_, err := ts.GetValidatedDefinition(cad.Ctx, nsDef.Name)
		require.NoError(t, err)

		_, err = development.AddDefinitionWarnings(cad.Ctx, nsDef, ts)
		// We would normally check to see if there were any warnings; however, some of the integration tests are
		// here to intentionally test things that are warnings-but-not-errors in a schema (like arrow-references-relation).
		// So instead, just validate that warning validation succeeds.
		require.NoError(t, err)
	}

	tester := consistencytestutil.NewServiceTester(cad.Conn)
	accessibilitySet := consistencytestutil.BuildAccessibilitySet(t, cad.Ctx, cad.Populated, cad.DataStore)

	dispatcher := consistencytestutil.CreateDispatcherForTesting(t, false)

	vctx := consistencytestutil.ValidationContext{
		ClusterAndData:   cad,
		AccessibilitySet: accessibilitySet,
		ServiceTester:    tester,
		Revision:         headRevision,
		Dispatcher:       dispatcher,
	}

	// Call a write on each relationship to make sure it type checks.
	consistencytestutil.EnsureRelationshipWrites(t, vctx)

	// Call a read on each relationship resource type and ensure it finds all expected relationships.
	consistencytestutil.ValidateRelationshipReads(t, vctx)

	// Run the assertions defined in the file.
	consistencytestutil.RunAssertions(t, vctx)

	// Run basic expansion on each relation and ensure no errors are raised.
	consistencytestutil.EnsureNoExpansionErrors(t, vctx)

	// We skip validating expansion subjects for this case

	// Validate lookup resources manually for this schema
	for _, lr := range lookupResources {
		foundResources, _, err := vctx.ServiceTester.LookupResources(
			t.Context(),
			lr.resourceRelation,
			tuple.ONR("user", lr.subjectID, tuple.Ellipsis),
			vctx.Revision,
			nil,
			10,
			nil,
		)
		require.NoError(t, err)
		resourceIDs := make([]string, 0, len(foundResources))
		for _, resource := range foundResources {
			resourceIDs = append(resourceIDs, resource.ResourceObjectId)
		}
		require.ElementsMatch(t, lr.expectedResourceIDs, resourceIDs, "unexpected resources for %s#%s and subject user:%s", lr.resourceRelation.ObjectType, lr.resourceRelation.Relation, lr.subjectID)
	}

	// Validate lookup subjects manually for this schema
	for _, ls := range lookupSubjects {
		foundSubjects, err := vctx.ServiceTester.LookupSubjects(
			t.Context(),
			ls.resource,
			tuple.RelationReference{ObjectType: "user"},
			vctx.Revision,
			nil,
		)
		require.NoError(t, err)
		subjectIDs := make([]string, 0, len(foundSubjects))
		for _, subject := range foundSubjects {
			subjectIDs = append(subjectIDs, subject.Subject.SubjectObjectId)
		}
		require.ElementsMatch(t, ls.expectedSubjectIDs, subjectIDs, "unexpected subjects for %s", tuple.StringONR(ls.resource))
	}

	// We skip validating the development expected relations for this schema

	// Ensure that the set of reachable subject types matches the actual reachable subjects.
	consistencytestutil.ValidateReachableSubjectTypes(t, vctx)
}
