//go:build integration

package queryconsistency_test

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/services/integrationtesting/consistencytestutil"
	"github.com/authzed/spicedb/internal/services/integrationtesting/testconfigs"
	"github.com/authzed/spicedb/internal/testserver"
	"github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/cmd/server"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/genutil/mapz"
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/validationfile"
	"github.com/authzed/spicedb/pkg/validationfile/blocks"
)

// TestQueryPlanConsistencyGRPC verifies that the experimental query plan engine
// produces consistent results for LookupResources and LookupSubjects when those
// operations are routed through the permissionServer gRPC handlers
// (lookupResourcesWithQueryPlan / lookupSubjectsWithQueryPlan).
//
// It iterates the same validation files as TestConsistency, spins up a server
// with both "lr" and "ls" query-plan flags enabled, and then verifies that the
// set of returned resource/subject IDs matches the expected accessibility set.
//
// Note: the query plan handlers do not yet support cursor pagination or wildcard
// exclusions, so this test intentionally uses unpaginated single-shot calls and
// only checks set membership rather than running the full validateLookupResources
// / validateLookupSubjects suite.
func TestQueryPlanConsistencyGRPC(t *testing.T) { // nolint:tparallel
	consistencyTestFiles, err := testconfigs.List()
	require.NoError(t, err)

	for _, filePath := range consistencyTestFiles {
		t.Run(path.Base(filePath), func(t *testing.T) {
			if slices.Contains(skippedTestConfigs, filePath) {
				t.Skip("skipping grpc consistency test: " + filePath)
			}
			t.Parallel()
			runQueryPlanConsistencyGRPCForFile(t, filePath)
		})
	}
}

// runQueryPlanConsistencyGRPCForFile spins up a full gRPC server with both the
// "lr" and "ls" experimental query plan flags enabled, then validates that
// LookupResources and LookupSubjects return the correct set of IDs for every
// resource-type × subject combination in the validation file.
func runQueryPlanConsistencyGRPCForFile(t *testing.T, filePath string) {
	options := []server.ConfigOption{
		server.WithDispatchChunkSize(10),
		server.WithExperimentalQueryPlan("check"),
		server.WithExperimentalQueryPlan("lr"),
		server.WithExperimentalQueryPlan("ls"),
	}

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, testTimedelta, memdb.DisableGC)
	require.NoError(t, err)

	populated, _, err := validationfile.PopulateFromFS(t.Context(), datalayer.NewDataLayer(ds), types.Default.TypeSet, testconfigs.FS, filePath)
	require.NoError(t, err)

	connections := testserver.TestClusterWithDispatch(t, 1, ds, options...)

	dl := datalayer.NewDataLayer(ds)

	dsCtx := datalayer.ContextWithHandle(t.Context())
	require.NoError(t, datalayer.SetInContext(dsCtx, dl))
	cad := consistencytestutil.ConsistencyClusterAndData{
		Conn:      connections[0],
		DataStore: ds,
		Ctx:       dsCtx,
		Populated: populated,
	}

	headRevision, err := cad.DataStore.HeadRevision(cad.Ctx)
	require.NoError(t, err)

	accessibilitySet := consistencytestutil.BuildAccessibilitySet(t, cad.Ctx, cad.Populated, cad.DataStore)

	tester := consistencytestutil.NewServiceTester(cad.Conn)
	t.Run(tester.Name(), func(t *testing.T) {
		validateQueryPlanCheck(t, cad, tester, headRevision.Revision)
		validateQueryPlanLookupResources(t, cad, tester, headRevision.Revision, accessibilitySet)
		validateQueryPlanLookupSubjects(t, cad, tester, headRevision.Revision, accessibilitySet)
	})
}

// validateQueryPlanCheck runs every assertion defined in the validation files
// through the gRPC CheckPermission handler (which is routed to the query plan
// engine via the "check" experimental flag) and verifies the returned
// permissionship matches the asserted value.
func validateQueryPlanCheck(
	t *testing.T,
	cad consistencytestutil.ConsistencyClusterAndData,
	tester consistencytestutil.ServiceTester,
	revision datastore.Revision,
) {
	t.Run("check", func(t *testing.T) {
		for _, parsedFile := range cad.Populated.ParsedFiles {
			for _, entry := range []struct {
				name                   string
				assertions             []blocks.Assertion
				expectedPermissionship v1.CheckPermissionResponse_Permissionship
			}{
				{
					"true",
					parsedFile.Assertions.AssertTrue,
					v1.CheckPermissionResponse_PERMISSIONSHIP_HAS_PERMISSION,
				},
				{
					"caveated",
					parsedFile.Assertions.AssertCaveated,
					v1.CheckPermissionResponse_PERMISSIONSHIP_CONDITIONAL_PERMISSION,
				},
				{
					"false",
					parsedFile.Assertions.AssertFalse,
					v1.CheckPermissionResponse_PERMISSIONSHIP_NO_PERMISSION,
				},
			} {
				t.Run(entry.name, func(t *testing.T) {
					for _, assertion := range entry.assertions {
						assertion := assertion
						t.Run(assertion.RelationshipWithContextString, func(t *testing.T) {
							rel := assertion.Relationship
							permissionship, err := tester.Check(t.Context(), rel.Resource, rel.Subject, revision, assertion.CaveatContext)
							require.NoError(t, err)
							require.Equal(t, entry.expectedPermissionship, permissionship,
								"query plan Check assertion `%s` returned %s; expected %s",
								tuple.MustString(rel), permissionship, entry.expectedPermissionship)
						})
					}
				})
			}
		}
	})
}

// validateQueryPlanLookupResources checks that for each resource-type × subject
// pair the query plan handler returns exactly the same resource IDs as the
// accessibility set expects. Pagination is not tested here because the query
// plan handlers do not yet implement cursor-based pagination.
func validateQueryPlanLookupResources(
	t *testing.T,
	cad consistencytestutil.ConsistencyClusterAndData,
	tester consistencytestutil.ServiceTester,
	revision datastore.Revision,
	accessibilitySet *consistencytestutil.AccessibilitySet,
) {
	t.Run("lookup_resources", func(t *testing.T) {
		testForEachResourceTypeInPopulated(t, cad.Populated,
			func(t *testing.T, resourceRelation tuple.RelationReference) {
				for _, subject := range accessibilitySet.AllSubjectsNoWildcards() {
					t.Run(tuple.StringONR(subject), func(t *testing.T) {
						accessibleResources := accessibilitySet.LookupAccessibleResources(resourceRelation, subject)

						// Single unpaginated call (limit=0 means no limit).
						foundResources, _, err := tester.LookupResources(t.Context(), resourceRelation, subject, revision, nil, 0, nil)
						require.NoError(t, err)

						resolvedIDs := make([]string, 0, len(foundResources))
						for _, r := range foundResources {
							resolvedIDs = append(resolvedIDs, r.ResourceObjectId)
						}

						require.ElementsMatch(t,
							slices.Collect(maps.Keys(accessibleResources)),
							resolvedIDs,
							"query plan LookupResources mismatch for %s#%s / subject %s",
							resourceRelation.ObjectType, resourceRelation.Relation, tuple.StringONR(subject),
						)
					})
				}
			})
	})
}

// validateQueryPlanLookupSubjects checks that for each resource × subject-type
// pair the query plan handler returns at least the subjects the accessibility
// set defines as directly accessible. Wildcard exclusion checking is omitted
// because the query plan handler does not yet populate ExcludedSubjects.
//
// It additionally enforces a Check ↔ LookupSubjects consistency invariant:
// every concrete (non-wildcard) subject returned with HAS_PERMISSION must also
// pass CheckPermission against the same resource. This catches cases where
// LookupSubjects re-admits a subject that an upstream wildcard exclusion had
// removed (e.g. wildcard-main exclusion intersected with a concrete set).
func validateQueryPlanLookupSubjects(
	t *testing.T,
	cad consistencytestutil.ConsistencyClusterAndData,
	tester consistencytestutil.ServiceTester,
	revision datastore.Revision,
	accessibilitySet *consistencytestutil.AccessibilitySet,
) {
	t.Run("lookup_subjects", func(t *testing.T) {
		testForEachResourceInPopulated(t, cad.Populated, accessibilitySet,
			func(t *testing.T, resource tuple.ObjectAndRelation) {
				for _, subjectType := range accessibilitySet.SubjectTypes() {
					t.Run(fmt.Sprintf("%s#%s", subjectType.ObjectType, subjectType.Relation),
						func(t *testing.T) {
							resolvedSubjects, err := tester.LookupSubjects(t.Context(), resource, subjectType, revision, nil)
							require.NoError(t, err)

							// The accessibility set only covers directly-accessible defined subjects;
							// it does not include inferred subjects or wildcards, so we check subset.
							expectedDefinedSubjects := accessibilitySet.DirectlyAccessibleDefinedSubjectsOfType(resource, subjectType)
							requireSubsetOf(t,
								slices.Collect(maps.Keys(resolvedSubjects)),
								slices.Collect(maps.Keys(expectedDefinedSubjects)),
							)

							// Cross-check every concrete (non-wildcard) subject returned with
							// HAS_PERMISSION against CheckPermission. LookupSubjects must not
							// claim permission for a subject that Check denies.
							for subjectID, resp := range resolvedSubjects {
								if subjectID == tuple.PublicWildcard {
									continue
								}
								if resp.Subject.Permissionship != v1.LookupPermissionship_LOOKUP_PERMISSIONSHIP_HAS_PERMISSION {
									continue
								}
								subjectONR := tuple.ObjectAndRelation{
									ObjectType: subjectType.ObjectType,
									ObjectID:   subjectID,
									Relation:   subjectType.Relation,
								}
								permissionship, err := tester.Check(t.Context(), resource, subjectONR, revision, nil)
								require.NoError(t, err)
								require.Equal(t, v1.CheckPermissionResponse_PERMISSIONSHIP_HAS_PERMISSION, permissionship,
									"LookupSubjects returned %s as a subject of %s#%s with HAS_PERMISSION, but Check returned %s",
									subjectID, resource.ObjectType, resource.Relation, permissionship)
							}
						})
				}
			})
	})
}

// testForEachResourceTypeInPopulated runs a subtest for every relation on every
// namespace defined in the populated validation file. Each resource type × relation
// pair gets its own "<namespace>_<relation>" subtest.
func testForEachResourceTypeInPopulated(
	t *testing.T,
	populated *validationfile.PopulatedValidationFile,
	handler func(t *testing.T, resourceRelation tuple.RelationReference),
) {
	t.Helper()
	for _, resourceType := range populated.NamespaceDefinitions {
		for _, relation := range resourceType.Relation {
			t.Run(fmt.Sprintf("%s_%s", resourceType.Name, relation.Name),
				func(t *testing.T) {
					handler(t, tuple.RelationReference{
						ObjectType: resourceType.Name,
						Relation:   relation.Name,
					})
				})
		}
	}
}

// testForEachResourceInPopulated runs a subtest for every resource instance
// present in the accessibility set, filtered by namespace definitions. Each
// resource instance gets its own "<namespace>:<id>#<relation>" subtest.
func testForEachResourceInPopulated(
	t *testing.T,
	populated *validationfile.PopulatedValidationFile,
	accessibilitySet *consistencytestutil.AccessibilitySet,
	handler func(t *testing.T, resource tuple.ObjectAndRelation),
) {
	t.Helper()
	for _, resourceType := range populated.NamespaceDefinitions {
		resources, ok := accessibilitySet.ResourcesByNamespace.Get(resourceType.Name)
		if !ok {
			continue
		}
		for _, relation := range resourceType.Relation {
			for _, resource := range resources {
				t.Run(fmt.Sprintf("%s:%s#%s", resourceType.Name, resource.ObjectID, relation.Name),
					func(t *testing.T) {
						handler(t, tuple.ObjectAndRelation{
							ObjectType: resourceType.Name,
							ObjectID:   resource.ObjectID,
							Relation:   relation.Name,
						})
					})
			}
		}
	}
}

func requireSubsetOf(t *testing.T, found []string, expected []string) {
	expectedSet := mapz.NewSet(expected...)
	if expectedSet.IsSubsetOf(mapz.NewSet(found...)) {
		return
	}

	require.Empty(t, expectedSet.Subtract(mapz.NewSet(found...)).AsSlice(), "missing expected object IDs")
}

const queryPlanWildcardSchema = `definition user {}
definition group {
	relation direct: user | user:*
	permission anyone = direct
}
definition doc {
	relation viewer: user | user:* | group#anyone
	relation banned: user | user:*
	relation editor: user | user:*
	permission view = viewer
	permission view_not_banned = viewer - banned
	permission editor_and_viewer = editor & viewer
}`

var queryPlanWildcardRelationships = []string{
	"doc:d1#viewer@user:*",
	"doc:d3#viewer@group:w#anyone",
	"group:w#direct@user:*",
	"doc:d5#viewer@user:*",
	"doc:d5#banned@user:tom",
	"doc:d7#editor@user:*",
	"doc:d7#viewer@user:*",
}

func newQueryPlanWildcardCluster(t *testing.T) v1.PermissionsServiceClient {
	t.Helper()
	return newSingleNodeCluster(t, true, queryPlanWildcardSchema, queryPlanWildcardRelationships)
}

func newSingleNodeCluster(t *testing.T, queryPlan bool, schema string, rels []string) v1.PermissionsServiceClient {
	t.Helper()

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, testTimedelta, memdb.DisableGC)
	require.NoError(t, err)

	var opts []server.ConfigOption
	if queryPlan {
		opts = append(opts,
			server.WithExperimentalQueryPlan("check"),
			server.WithExperimentalQueryPlan("lr"),
			server.WithExperimentalQueryPlan("ls"),
		)
	}
	conn := testserver.TestClusterWithDispatch(t, 1, ds, opts...)[0]

	_, err = v1.NewSchemaServiceClient(conn).WriteSchema(t.Context(), &v1.WriteSchemaRequest{Schema: schema})
	require.NoError(t, err)

	updates := make([]*v1.RelationshipUpdate, 0, len(rels))
	for _, r := range rels {
		updates = append(updates, &v1.RelationshipUpdate{
			Operation:    v1.RelationshipUpdate_OPERATION_TOUCH,
			Relationship: tuple.ToV1Relationship(tuple.MustParse(r)),
		})
	}
	client := v1.NewPermissionsServiceClient(conn)
	_, err = client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{Updates: updates})
	require.NoError(t, err)

	return client
}

func fullyConsistent() *v1.Consistency {
	return &v1.Consistency{Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true}}
}

// TestQueryPlanGRPCCheckRejectsWildcardSubject verifies that CheckPermission
// rejects wildcard subjects with InvalidArgument.
func TestQueryPlanGRPCCheckRejectsWildcardSubject(t *testing.T) {
	client := newQueryPlanWildcardCluster(t)

	resp, err := client.CheckPermission(t.Context(), &v1.CheckPermissionRequest{
		Consistency: fullyConsistent(),
		Resource:    &v1.ObjectReference{ObjectType: "doc", ObjectId: "d1"},
		Permission:  "view",
		Subject:     &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: tuple.PublicWildcard}},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err),
		"expected InvalidArgument for a wildcard subject; got response %v, error %v", resp, err)
}

// TestQueryPlanGRPCLookupSubjectsReturnsWildcards verifies that LookupSubjects
// returns wildcard subjects along with any excluded concrete subjects.
func TestQueryPlanGRPCLookupSubjectsReturnsWildcards(t *testing.T) {
	client := newQueryPlanWildcardCluster(t)

	for _, tc := range []struct {
		resourceID, permission string
		want                   []string
	}{
		{"d1", "view", []string{"*"}},
		{"d3", "view", []string{"*"}},
		{"d5", "view_not_banned", []string{"* except tom"}},
		{"d7", "editor_and_viewer", []string{"*"}},
	} {
		t.Run(tc.resourceID+"#"+tc.permission, func(t *testing.T) {
			stream, err := client.LookupSubjects(t.Context(), &v1.LookupSubjectsRequest{
				Consistency:       fullyConsistent(),
				Resource:          &v1.ObjectReference{ObjectType: "doc", ObjectId: tc.resourceID},
				Permission:        tc.permission,
				SubjectObjectType: "user",
			})
			require.NoError(t, err)

			got := []string{}
			for {
				resp, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)

				id := resp.Subject.SubjectObjectId
				if len(resp.ExcludedSubjects) > 0 {
					excluded := make([]string, 0, len(resp.ExcludedSubjects))
					for _, e := range resp.ExcludedSubjects {
						excluded = append(excluded, e.SubjectObjectId)
					}
					slices.Sort(excluded)
					id += " except " + strings.Join(excluded, "+")
				}
				got = append(got, id)
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

// TestQueryPlanGRPCMaxDepthIsFailedPrecondition verifies that exceeding max
// recursion depth returns FailedPrecondition.
func TestQueryPlanGRPCMaxDepthIsFailedPrecondition(t *testing.T) {
	const chainLength = 60 // exceeds default max depth of 50

	rels := make([]string, 0, chainLength+1)
	for i := range chainLength {
		rels = append(rels, fmt.Sprintf("group:g%d#member@group:g%d#member", i, i+1))
	}
	rels = append(rels, fmt.Sprintf("group:g%d#member@user:tom", chainLength))

	const schema = `definition user {}
definition group {
	relation member: user | group#member
}`

	for _, engine := range []struct {
		name      string
		queryPlan bool
	}{
		{"classic", false},
		{"query plan", true},
	} {
		t.Run(engine.name, func(t *testing.T) {
			client := newSingleNodeCluster(t, engine.queryPlan, schema, rels)

			resp, err := client.CheckPermission(t.Context(), &v1.CheckPermissionRequest{
				Consistency: fullyConsistent(),
				Resource:    &v1.ObjectReference{ObjectType: "group", ObjectId: "g0"},
				Permission:  "member",
				Subject:     &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: "tom"}},
			})
			require.Equal(t, codes.FailedPrecondition, status.Code(err),
				"expected FailedPrecondition for a traversal deeper than the maximum depth; got response %v, error %v", resp, err)
		})
	}
}
