package v1_test

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/testserver"
	"github.com/authzed/spicedb/pkg/tuple"
)

// newCyclicCluster starts a single-node test cluster and loads the given schema and relationships.
func newCyclicCluster(t *testing.T, schema string, rels []string) v1.PermissionsServiceClient {
	t.Helper()

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
	require.NoError(t, err)

	conn := testserver.TestClusterWithDispatch(t, 1, ds)[0]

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

func cyclicFullyConsistent() *v1.Consistency {
	return &v1.Consistency{Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true}}
}

func cyclicSubjectRef(subject string) *v1.SubjectReference {
	onr := tuple.MustParseSubjectONR(subject)
	ref := &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: onr.ObjectType, ObjectId: onr.ObjectID}}
	if onr.Relation != tuple.Ellipsis {
		ref.OptionalRelation = onr.Relation
	}
	return ref
}

// cyclicCheck runs `resource#permission@subject` and returns HAS, NO,
// CONDITIONAL or "ERROR: <message>".
func cyclicCheck(t *testing.T, client v1.PermissionsServiceClient, rel string) string {
	t.Helper()

	resourceAndPermission, subject, ok := strings.Cut(rel, "@")
	require.True(t, ok, "malformed check %q", rel)
	resource := tuple.MustParseONR(resourceAndPermission)

	resp, err := client.CheckPermission(t.Context(), &v1.CheckPermissionRequest{
		Consistency: cyclicFullyConsistent(),
		Resource:    &v1.ObjectReference{ObjectType: resource.ObjectType, ObjectId: resource.ObjectID},
		Permission:  resource.Relation,
		Subject:     cyclicSubjectRef(subject),
	})
	if err != nil {
		return "ERROR: " + err.Error()
	}
	return permissionshipOutcome(resp.Permissionship)
}

func permissionshipOutcome(p v1.CheckPermissionResponse_Permissionship) string {
	switch p {
	case v1.CheckPermissionResponse_PERMISSIONSHIP_HAS_PERMISSION:
		return "HAS"
	case v1.CheckPermissionResponse_PERMISSIONSHIP_CONDITIONAL_PERMISSION:
		return "CONDITIONAL"
	default:
		return "NO"
	}
}

// collectStream reads all IDs from a lookup stream until EOF or an error.
func collectStream[R any](recv func() (R, error), id func(R) string) ([]string, error) {
	ids := []string{}
	for {
		resp, err := recv()
		if errors.Is(err, io.EOF) {
			return ids, nil
		}
		if err != nil {
			return ids, err
		}
		ids = append(ids, id(resp))
	}
}

func cyclicLookupResources(t *testing.T, client v1.PermissionsServiceClient, resourceType, permission, subject string) ([]string, error) {
	t.Helper()
	stream, err := client.LookupResources(t.Context(), &v1.LookupResourcesRequest{
		Consistency:        cyclicFullyConsistent(),
		ResourceObjectType: resourceType,
		Permission:         permission,
		Subject:            cyclicSubjectRef(subject),
	})
	require.NoError(t, err)
	return collectStream(stream.Recv, func(r *v1.LookupResourcesResponse) string { return r.ResourceObjectId })
}

// TestCheckDeterministicOnCyclicData verifies that repeated Check calls return
// consistent results when a valid path races against a cyclic branch.
func TestCheckDeterministicOnCyclicData(t *testing.T) {
	const repetitions = 50

	const schema = `
definition user {}

definition node {
	relation link: node
	relation mem: user
	permission deep = mem + link->deep
}

definition res {
	relation start: node
	relation parent: res
	permission loop = parent->loop
	permission deep_or_loop = start->deep + loop
	permission loop_or_deep = loop + start->deep
	permission deep_and_loop = start->deep & loop
	permission loop_and_deep = loop & start->deep
}`

	lengths := []int{20, 47}
	var rels []string
	for _, l := range lengths {
		for i := range l {
			rels = append(rels, fmt.Sprintf("node:c%d_%d#link@node:c%d_%d", l, i, l, i+1))
		}
		rels = append(rels,
			fmt.Sprintf("node:c%d_%d#mem@user:tom", l, l),
			fmt.Sprintf("res:r%d#start@node:c%d_0", l, l),
			fmt.Sprintf("res:r%d#parent@res:r%d", l, l),
		)
	}

	client := newCyclicCluster(t, schema, rels)

	for _, l := range lengths {
		for _, tc := range []struct {
			permission, subject, want string
		}{
			{"deep_or_loop", "tom", "HAS"},
			{"loop_or_deep", "tom", "HAS"},
			{"deep_and_loop", "nobody", "NO"},
			{"loop_and_deep", "nobody", "NO"},
		} {
			rel := fmt.Sprintf("res:r%d#%s@user:%s", l, tc.permission, tc.subject)
			t.Run(rel, func(t *testing.T) {
				outcomes := map[string]int{}
				for range repetitions {
					outcome := cyclicCheck(t, client, rel)
					if strings.HasPrefix(outcome, "ERROR: ") {
						outcome = "ERROR"
					}
					outcomes[outcome]++
				}
				require.Equal(t, map[string]int{tc.want: repetitions}, outcomes,
					"outcomes over %d repetitions of the same Check", repetitions)
			})
		}
	}
}

// TestCheckBulkPermissionsOnCyclicData verifies that a cyclic check in a bulk
// request does not affect other checks in the same batch.
func TestCheckBulkPermissionsOnCyclicData(t *testing.T) {
	const schema = `
definition user {}

definition group {
	relation member: user | group#member
}`
	client := newCyclicCluster(t, schema, []string{
		"group:a#member@group:b#member",
		"group:b#member@group:a#member",
		"group:c#member@user:fred",
	})

	require.Equal(t, "HAS", cyclicCheck(t, client, "group:c#member@user:fred"), "group:c alone")

	resp, err := client.CheckBulkPermissions(t.Context(), &v1.CheckBulkPermissionsRequest{
		Consistency: cyclicFullyConsistent(),
		Items: []*v1.CheckBulkPermissionsRequestItem{
			{
				Resource:   &v1.ObjectReference{ObjectType: "group", ObjectId: "c"},
				Permission: "member",
				Subject:    cyclicSubjectRef("user:fred"),
			},
			{
				Resource:   &v1.ObjectReference{ObjectType: "group", ObjectId: "b"},
				Permission: "member",
				Subject:    cyclicSubjectRef("user:fred"),
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.Pairs, 2)

	outcome := func(pair *v1.CheckBulkPermissionsPair) string {
		if e := pair.GetError(); e != nil {
			return "ERROR: " + e.GetMessage()
		}
		return permissionshipOutcome(pair.GetItem().GetPermissionship())
	}
	require.Equal(t, "HAS", outcome(resp.Pairs[0]), "group:c in a bulk check with group:b")
	require.Equal(t, "NO", outcome(resp.Pairs[1]), "group:b in a bulk check with group:c")
}

// TestLookupResourcesForUsersetSubjectOnCyclicData verifies that LookupResources
// with a userset subject (group:a#member) terminates on cyclic group memberships
// and returns both groups in the cycle.
func TestLookupResourcesForUsersetSubjectOnCyclicData(t *testing.T) {
	client := newCyclicCluster(t, `
definition user {}

definition group {
	relation member: user | group#member
}`, []string{
		"group:a#member@group:b#member",
		"group:b#member@group:a#member",
		"group:a#member@user:tom",
	})

	got, err := cyclicLookupResources(t, client, "group", "member", "group:a#member")
	require.NoError(t, err, "stream delivered %v before the error", got)
	require.ElementsMatch(t, []string{"a", "b"}, got)
}
