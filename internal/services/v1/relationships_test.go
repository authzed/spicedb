package v1_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ccoveille/go-safecast/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"
	"github.com/authzed/grpcutil"

	"github.com/authzed/spicedb/internal/datastore/memdb"
	tf "github.com/authzed/spicedb/internal/testfixtures"
	"github.com/authzed/spicedb/internal/testserver"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
	"github.com/authzed/spicedb/pkg/spiceerrors"
	"github.com/authzed/spicedb/pkg/testutil"
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/zedtoken"
)

func TestReadRelationships(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	testCases := []struct {
		name         string
		filter       *v1.RelationshipFilter
		expectedCode codes.Code
		expected     map[string]struct{}
	}{
		{
			"namespace only",
			&v1.RelationshipFilter{ResourceType: tf.DocumentNS.Name},
			codes.OK,
			map[string]struct{}{
				"document:ownerplan#viewer@user:owner":                                                                              {},
				"document:companyplan#parent@folder:company":                                                                        {},
				"document:masterplan#parent@folder:strategy":                                                                        {},
				"document:masterplan#owner@user:product_manager":                                                                    {},
				"document:masterplan#viewer@user:eng_lead":                                                                          {},
				"document:masterplan#parent@folder:plans":                                                                           {},
				"document:healthplan#parent@folder:plans":                                                                           {},
				"document:specialplan#editor@user:multiroleguy":                                                                     {},
				"document:specialplan#viewer_and_editor@user:multiroleguy":                                                          {},
				"document:specialplan#viewer_and_editor@user:missingrolegal":                                                        {},
				"document:base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==#owner@user:base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==": {},
				"document:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryverylong#owner@user:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryverylong": {},
			},
		},
		{
			"namespace and object id",
			&v1.RelationshipFilter{
				ResourceType:       tf.DocumentNS.Name,
				OptionalResourceId: "healthplan",
			},
			codes.OK,
			map[string]struct{}{
				"document:healthplan#parent@folder:plans": {},
			},
		},
		{
			"namespace and relation",
			&v1.RelationshipFilter{
				ResourceType:     tf.DocumentNS.Name,
				OptionalRelation: "parent",
			},
			codes.OK,
			map[string]struct{}{
				"document:companyplan#parent@folder:company": {},
				"document:masterplan#parent@folder:strategy": {},
				"document:masterplan#parent@folder:plans":    {},
				"document:healthplan#parent@folder:plans":    {},
			},
		},
		{
			"resource id prefix and resource id",
			&v1.RelationshipFilter{
				OptionalResourceId:       "master",
				OptionalResourceIdPrefix: "master",
				OptionalRelation:         "parent",
			},
			codes.InvalidArgument,
			nil,
		},
		{
			"just relation",
			&v1.RelationshipFilter{
				OptionalRelation: "parent",
			},
			codes.OK,
			map[string]struct{}{
				"document:companyplan#parent@folder:company": {},
				"document:masterplan#parent@folder:strategy": {},
				"document:masterplan#parent@folder:plans":    {},
				"document:healthplan#parent@folder:plans":    {},
				"folder:strategy#parent@folder:company":      {},
			},
		},
		{
			"just resource ID",
			&v1.RelationshipFilter{
				OptionalResourceId: "masterplan",
			},
			codes.OK,
			map[string]struct{}{
				"document:masterplan#parent@folder:strategy":     {},
				"document:masterplan#parent@folder:plans":        {},
				"document:masterplan#owner@user:product_manager": {},
				"document:masterplan#viewer@user:eng_lead":       {},
			},
		},
		{
			"just resource ID prefix",
			&v1.RelationshipFilter{
				OptionalResourceIdPrefix: "masterpl",
			},
			codes.OK,
			map[string]struct{}{
				"document:masterplan#parent@folder:strategy":     {},
				"document:masterplan#parent@folder:plans":        {},
				"document:masterplan#owner@user:product_manager": {},
				"document:masterplan#viewer@user:eng_lead":       {},
			},
		},
		{
			"relation and resource ID prefix",
			&v1.RelationshipFilter{
				OptionalRelation:         "parent",
				OptionalResourceIdPrefix: "masterpl",
			},
			codes.OK,
			map[string]struct{}{
				"document:masterplan#parent@folder:strategy": {},
				"document:masterplan#parent@folder:plans":    {},
			},
		},
		{
			"namespace and userset",
			&v1.RelationshipFilter{
				ResourceType: tf.DocumentNS.Name,
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType:       "folder",
					OptionalSubjectId: "plans",
				},
			},
			codes.OK,
			map[string]struct{}{
				"document:masterplan#parent@folder:plans": {},
				"document:healthplan#parent@folder:plans": {},
			},
		},
		{
			"multiple filters",
			&v1.RelationshipFilter{
				ResourceType:       tf.DocumentNS.Name,
				OptionalResourceId: "masterplan",
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType:       "folder",
					OptionalSubjectId: "plans",
				},
			},
			codes.OK,
			map[string]struct{}{
				"document:masterplan#parent@folder:plans": {},
			},
		},
		{
			"bad objectId",
			&v1.RelationshipFilter{
				ResourceType:       tf.DocumentNS.Name,
				OptionalResourceId: "🍣",
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType:       "folder",
					OptionalSubjectId: "plans",
				},
			},
			codes.InvalidArgument,
			nil,
		},
		{
			"bad object relation",
			&v1.RelationshipFilter{
				ResourceType:     tf.DocumentNS.Name,
				OptionalRelation: "ad",
			},
			codes.InvalidArgument,
			nil,
		},
		{
			"bad subject filter",
			&v1.RelationshipFilter{
				ResourceType:       tf.DocumentNS.Name,
				OptionalResourceId: "ma",
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType: "doesnotexist",
				},
			},
			codes.FailedPrecondition,
			nil,
		},
		{
			"empty argument for required filter value",
			&v1.RelationshipFilter{
				ResourceType:          tf.DocumentNS.Name,
				OptionalSubjectFilter: &v1.SubjectFilter{},
			},
			codes.InvalidArgument,
			nil,
		},
		{
			"bad relation filter",
			&v1.RelationshipFilter{
				ResourceType: tf.DocumentNS.Name,
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType: "folder",
					OptionalRelation: &v1.SubjectFilter_RelationFilter{
						Relation: "...",
					},
				},
			},
			codes.InvalidArgument,
			nil,
		},
		{
			"missing namespace",
			&v1.RelationshipFilter{
				ResourceType: "doesnotexist",
			},
			codes.FailedPrecondition,
			nil,
		},
		{
			"missing relation",
			&v1.RelationshipFilter{
				ResourceType:     tf.DocumentNS.Name,
				OptionalRelation: "invalidrelation",
			},
			codes.FailedPrecondition,
			nil,
		},
		{
			"missing subject relation",
			&v1.RelationshipFilter{
				ResourceType: tf.DocumentNS.Name,
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType: "folder",
					OptionalRelation: &v1.SubjectFilter_RelationFilter{
						Relation: "doesnotexist",
					},
				},
			},
			codes.FailedPrecondition,
			nil,
		},
		{
			"invalid filter",
			&v1.RelationshipFilter{
				OptionalResourceId:       "auditors",
				OptionalResourceIdPrefix: "aud",
			},
			codes.InvalidArgument,
			nil,
		},
	}

	for _, pageSize := range []int{0, 1, 5, 10} {
		t.Run(fmt.Sprintf("page%d_", pageSize), func(t *testing.T) {
			for _, delta := range testTimedeltas {
				t.Run(fmt.Sprintf("fuzz%d", delta/time.Millisecond), func(t *testing.T) {
					for _, tc := range testCases {
						t.Run(tc.name, func(t *testing.T) {
							require := require.New(t)

							conn, _, revision := testserver.NewTestServerWithConfig(t, delta, memdb.DisableGC, true,
								testserver.DefaultTestServerConfig,
								tf.StandardDatastoreWithData)
							client := v1.NewPermissionsServiceClient(conn)

							var currentCursor *v1.Cursor

							// Make a copy of the expected map
							testExpected := make(map[string]struct{}, len(tc.expected))
							for k := range tc.expected {
								testExpected[k] = struct{}{}
							}

							uintPageSize, err := safecast.Convert[uint32](pageSize)
							require.NoError(err)
							for range 20 {
								stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
									Consistency: &v1.Consistency{
										Requirement: &v1.Consistency_AtLeastAsFresh{
											AtLeastAsFresh: zedtoken.MustNewFromRevisionForTesting(revision, datalayer.NoSchemaHashInLegacyZedToken),
										},
									},
									RelationshipFilter: tc.filter,
									OptionalLimit:      uintPageSize,
									OptionalCursor:     currentCursor,
								})
								require.NoError(err)

								if tc.expectedCode != codes.OK {
									_, err := stream.Recv()
									grpcutil.RequireStatus(t, tc.expectedCode, err)
									return
								}

								foundCount := 0
								for {
									rel, err := stream.Recv()
									if errors.Is(err, io.EOF) {
										break
									}

									require.NoError(err)

									dsFilter, err := datastore.RelationshipsFilterFromPublicFilter(tc.filter)
									require.NoError(err)

									require.True(dsFilter.Test(tuple.FromV1Relationship(rel.Relationship)), "relationship did not match filter: %v", rel.Relationship)

									relString := tuple.MustV1RelString(rel.Relationship)
									_, found := tc.expected[relString]
									require.True(found, "relationship was not expected: %s", relString)

									_, notFoundTwice := testExpected[relString]
									require.True(notFoundTwice, "relationship was received from service twice: %s", relString)

									delete(testExpected, relString)
									currentCursor = rel.AfterResultCursor
									foundCount++
								}

								if pageSize == 0 {
									break
								}

								require.LessOrEqual(foundCount, pageSize)
								if foundCount < pageSize {
									break
								}
							}

							require.Empty(testExpected, "expected relationships were not received: %v", testExpected)
						})
					}
				})
			}
		})
	}
}

// TestReadRelationshipsOnPermission ensures that attempting to read relationships using a
// filter whose relation is a permission returns a clear error explaining that relationships
// cannot be read on a permission, rather than an opaque "does not have type information" error.
func TestReadRelationshipsOnPermission(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType:     "document",
			OptionalRelation: "view", // `view` is a permission, not a relation.
		},
	})
	require.NoError(err)

	_, err = stream.Recv()
	grpcutil.RequireStatus(t, codes.InvalidArgument, err)
	require.ErrorContains(err, "permission")
	require.ErrorContains(err, "view")
	require.NotContains(err.Error(), "type information",
		"expected a clear permission error, got the opaque type information error: %v", err)
}

// TestDeleteRelationshipsOnPermission ensures that attempting to delete relationships using a
// filter whose relation is a permission returns a clear error rather than an opaque one.
func TestDeleteRelationshipsOnPermission(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	_, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType:     "document",
			OptionalRelation: "view", // `view` is a permission, not a relation.
		},
	})
	grpcutil.RequireStatus(t, codes.InvalidArgument, err)
	require.ErrorContains(err, "permission")
	require.NotContains(err.Error(), "type information",
		"expected a clear permission error, got the opaque type information error: %v", err)
}

func TestWriteRelationships(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	toWrite := []tuple.Relationship{
		tuple.MustParse("document:totallynew#parent@folder:plans"),
		tuple.MustParse("document:--base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==#owner@user:--base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK=="),
		tuple.MustParse("document:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryincrediblysuuperlong#owner@user:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryincrediblysuuperlong"),
	}

	// Write with a failing precondition
	resp, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{{
			Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
			Relationship: tuple.ToV1Relationship(toWrite[0]),
		}},
		OptionalPreconditions: []*v1.Precondition{{
			Operation: v1.Precondition_OPERATION_MUST_MATCH,
			Filter:    tuple.ToV1Filter(toWrite[0]),
		}},
	})
	require.Nil(resp)
	grpcutil.RequireStatus(t, codes.FailedPrecondition, err)
	spiceerrors.RequireReason(t, v1.ErrorReason_ERROR_REASON_WRITE_OR_DELETE_PRECONDITION_FAILURE, err,
		"precondition_operation",
		"precondition_relation",
		"precondition_resource_id",
		"precondition_resource_type",
		"precondition_subject_id",
		"precondition_subject_relation",
		"precondition_subject_type",
	)

	existing := tuple.MustParse(tf.StandardRelationships[0])
	require.NotNil(existing)

	// Write with a succeeding precondition
	toWriteUpdates := make([]*v1.RelationshipUpdate, 0, len(toWrite))
	for _, tpl := range toWrite {
		toWriteUpdates = append(toWriteUpdates, &v1.RelationshipUpdate{
			Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
			Relationship: tuple.ToV1Relationship(tpl),
		})
	}
	resp, err = client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		Updates: toWriteUpdates,
		OptionalPreconditions: []*v1.Precondition{{
			Operation: v1.Precondition_OPERATION_MUST_MATCH,
			Filter:    tuple.ToV1Filter(existing),
		}},
	})
	require.NoError(err)
	require.NotNil(resp.WrittenAt)
	require.NotEmpty(resp.WrittenAt.Token)

	// Ensure the written relationships exist
	for _, tpl := range toWrite {
		findWritten := &v1.RelationshipFilter{
			ResourceType:       tpl.Resource.ObjectType,
			OptionalResourceId: tpl.Resource.ObjectID,
		}

		stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
			RelationshipFilter: findWritten,
		})
		require.NoError(err)
		rel, err := stream.Recv()
		require.NoError(err)

		relStr, err := tuple.V1StringRelationship(rel.Relationship)
		require.NoError(err)
		require.Equal(tuple.MustString(tpl), relStr)

		_, err = stream.Recv()
		require.ErrorIs(err, io.EOF)

		// Delete the written relationship
		deleted, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
			Updates: []*v1.RelationshipUpdate{{
				Operation:    v1.RelationshipUpdate_OPERATION_DELETE,
				Relationship: tuple.ToV1Relationship(tpl),
			}},
		})
		require.NoError(err)

		// Ensure the relationship was deleted
		stream, err = client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
			Consistency: &v1.Consistency{
				Requirement: &v1.Consistency_AtLeastAsFresh{AtLeastAsFresh: deleted.WrittenAt},
			},
			RelationshipFilter: findWritten,
		})
		require.NoError(err)
		_, err = stream.Recv()
		require.ErrorIs(err, io.EOF)
	}
}

func TestDeleteRelationshipViaWriteNoop(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	toDelete := tuple.MustParse("document:totallynew#parent@folder:plans")

	// Delete the non-existent relationship
	_, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{{
			Operation:    v1.RelationshipUpdate_OPERATION_DELETE,
			Relationship: tuple.ToV1Relationship(toDelete),
		}},
	})
	require.NoError(err)
}

func TestWriteExpiringRelationships(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	req := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	toWrite := tuple.MustParse("document:companyplan#expiring_viewer@user:johndoe#...[expiration:2300-01-01T00:00:00Z]")
	relWritten := tuple.ToV1Relationship(toWrite)
	writeReq := &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{{
			Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
			Relationship: relWritten,
		}},
	}

	resp, err := client.WriteRelationships(t.Context(), writeReq)
	req.NoError(err)

	// read relationship back
	relRead := readFirst(req, client, resp.WrittenAt, relWritten)
	req.True(proto.Equal(relWritten, relRead))
}

func TestWriteCaveatedRelationships(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	for _, deleteWithCaveat := range []bool{true, false} {
		t.Run(fmt.Sprintf("with-caveat-%v", deleteWithCaveat), func(t *testing.T) {
			req := require.New(t)

			conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
				testserver.DefaultTestServerConfig,
				tf.StandardDatastoreWithData)
			client := v1.NewPermissionsServiceClient(conn)

			toWrite := tuple.MustParse("document:companyplan#caveated_viewer@user:johndoe#...")
			caveatCtx, err := structpb.NewStruct(map[string]any{"expectedSecret": "hi"})
			req.NoError(err)

			toWrite.OptionalCaveat = &core.ContextualizedCaveat{
				CaveatName: "doesnotexist",
				Context:    caveatCtx,
			}
			toWrite.OptionalCaveat.Context = caveatCtx

			relWritten := tuple.ToV1Relationship(toWrite)
			writeReq := &v1.WriteRelationshipsRequest{
				Updates: []*v1.RelationshipUpdate{{
					Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
					Relationship: relWritten,
				}},
			}

			// Should fail due to non-existing caveat
			ctx := t.Context()
			_, err = client.WriteRelationships(ctx, writeReq)
			grpcutil.RequireStatus(t, codes.InvalidArgument, err)

			req.Contains(err.Error(), "subjects of type `user with doesnotexist` are not allowed on relation `document#caveated_viewer`")

			// should succeed
			relWritten.OptionalCaveat.CaveatName = "test"
			resp, err := client.WriteRelationships(t.Context(), writeReq)
			req.NoError(err)

			// read relationship back
			relRead := readFirst(req, client, resp.WrittenAt, relWritten)
			req.True(proto.Equal(relWritten, relRead))

			// issue the deletion
			relToDelete := tuple.ToV1Relationship(tuple.MustParse("document:companyplan#caveated_viewer@user:johndoe#..."))
			if deleteWithCaveat {
				relToDelete = tuple.ToV1Relationship(tuple.MustParse("document:companyplan#caveated_viewer@user:johndoe#...[test]"))
			}

			deleteReq := &v1.WriteRelationshipsRequest{
				Updates: []*v1.RelationshipUpdate{{
					Operation:    v1.RelationshipUpdate_OPERATION_DELETE,
					Relationship: relToDelete,
				}},
			}

			resp, err = client.WriteRelationships(t.Context(), deleteReq)
			req.NoError(err)

			// ensure the relationship is no longer present.
			stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_AtExactSnapshot{
						AtExactSnapshot: resp.WrittenAt,
					},
				},
				RelationshipFilter: tuple.RelToFilter(relWritten),
			})
			require.NoError(t, err)

			_, err = stream.Recv()
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func readFirst(require *require.Assertions, client v1.PermissionsServiceClient, token *v1.ZedToken, rel *v1.Relationship) *v1.Relationship {
	stream, err := client.ReadRelationships(context.Background(), &v1.ReadRelationshipsRequest{
		Consistency: &v1.Consistency{
			Requirement: &v1.Consistency_AtExactSnapshot{
				AtExactSnapshot: token,
			},
		},
		RelationshipFilter: tuple.RelToFilter(rel),
	})
	require.NoError(err)

	result, err := stream.Recv()
	require.NoError(err)
	return result.Relationship
}

func precondFilter(resType, resID, relation, subType, subID string, subRel *string) *v1.RelationshipFilter {
	var optionalRel *v1.SubjectFilter_RelationFilter
	if subRel != nil {
		optionalRel = &v1.SubjectFilter_RelationFilter{
			Relation: *subRel,
		}
	}

	return &v1.RelationshipFilter{
		ResourceType:       resType,
		OptionalResourceId: resID,
		OptionalRelation:   relation,
		OptionalSubjectFilter: &v1.SubjectFilter{
			SubjectType:       subType,
			OptionalSubjectId: subID,
			OptionalRelation:  optionalRel,
		},
	}
}

func rel(resType, resID, relation, subType, subID, subRel string) *v1.Relationship {
	return &v1.Relationship{
		Resource: &v1.ObjectReference{
			ObjectType: resType,
			ObjectId:   resID,
		},
		Relation: relation,
		Subject: &v1.SubjectReference{
			Object: &v1.ObjectReference{
				ObjectType: subType,
				ObjectId:   subID,
			},
			OptionalRelation: subRel,
		},
	}
}

func relWithExpiration(resType, resID, relation, subType, subID, subRel string, expiration time.Time) *v1.Relationship {
	return &v1.Relationship{
		Resource: &v1.ObjectReference{
			ObjectType: resType,
			ObjectId:   resID,
		},
		Relation: relation,
		Subject: &v1.SubjectReference{
			Object: &v1.ObjectReference{
				ObjectType: subType,
				ObjectId:   subID,
			},
			OptionalRelation: subRel,
		},
		OptionalExpiresAt: timestamppb.New(expiration),
	}
}

func relWithCaveat(resType, resID, relation, subType, subID, subRel, caveatName string) *v1.Relationship {
	return &v1.Relationship{
		Resource: &v1.ObjectReference{
			ObjectType: resType,
			ObjectId:   resID,
		},
		Relation: relation,
		Subject: &v1.SubjectReference{
			Object: &v1.ObjectReference{
				ObjectType: subType,
				ObjectId:   subID,
			},
			OptionalRelation: subRel,
		},
		OptionalCaveat: &v1.ContextualizedCaveat{
			CaveatName: caveatName,
		},
	}
}

func mustRelWithCaveatAndContext(resType, resID, relation, subType, subID, subRel, caveatName string, context map[string]any) *v1.Relationship {
	sctx, err := structpb.NewStruct(context)
	if err != nil {
		panic(err)
	}

	return &v1.Relationship{
		Resource: &v1.ObjectReference{
			ObjectType: resType,
			ObjectId:   resID,
		},
		Relation: relation,
		Subject: &v1.SubjectReference{
			Object: &v1.ObjectReference{
				ObjectType: subType,
				ObjectId:   subID,
			},
			OptionalRelation: subRel,
		},
		OptionalCaveat: &v1.ContextualizedCaveat{
			CaveatName: caveatName,
			Context:    sctx,
		},
	}
}

func relationshipForBulkTesting(nsAndRel struct {
	namespace string
	relation  string
}, i int,
) *v1.Relationship {
	if nsAndRel.relation == "caveated_viewer" {
		return mustRelWithCaveatAndContext(
			nsAndRel.namespace,
			strconv.Itoa(i),
			nsAndRel.relation,
			tf.UserNS.Name,
			strconv.Itoa(i),
			"",
			"test",
			map[string]any{"secret": strconv.Itoa(i)},
		)
	}

	if nsAndRel.relation == "expiring_viewer" {
		return relWithExpiration(
			nsAndRel.namespace,
			strconv.Itoa(i),
			nsAndRel.relation,
			tf.UserNS.Name,
			strconv.Itoa(i),
			"",
			time.Now().Add(time.Hour),
		)
	}

	return rel(
		nsAndRel.namespace,
		strconv.Itoa(i),
		nsAndRel.relation,
		tf.UserNS.Name,
		strconv.Itoa(i),
		"",
	)
}

func TestInvalidWriteRelationship(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	testCases := []struct {
		name          string
		preconditions []*v1.RelationshipFilter
		relationships []*v1.Relationship
		expectedCode  codes.Code
		errorContains string
	}{
		{
			"empty relationship",
			nil,
			[]*v1.Relationship{{}},
			codes.InvalidArgument,
			"value is required",
		},
		{
			"empty precondition",
			[]*v1.RelationshipFilter{{}},
			nil,
			codes.InvalidArgument,
			"the relationship filter provided is not valid",
		},
		{
			"good precondition, invalid update",
			[]*v1.RelationshipFilter{precondFilter("document", "newdoc", "parent", "folder", "afolder", nil)},
			[]*v1.Relationship{rel("document", "🍣", "parent", "folder", "afolder", "")},
			codes.InvalidArgument,
			"validation error: updates[0].relationship.resource.object_id: does not match regex pattern",
		},
		{
			"invalid precondition, good write",
			[]*v1.RelationshipFilter{precondFilter("document", "🍣", "parent", "folder", "afolder", nil)},
			[]*v1.Relationship{rel("document", "newdoc", "parent", "folder", "afolder", "")},
			codes.InvalidArgument,
			"validation error: optional_preconditions[0].filter.optional_resource_id: does not match regex pattern",
		},
		{
			"write permission",
			nil,
			[]*v1.Relationship{rel("document", "newdoc", "view", "user", "tom", "")},
			codes.InvalidArgument,
			"cannot write a relationship to permission `view`",
		},
		{
			"write non-existing resource namespace",
			nil,
			[]*v1.Relationship{rel("notdocument", "newdoc", "parent", "folder", "afolder", "")},
			codes.FailedPrecondition,
			"`notdocument` not found",
		},
		{
			"write non-existing relation",
			nil,
			[]*v1.Relationship{rel("document", "newdoc", "notparent", "folder", "afolder", "")},
			codes.FailedPrecondition,
			"`notparent` not found",
		},
		{
			"write non-existing subject type",
			nil,
			[]*v1.Relationship{rel("document", "newdoc", "parent", "notfolder", "afolder", "")},
			codes.FailedPrecondition,
			"`notfolder` not found",
		},
		{
			"write non-existing subject relation",
			nil,
			[]*v1.Relationship{rel("document", "newdoc", "parent", "folder", "afolder", "none")},
			codes.FailedPrecondition,
			"`none` not found",
		},
		{
			"bad write wrong relation type",
			nil,
			[]*v1.Relationship{rel("document", "newdoc", "parent", "user", "someuser", "")},
			codes.InvalidArgument,
			"user",
		},
		{
			"bad write wildcard object",
			nil,
			[]*v1.Relationship{rel("document", "*", "parent", "user", "someuser", "")},
			codes.InvalidArgument,
			"alphanumeric",
		},
		{
			"disallowed wildcard subject",
			nil,
			[]*v1.Relationship{rel("document", "somedoc", "parent", "user", "*", "")},
			codes.InvalidArgument,
			"user:*",
		},
		{
			"duplicate relationship",
			nil,
			[]*v1.Relationship{
				rel("document", "somedoc", "parent", "user", "tom", ""),
				rel("document", "somedoc", "parent", "user", "tom", ""),
			},
			codes.InvalidArgument,
			"found more than one update",
		},
		{
			"disallowed caveat",
			nil,
			[]*v1.Relationship{relWithCaveat("document", "somedoc", "viewer", "user", "tom", "", "somecaveat")},
			codes.InvalidArgument,
			"user with somecaveat",
		},
		{
			"wildcard disallowed caveat",
			nil,
			[]*v1.Relationship{relWithCaveat("document", "somedoc", "viewer", "user", "*", "", "somecaveat")},
			codes.InvalidArgument,
			"user:* with somecaveat",
		},
		{
			"disallowed relation caveat",
			nil,
			[]*v1.Relationship{relWithCaveat("document", "somedoc", "viewer", "folder", "foo", "owner", "somecaveat")},
			codes.InvalidArgument,
			"folder#owner with somecaveat",
		},
		{
			"caveated and uncaveated versions of the same relationship",
			nil,
			[]*v1.Relationship{
				rel("document", "somedoc", "viewer", "user", "tom", ""),
				relWithCaveat("document", "somedoc", "viewer", "user", "tom", "", "somecaveat"),
			},
			codes.InvalidArgument,
			"found more than one update with relationship",
		},
	}

	for _, delta := range testTimedeltas {
		t.Run(fmt.Sprintf("fuzz%d", delta/time.Millisecond), func(t *testing.T) {
			for _, tc := range testCases {
				t.Run(tc.name, func(t *testing.T) {
					require := require.New(t)

					conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
						testserver.DefaultTestServerConfig,
						tf.StandardDatastoreWithData)
					client := v1.NewPermissionsServiceClient(conn)

					preconditions := make([]*v1.Precondition, 0, len(tc.preconditions))
					for _, filter := range tc.preconditions {
						preconditions = append(preconditions, &v1.Precondition{
							Operation: v1.Precondition_OPERATION_MUST_MATCH,
							Filter:    filter,
						})
					}

					mutations := make([]*v1.RelationshipUpdate, 0, len(tc.relationships))
					for _, rel := range tc.relationships {
						mutations = append(mutations, &v1.RelationshipUpdate{
							Operation:    v1.RelationshipUpdate_OPERATION_TOUCH,
							Relationship: rel,
						})
					}

					_, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
						Updates:               mutations,
						OptionalPreconditions: preconditions,
					})
					grpcutil.RequireStatus(t, tc.expectedCode, err)
					errStatus, ok := status.FromError(err)
					require.True(ok, "failed to find error in status")
					require.Contains(errStatus.Message(), tc.errorContains, "found unexpected error message: %s", errStatus.Message())
				})
			}
		})
	}
}

func TestDeleteRelationships(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	testCases := []struct {
		name          string
		req           *v1.DeleteRelationshipsRequest
		deleted       map[string]struct{}
		expectedCode  codes.Code
		errorContains string
	}{
		{
			name: "delete fully specified",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "auditor",
					},
				},
			},
			deleted: map[string]struct{}{
				"folder:auditors#viewer@user:auditor": {},
			},
		},
		{
			name: "delete by resource ID",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					OptionalResourceId: "auditors",
				},
			},
			deleted: map[string]struct{}{
				"folder:auditors#viewer@user:auditor": {},
			},
		},
		{
			name: "delete by resource ID prefix",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					OptionalResourceIdPrefix: "a",
				},
			},
			deleted: map[string]struct{}{
				"folder:auditors#viewer@user:auditor": {},
			},
		},
		{
			name: "delete by relation and resource ID prefix",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					OptionalResourceIdPrefix: "s",
					OptionalRelation:         "editor",
				},
			},
			deleted: map[string]struct{}{
				"document:specialplan#editor@user:multiroleguy": {},
			},
		},
		{
			name: "delete resource + relation + subject type",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "document",
					OptionalResourceId: "masterplan",
					OptionalRelation:   "parent",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType: "folder",
					},
				},
			},
			deleted: map[string]struct{}{
				"document:masterplan#parent@folder:strategy": {},
				"document:masterplan#parent@folder:plans":    {},
			},
		},
		{
			name: "delete resource + relation",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "document",
					OptionalResourceId: "specialplan",
					OptionalRelation:   "viewer_and_editor",
				},
			},
			deleted: map[string]struct{}{
				"document:specialplan#viewer_and_editor@user:multiroleguy":   {},
				"document:specialplan#viewer_and_editor@user:missingrolegal": {},
			},
		},
		{
			name: "delete resource",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "document",
					OptionalResourceId: "specialplan",
				},
			},
			deleted: map[string]struct{}{
				"document:specialplan#viewer_and_editor@user:multiroleguy":   {},
				"document:specialplan#editor@user:multiroleguy":              {},
				"document:specialplan#viewer_and_editor@user:missingrolegal": {},
			},
		},
		{
			name: "delete resource type",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType: "document",
				},
			},
			deleted: map[string]struct{}{
				"document:ownerplan#viewer@user:owner":                                                                              {},
				"document:companyplan#parent@folder:company":                                                                        {},
				"document:masterplan#parent@folder:strategy":                                                                        {},
				"document:masterplan#owner@user:product_manager":                                                                    {},
				"document:masterplan#viewer@user:eng_lead":                                                                          {},
				"document:masterplan#parent@folder:plans":                                                                           {},
				"document:healthplan#parent@folder:plans":                                                                           {},
				"document:specialplan#viewer_and_editor@user:multiroleguy":                                                          {},
				"document:specialplan#editor@user:multiroleguy":                                                                     {},
				"document:specialplan#viewer_and_editor@user:missingrolegal":                                                        {},
				"document:base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==#owner@user:base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==": {},
				"document:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryverylong#owner@user:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryverylong": {},
			},
		},
		{
			name: "delete relation",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "document",
					OptionalRelation: "parent",
				},
			},
			deleted: map[string]struct{}{
				"document:companyplan#parent@folder:company": {},
				"document:masterplan#parent@folder:strategy": {},
				"document:masterplan#parent@folder:plans":    {},
				"document:healthplan#parent@folder:plans":    {},
			},
		},
		{
			name: "delete relation + subject type",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "folder",
					OptionalRelation: "parent",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType: "folder",
					},
				},
			},
			deleted: map[string]struct{}{
				"folder:strategy#parent@folder:company": {},
			},
		},
		{
			name: "delete relation + subject type + subject",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "document",
					OptionalRelation: "parent",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "folder",
						OptionalSubjectId: "plans",
					},
				},
			},
			deleted: map[string]struct{}{
				"document:masterplan#parent@folder:plans": {},
				"document:healthplan#parent@folder:plans": {},
			},
		},
		{
			name: "delete relation + subject type + subject + relation",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "folder",
					OptionalRelation: "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "folder",
						OptionalSubjectId: "auditors",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "viewer",
						},
					},
				},
			},
			deleted: map[string]struct{}{
				"folder:company#viewer@folder:auditors#viewer": {},
			},
		},
		{
			name: "delete unknown relation",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "folder",
					OptionalRelation: "spotter",
				},
			},
			expectedCode:  codes.FailedPrecondition,
			errorContains: "relation/permission `spotter` not found under definition `folder`",
		},
		{
			name: "delete unknown subject type",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "folder",
					OptionalRelation: "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType: "patron",
					},
				},
			},
			expectedCode:  codes.FailedPrecondition,
			errorContains: "object definition `patron` not found",
		},
		{
			name: "delete unknown subject",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "folder",
					OptionalRelation: "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "folder",
						OptionalSubjectId: "nonexistent",
					},
				},
			},
			expectedCode: codes.OK,
		},
		{
			name: "delete unknown subject relation",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:     "folder",
					OptionalRelation: "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType: "folder",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "nonexistent",
						},
					},
				},
			},
			expectedCode:  codes.FailedPrecondition,
			errorContains: "relation/permission `nonexistent` not found under definition `folder`",
		},
		{
			name: "delete no resource type",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					OptionalResourceId: "someunknownid",
				},
			},
			expectedCode: codes.OK,
			deleted:      map[string]struct{}{},
		},
		{
			name: "delete unknown resource type",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType: "blah",
				},
			},
			expectedCode:  codes.FailedPrecondition,
			errorContains: "object definition `blah` not found",
		},
		{
			name: "preconditions met",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "auditor",
					},
				},
				OptionalPreconditions: []*v1.Precondition{{
					Operation: v1.Precondition_OPERATION_MUST_MATCH,
					Filter:    &v1.RelationshipFilter{ResourceType: "document"},
				}},
			},
			deleted: map[string]struct{}{
				"folder:auditors#viewer@user:auditor": {},
			},
		},
		{
			name: "preconditions not met",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "auditor",
					},
				},
				OptionalPreconditions: []*v1.Precondition{{
					Operation: v1.Precondition_OPERATION_MUST_MATCH,
					Filter: &v1.RelationshipFilter{
						ResourceType:       "folder",
						OptionalResourceId: "auditors",
						OptionalRelation:   "viewer",
						OptionalSubjectFilter: &v1.SubjectFilter{
							SubjectType:       "user",
							OptionalSubjectId: "jeshk",
						},
					},
				}},
			},
			expectedCode:  codes.FailedPrecondition,
			errorContains: "unable to satisfy write precondition",
		},
		{
			name: "invalid filter",
			req: &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					OptionalResourceId:       "auditors",
					OptionalResourceIdPrefix: "aud",
				},
			},
			expectedCode:  codes.InvalidArgument,
			errorContains: "resource_id and resource_id_prefix cannot be set at the same time",
		},
	}
	for _, delta := range testTimedeltas {
		for _, tc := range testCases {
			t.Run(fmt.Sprintf("fuzz%d/%s", delta/time.Millisecond, tc.name), func(t *testing.T) {
				require := require.New(t)
				conn, ds, revision := testserver.NewTestServerWithConfig(t, delta, memdb.DisableGC, true,
					testserver.DefaultTestServerConfig,
					tf.StandardDatastoreWithData)
				client := v1.NewPermissionsServiceClient(conn)
				resp, err := client.DeleteRelationships(t.Context(), tc.req)

				if tc.expectedCode != codes.OK {
					grpcutil.RequireStatus(t, tc.expectedCode, err)
					errStatus, ok := status.FromError(err)
					require.True(ok)
					require.Contains(errStatus.Message(), tc.errorContains)
					return
				}
				require.NoError(err)
				require.NotNil(resp.DeletedAt)

				decoded, err := zedtoken.DecodeRevision(resp.DeletedAt, ds)
				require.NoError(err)
				require.True(decoded.Revision.GreaterThan(revision))

				require.Equal(uint64(len(tc.deleted)), resp.RelationshipsDeletedCount)
				require.Equal(standardTuplesWithout(tc.deleted), readAll(require, client, resp.DeletedAt))
			})
		}
	}
}

func TestDeleteRelationshipsBeyondLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	_, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType: "document",
		},
		OptionalLimit:                 5,
		OptionalAllowPartialDeletions: false,
	})
	require.Error(err)
	require.Contains(err.Error(), "found more than 5 relationships to be deleted and partial deletion was not requested")
}

func TestDeleteRelationshipsBeyondAllowedLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	_, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType: "document",
		},
		OptionalLimit:                 1005,
		OptionalAllowPartialDeletions: false,
	})
	require.Error(err)
	require.Contains(err.Error(), "provided limit 1005 is greater than maximum allowed of 1000")
}

func TestReadRelationshipsBeyondAllowedLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	resp, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType: "document",
		},
		OptionalLimit: 1005,
	})
	require.NoError(err)

	_, err = resp.Recv()
	require.Error(err)
	require.Contains(err.Error(), "provided limit 1005 is greater than maximum allowed of 1000")
}

// queryCountingDatastore wraps a datastore, counting the number of calls made to
// QueryRelationships on its snapshot readers.
type queryCountingDatastore struct {
	datastore.Datastore
	queryCount *atomic.Uint64
}

func (q queryCountingDatastore) SnapshotReader(rev datastore.Revision) datastore.Reader {
	return queryCountingReader{q.Datastore.SnapshotReader(rev), q.queryCount}
}

type queryCountingReader struct {
	datastore.Reader
	queryCount *atomic.Uint64
}

func (q queryCountingReader) QueryRelationships(ctx context.Context, filter datastore.RelationshipsFilter, opts ...options.QueryOptionsOption) (datastore.RelationshipIterator, error) {
	q.queryCount.Add(1)
	return q.Reader.QueryRelationships(ctx, filter, opts...)
}

// TestReadRelationshipsWithLimitIssuesNoTrailingQuery ensures that a ReadRelationships call with a
// limit does not issue an additional datastore query once the limit has been reached. Because the
// page size is capped at the limit, the final page is always exactly full, so asking the paginated
// iterator for one more relationship would kick off a wholly unnecessary query, whose latency the
// caller pays for as a stream that hangs after the last relationship has already been delivered.
func TestReadRelationshipsWithLimitIssuesNoTrailingQuery(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})

	// The number of relationships requested must be less than the total number of relationships
	// matching the filter, so that a trailing page would in fact have results to return.
	limit := uint32(3)

	queryCount := &atomic.Uint64{}
	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		func(t testing.TB, ds datastore.Datastore) (datastore.Datastore, datastore.Revision) {
			ds, rev := tf.StandardDatastoreWithData(t, ds)
			return queryCountingDatastore{ds, queryCount}, rev
		})
	client := v1.NewPermissionsServiceClient(conn)

	resp, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType: tf.DocumentNS.Name,
		},
		OptionalLimit: limit,
	})
	require.NoError(t, err)

	var received int
	for {
		_, err := resp.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		received++
	}

	require.Equal(t, int(limit), received)
	require.Equal(t, 1, safecast.RequireConvert[int](t, queryCount.Load()),
		"expected a single datastore query for a limit that fits within a single page")
}

func TestDeleteRelationshipsBeyondLimitPartial(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	expected := map[string]struct{}{
		"document:ownerplan#viewer@user:owner":                                                                              {},
		"document:companyplan#parent@folder:company":                                                                        {},
		"document:masterplan#parent@folder:strategy":                                                                        {},
		"document:masterplan#owner@user:product_manager":                                                                    {},
		"document:masterplan#viewer@user:eng_lead":                                                                          {},
		"document:masterplan#parent@folder:plans":                                                                           {},
		"document:healthplan#parent@folder:plans":                                                                           {},
		"document:specialplan#viewer_and_editor@user:multiroleguy":                                                          {},
		"document:specialplan#editor@user:multiroleguy":                                                                     {},
		"document:specialplan#viewer_and_editor@user:missingrolegal":                                                        {},
		"document:base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==#owner@user:base64YWZzZGZh-ZHNmZHPwn5iK8J+YivC/fmIrwn5iK==": {},
		"document:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryverylong#owner@user:veryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryveryverylong": {},
	}

	for _, batchSize := range []int{5, 6, 7, 10} {
		require.Greater(t, len(expected), batchSize)

		t.Run(fmt.Sprintf("batchsize-%d", batchSize), func(t *testing.T) {
			require := require.New(t)

			conn, ds, revision := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
				testserver.DefaultTestServerConfig,
				tf.StandardDatastoreWithData)
			client := v1.NewPermissionsServiceClient(conn)

			iterations := 0
			uintBatchSize, err := safecast.Convert[uint32](batchSize)
			require.NoError(err)
			for i := range 10 {
				iterations++

				headRevResult, err := ds.HeadRevision(t.Context())
				require.NoError(err)

				beforeDelete := readOfType(require, "document", client, zedtoken.MustNewFromRevisionForTesting(headRevResult.Revision, datalayer.NoSchemaHashInLegacyZedToken))

				resp, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
					RelationshipFilter: &v1.RelationshipFilter{
						ResourceType: "document",
					},
					OptionalLimit:                 uintBatchSize,
					OptionalAllowPartialDeletions: true,
				})
				require.NoError(err)

				headRevResult2, err := ds.HeadRevision(t.Context())
				require.NoError(err)

				afterDelete := readOfType(require, "document", client, zedtoken.MustNewFromRevisionForTesting(headRevResult2.Revision, datalayer.NoSchemaHashInLegacyZedToken))
				require.LessOrEqual(len(beforeDelete)-len(afterDelete), batchSize)

				bs := safecast.RequireConvert[uint64](t, batchSize)
				require.LessOrEqual(resp.RelationshipsDeletedCount, bs)

				if i == 0 {
					require.Equal(v1.DeleteRelationshipsResponse_DELETION_PROGRESS_PARTIAL, resp.DeletionProgress)
				}

				if resp.DeletionProgress == v1.DeleteRelationshipsResponse_DELETION_PROGRESS_COMPLETE {
					require.NoError(err)
					require.NotNil(resp.DeletedAt)

					decoded, err := zedtoken.DecodeRevision(resp.DeletedAt, ds)
					require.NoError(err)
					require.True(decoded.Revision.GreaterThan(revision))
					require.Equal(standardTuplesWithout(expected), readAll(require, client, resp.DeletedAt))
					break
				}
			}

			require.LessOrEqual(iterations, (len(expected)/batchSize)+1)
		})
	}
}

// TestDeleteRelationshipsExactLimitIsComplete covers
// https://github.com/authzed/spicedb/issues/3585: when optional_limit exactly
// matches the number of relationships left to delete, the datastore reports
// LimitReached (it deleted exactly `limit` rows) even though nothing matching
// the filter remains. The response should say COMPLETE, not PARTIAL, and a
// subsequent cursored call should not be required.
func TestDeleteRelationshipsExactLimitIsComplete(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})

	for _, useCursor := range []bool{false, true} {
		name := "non-cursored"
		if useCursor {
			name = "cursored"
		}

		t.Run(name, func(t *testing.T) {
			require := require.New(t)

			conn, ds, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
				testserver.DefaultTestServerConfig,
				tf.StandardDatastoreWithData)
			client := v1.NewPermissionsServiceClient(conn)

			headRevResult, err := ds.HeadRevision(t.Context())
			require.NoError(err)

			existing := readOfType(require, "folder", client, zedtoken.MustNewFromRevisionForTesting(headRevResult.Revision, datalayer.NoSchemaHashInLegacyZedToken))
			limit, err := safecast.Convert[uint32](len(existing))
			require.NoError(err)
			require.Greater(limit, uint32(0))

			resp, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType: "folder",
				},
				OptionalLimit:                 limit,
				OptionalAllowPartialDeletions: useCursor,
			})
			require.NoError(err)

			require.Equal(v1.DeleteRelationshipsResponse_DELETION_PROGRESS_COMPLETE, resp.DeletionProgress)
			require.Equal(uint64(limit), resp.RelationshipsDeletedCount)
			require.Empty(resp.AfterResultCursor)

			remaining := readOfType(require, "folder", client, resp.DeletedAt)
			require.Empty(remaining)
		})
	}
}

func TestDeleteRelationshipsPreconditionsOverLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxPreconditionsCount: 1,
			MaxUpdatesPerWrite:    1,
		},
		tf.StandardDatastoreWithData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	_, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType:       "folder",
			OptionalResourceId: "auditors",
			OptionalRelation:   "viewer",
			OptionalSubjectFilter: &v1.SubjectFilter{
				SubjectType:       "user",
				OptionalSubjectId: "auditor",
			},
		},
		OptionalPreconditions: []*v1.Precondition{
			{
				Operation: v1.Precondition_OPERATION_MUST_MATCH,
				Filter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "jeshk",
					},
				},
			},
			{
				Operation: v1.Precondition_OPERATION_MUST_MATCH,
				Filter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "jeshk",
					},
				},
			},
		},
	})

	require.Error(err)
	require.Contains(err.Error(), "precondition count of 2 is greater than maximum allowed of 1")
}

func TestWriteRelationshipsWithMetadata(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, beforeWriteRev := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxPreconditionsCount: 10,
			MaxUpdatesPerWrite:    10,
		},
		tf.StandardDatastoreWithData,
	)

	client := v1.NewPermissionsServiceClient(conn)

	metadata, err := structpb.NewStruct(map[string]any{
		"foo": "123546",
	})
	require.NoError(err)

	_, err = client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		OptionalTransactionMetadata: metadata,
		Updates: []*v1.RelationshipUpdate{
			{
				Operation:    v1.RelationshipUpdate_OPERATION_TOUCH,
				Relationship: rel("document", "newdoc", "parent", "folder", "afolder", ""),
			},
		},
	})

	require.NoError(err)

	beforeWriteToken := zedtoken.MustNewFromRevisionForTesting(beforeWriteRev, datalayer.NoSchemaHashInLegacyZedToken)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	watchClient := v1.NewWatchServiceClient(conn)

	stream, err := watchClient.Watch(ctx, &v1.WatchRequest{OptionalStartCursor: beforeWriteToken})
	require.NoError(err)

	resp, err := stream.Recv()
	require.NoError(err)
	require.Equal(metadata, resp.OptionalTransactionMetadata)
}

func TestWriteRelationshipsMetadataOverLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxPreconditionsCount: 1,
			MaxUpdatesPerWrite:    1,
		},
		tf.StandardDatastoreWithData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	metadata, err := structpb.NewStruct(map[string]any{
		"foo": strings.Repeat("hithere", 65000),
	})
	require.NoError(err)

	_, err = client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		OptionalTransactionMetadata: metadata,
	})

	require.Error(err)
	require.Contains(err.Error(), "metadata size of 455010 is greater than maximum allowed of 65000")
}

func TestDeleteRelationshipsMetadataOverLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxPreconditionsCount: 1,
			MaxUpdatesPerWrite:    1,
		},
		tf.StandardDatastoreWithData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	metadata, err := structpb.NewStruct(map[string]any{
		"foo": strings.Repeat("hithere", 65000),
	})
	require.NoError(err)

	_, err = client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		OptionalTransactionMetadata: metadata,
		RelationshipFilter:          &v1.RelationshipFilter{},
	})

	require.Error(err)
	require.Contains(err.Error(), "metadata size of 455010 is greater than maximum allowed of 65000")
}

func TestWriteRelationshipsPreconditionsOverLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxPreconditionsCount: 1,
			MaxUpdatesPerWrite:    1,
		},
		tf.StandardDatastoreWithData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	_, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		OptionalPreconditions: []*v1.Precondition{
			{
				Operation: v1.Precondition_OPERATION_MUST_MATCH,
				Filter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "jeshk",
					},
				},
			},
			{
				Operation: v1.Precondition_OPERATION_MUST_MATCH,
				Filter: &v1.RelationshipFilter{
					ResourceType:       "folder",
					OptionalResourceId: "auditors",
					OptionalRelation:   "viewer",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "user",
						OptionalSubjectId: "jeshk",
					},
				},
			},
		},
	})

	require.Error(err)
	require.Contains(err.Error(), "precondition count of 2 is greater than maximum allowed of 1")
}

func TestWriteRelationshipsUpdatesOverLimit(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxPreconditionsCount: 1,
			MaxUpdatesPerWrite:    1,
		},
		tf.StandardDatastoreWithData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	_, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{
			{
				Operation:    v1.RelationshipUpdate_OPERATION_TOUCH,
				Relationship: rel("document", "newdoc", "parent", "folder", "afolder", ""),
			},
			{
				Operation:    v1.RelationshipUpdate_OPERATION_TOUCH,
				Relationship: rel("document", "newdoc", "parent", "folder", "afolder", ""),
			},
		},
	})

	require.Error(err)
	require.Contains(err.Error(), "too many updates (2) for WriteRelationships call (maximum: 1); consider using ImportBulkRelationships API instead")
}

func TestWriteRelationshipsCaveatExceedsMaxSize(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)
	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		testTimedeltas[0],
		memdb.DisableGC,
		true,
		testserver.ServerConfig{
			MaxRelationshipContextSize: 1,
		},
		tf.StandardDatastoreWithCaveatedData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	rel := relWithCaveat("document", "newdoc", "parent", "folder", "afolder", "", "test")
	strct, err := structpb.NewStruct(map[string]any{"key": "value"})
	require.NoError(err)
	rel.OptionalCaveat.Context = strct

	_, err = client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{
			{
				Operation:    v1.RelationshipUpdate_OPERATION_TOUCH,
				Relationship: rel,
			},
		},
	})

	require.Error(err)
	grpcutil.RequireStatus(t, codes.InvalidArgument, err)
	require.ErrorContains(err, "exceeded maximum allowed caveat size of 1")
}

func TestReadRelationshipsWithTimeout(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(
		t,
		0,
		memdb.DisableGC,
		false,
		testserver.ServerConfig{
			MaxUpdatesPerWrite:    1000,
			MaxPreconditionsCount: 1000,
			StreamingAPITimeout:   1,
		},
		tf.StandardDatastoreWithData,
	)
	client := v1.NewPermissionsServiceClient(conn)

	// Write additional test data.
	counter := 0
	for range 10 {
		updates := make([]*v1.RelationshipUpdate, 0, 100)
		for range 1000 {
			counter++
			updates = append(updates, &v1.RelationshipUpdate{
				Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
				Relationship: tuple.ToV1Relationship(tuple.MustParse(fmt.Sprintf("document:doc%d#viewer@user:someguy", counter))),
			})
		}

		_, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
			Updates: updates,
		})
		require.NoError(err)
	}

	retryCount := 5
	for range retryCount {
		// Perform a read and ensures it times out.
		stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
			Consistency: &v1.Consistency{
				Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true},
			},
			RelationshipFilter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
		})
		require.NoError(err)

		// Ensure the recv fails with a context cancelation.
		_, err = stream.Recv()
		if err == nil {
			continue
		}

		require.ErrorContains(err, "operation took longer than allowed 1ns to complete")
		grpcutil.RequireStatus(t, codes.DeadlineExceeded, err)
	}
}

func TestReadRelationshipsInvalidCursor(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, revision := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
		Consistency: &v1.Consistency{
			Requirement: &v1.Consistency_AtLeastAsFresh{
				AtLeastAsFresh: zedtoken.MustNewFromRevisionForTesting(revision, datalayer.NoSchemaHashInLegacyZedToken),
			},
		},
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType:       "folder",
			OptionalResourceId: "auditors",
			OptionalRelation:   "viewer",
			OptionalSubjectFilter: &v1.SubjectFilter{
				SubjectType:       "user",
				OptionalSubjectId: "jeshk",
			},
		},
		OptionalLimit:  42,
		OptionalCursor: &v1.Cursor{Token: "someinvalidtoken"},
	})
	require.NoError(err)

	_, err = stream.Recv()
	require.Error(err)
	require.ErrorContains(err, "error decoding cursor")
	grpcutil.RequireStatus(t, codes.InvalidArgument, err)
}

func readOfType(require *require.Assertions, resourceType string, client v1.PermissionsServiceClient, token *v1.ZedToken) map[string]struct{} {
	got := make(map[string]struct{})
	stream, err := client.ReadRelationships(context.Background(), &v1.ReadRelationshipsRequest{
		Consistency: &v1.Consistency{
			Requirement: &v1.Consistency_AtExactSnapshot{
				AtExactSnapshot: token,
			},
		},
		RelationshipFilter: &v1.RelationshipFilter{
			ResourceType: resourceType,
		},
	})
	require.NoError(err)

	for {
		rel, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(err)

		got[tuple.MustV1RelString(rel.Relationship)] = struct{}{}
	}
	return got
}

func readAll(require *require.Assertions, client v1.PermissionsServiceClient, token *v1.ZedToken) map[string]struct{} {
	got := make(map[string]struct{})
	namespaces := []string{"document", "folder"}
	for _, n := range namespaces {
		found := readOfType(require, n, client, token)
		maps.Copy(got, found)
	}
	return got
}

func standardTuplesWithout(without map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(tf.StandardRelationships)-len(without))
	for _, t := range tf.StandardRelationships {
		t = tuple.MustString(tuple.MustParse(t))
		if _, ok := without[t]; ok {
			continue
		}
		out[t] = struct{}{}
	}
	return out
}

func TestReadRelationshipsWithTraitsAndFilters(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	// Test cases covering various combinations of expiration, caveats, and filters
	testCases := []struct {
		name                  string
		schema                string
		setupRelationships    []string
		filter                *v1.RelationshipFilter
		expectedRelationships []string
		expectedCode          codes.Code
	}{
		{
			name: "relations with expiration - resource type filter",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with expiration
					relation editor: user
				}
				definition other {
					relation viewer: user
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]`,
				`document:doc2#viewer@user:bob[expiration:3000-01-02T00:00:00Z]`,
				"document:doc1#editor@user:alice",
				"other:otherdoc#viewer@user:alice",
				"other:otherdoc2#viewer@user:bob",
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]",
				"document:doc2#viewer@user:bob[expiration:3000-01-02T00:00:00Z]",
				"document:doc1#editor@user:alice",
			},
			expectedCode: codes.OK,
		},
		{
			name: "relations with expiration - specific relation filter",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with expiration
					relation editor: user
				}

				definition other {
				   relation viewer: user
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]`,
				"document:doc1#editor@user:alice",
				"other:otherdoc#viewer@user:alice",
				"other:otherdoc2#viewer@user:bob",
			},
			filter: &v1.RelationshipFilter{
				ResourceType:     "document",
				OptionalRelation: "viewer",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "relations without expiration - resource type filter",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
				}
			`,
			setupRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc2#viewer@user:bob",
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc2#viewer@user:bob",
			},
			expectedCode: codes.OK,
		},
		{
			name: "relations with caveats - resource type filter",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with test_caveat
				}
				caveat test_caveat(something int) {
					something > 0
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice[test_caveat:{"something":41}]`,
				`document:doc2#viewer@user:bob[test_caveat:{"something":42}]`,
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice[test_caveat:{\"something\":41}]",
				"document:doc2#viewer@user:bob[test_caveat:{\"something\":42}]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "relations without caveats - resource type filter",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
				}
			`,
			setupRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc2#viewer@user:bob",
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc2#viewer@user:bob",
			},
			expectedCode: codes.OK,
		},
		{
			name: "mixed traits - both expiration and caveats",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with test_caveat and expiration
				}
				caveat test_caveat(something int) {
					something > 0
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice[test_caveat:{"something":41}][expiration:3000-01-01T00:00:00Z]`,
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice[test_caveat:{\"something\":41}][expiration:3000-01-01T00:00:00Z]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "subject filter with traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with expiration
				}

				definition other {
				   relation viewer: user
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]`,
				`document:doc2#viewer@user:bob[expiration:3000-01-02T00:00:00Z]`,
				"other:otherdoc#viewer@user:alice",
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType:       "user",
					OptionalSubjectId: "alice",
				},
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "subject filter without resource type, with traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with expiration
				}

				definition other {
				   relation viewer: user
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]`,
				`document:doc2#viewer@user:bob[expiration:3000-01-02T00:00:00Z]`,
				"other:otherdoc#viewer@user:alice",
			},
			filter: &v1.RelationshipFilter{
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType:       "user",
					OptionalSubjectId: "alice",
				},
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice[expiration:3000-01-01T00:00:00Z]",
				"other:otherdoc#viewer@user:alice",
			},
			expectedCode: codes.OK,
		},
		{
			name: "resource id prefix filter with traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with test_caveat
				}
				definition other {
					relation viewer: user
				}
				caveat test_caveat(something int) {
					something > 0
				}
			`,
			setupRelationships: []string{
				`document:test_doc1#viewer@user:alice[test_caveat:{"something":41}]`,
				`document:other_doc#viewer@user:bob[test_caveat:{"something":42}]`,
				"other:otherdoc#viewer@user:alice",
			},
			filter: &v1.RelationshipFilter{
				ResourceType:             "document",
				OptionalResourceIdPrefix: "test_",
			},
			expectedRelationships: []string{
				"document:test_doc1#viewer@user:alice[test_caveat:{\"something\":41}]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "only resource id prefix filter with traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user with test_caveat
				}
				definition other {
					relation viewer: user
				}
				caveat test_caveat(something int) {
					something > 0
				}
			`,
			setupRelationships: []string{
				`document:test_doc1#viewer@user:alice[test_caveat:{"something":41}]`,
				`document:other_doc#viewer@user:bob[test_caveat:{"something":42}]`,
				"other:otherdoc#viewer@user:alice",
			},
			filter: &v1.RelationshipFilter{
				OptionalResourceIdPrefix: "test_",
			},
			expectedRelationships: []string{
				"document:test_doc1#viewer@user:alice[test_caveat:{\"something\":41}]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "multiple relations with different traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
					relation editor: user with test_caveat
					relation owner: user with expiration
					relation admin: user with test_caveat and expiration
				}
				caveat test_caveat(something int) {
					something > 0
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice`,
				`document:doc1#editor@user:alice[test_caveat:{"something":41}]`,
				`document:doc1#owner@user:alice[expiration:3000-01-01T00:00:00Z]`,
				`document:doc1#admin@user:alice[test_caveat:{"something":42}][expiration:3000-01-01T00:00:00Z]`,
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType:       "user",
					OptionalSubjectId: "alice",
				},
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc1#editor@user:alice[test_caveat:{\"something\":41}]",
				"document:doc1#owner@user:alice[expiration:3000-01-01T00:00:00Z]",
				"document:doc1#admin@user:alice[test_caveat:{\"something\":42}][expiration:3000-01-01T00:00:00Z]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "invalid resource type",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
				}
			`,
			setupRelationships: []string{},
			filter: &v1.RelationshipFilter{
				ResourceType: "nonexistent",
			},
			expectedRelationships: nil,
			expectedCode:          codes.FailedPrecondition,
		},
		{
			name: "invalid relation name",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
				}

				definition group {
					relation nonexistent: user
				}
			`,
			setupRelationships: []string{},
			filter: &v1.RelationshipFilter{
				ResourceType:     "document",
				OptionalRelation: "nonexistent",
			},
			expectedRelationships: nil,
			expectedCode:          codes.FailedPrecondition,
		},
		{
			name: "invalid relation name for this type",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
				}

				definition group {
					relation nonexistent: user
				}

				definition other_type {
					relation exists_on_other_type: user
				}
			`,
			setupRelationships: []string{},
			filter: &v1.RelationshipFilter{
				ResourceType:     "document",
				OptionalRelation: "exists_on_other_type",
			},
			expectedRelationships: nil,
			expectedCode:          codes.FailedPrecondition,
		},
		{
			name: "resource type filter with some relations having traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
					relation editor: user with test_caveat
					relation owner: user with expiration
				}
				caveat test_caveat(something int) {
					something > 0
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice`,
				`document:doc1#editor@user:bob[test_caveat:{"something":41}]`,
				`document:doc1#owner@user:charlie[expiration:3000-01-01T00:00:00Z]`,
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc1#editor@user:bob[test_caveat:{\"something\":41}]",
				"document:doc1#owner@user:charlie[expiration:3000-01-01T00:00:00Z]",
			},
			expectedCode: codes.OK,
		},
		{
			name: "resource type filter with no relations having traits",
			schema: `use expiration

				definition user {}
				definition document {
					relation viewer: user
					relation editor: user
					relation owner: user
				}
			`,
			setupRelationships: []string{
				`document:doc1#viewer@user:alice`,
				`document:doc1#editor@user:bob`,
				`document:doc1#owner@user:charlie`,
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
			},
			expectedRelationships: []string{
				"document:doc1#viewer@user:alice",
				"document:doc1#editor@user:bob",
				"document:doc1#owner@user:charlie",
			},
			expectedCode: codes.OK,
		},
		{
			// A subject whose relation is a permission is a legal and valid relationship, so a
			// subject filter referencing that permission must be accepted and must return the
			// matching relationships, not be rejected as "filtering on a permission".
			name: "subject filter relation is a permission",
			schema: `definition user {}

				definition group {
					relation direct_member: user
					relation intern: user
					permission intern_member = direct_member & intern
				}

				definition document {
					relation viewer: user | group#intern_member
					permission view = viewer
				}
			`,
			setupRelationships: []string{
				"document:firstdoc#viewer@user:tom",
				"document:firstdoc#viewer@group:engineering#intern_member",
			},
			filter: &v1.RelationshipFilter{
				ResourceType: "document",
				OptionalSubjectFilter: &v1.SubjectFilter{
					SubjectType: "group",
					OptionalRelation: &v1.SubjectFilter_RelationFilter{
						Relation: "intern_member", // a permission on `group`
					},
				},
			},
			expectedRelationships: []string{
				"document:firstdoc#viewer@group:engineering#intern_member",
			},
			expectedCode: codes.OK,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require := require.New(t)

			// Create test server with custom schema and data

			conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
				testserver.DefaultTestServerConfig,
				tf.EmptyDatastore)
			client := v1.NewPermissionsServiceClient(conn)

			// Write the schema
			schemaClient := v1.NewSchemaServiceClient(conn)
			_, err := schemaClient.WriteSchema(t.Context(), &v1.WriteSchemaRequest{
				Schema: tc.schema,
			})
			require.NoError(err)

			// Write the test relationships if any
			if len(tc.setupRelationships) > 0 {
				updates := make([]*v1.RelationshipUpdate, 0, len(tc.setupRelationships))
				for _, relStr := range tc.setupRelationships {
					rel := tuple.MustParse(relStr)
					updates = append(updates, &v1.RelationshipUpdate{
						Operation:    v1.RelationshipUpdate_OPERATION_CREATE,
						Relationship: tuple.ToV1Relationship(rel),
					})
				}
				_, err = client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
					Updates: updates,
				})
				require.NoError(err)
			}

			// Execute ReadRelationships request
			stream, err := client.ReadRelationships(t.Context(), &v1.ReadRelationshipsRequest{
				RelationshipFilter: tc.filter,
			})
			require.NoError(err)

			// Collect all returned relationships to verify filter works
			var actualRelationships []string
			for {
				rel, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					break
				}

				if tc.expectedCode != codes.OK {
					// Expect an error
					require.Error(err)

					status, ok := status.FromError(err)
					require.True(ok, "Expected gRPC status error")
					require.Equal(tc.expectedCode, status.Code())
					return
				}

				require.NoError(err)

				relString := tuple.MustV1RelString(rel.Relationship)
				actualRelationships = append(actualRelationships, relString)
			}

			// Validate expected relationships
			if tc.expectedRelationships == nil {
				require.Empty(actualRelationships)
			} else {
				require.ElementsMatch(tc.expectedRelationships, actualRelationships)
			}
		})
	}
}

// TestDeleteRelationshipsRejectsForeignReadCursor verifies that a cursor minted
// by ReadRelationships cannot be replayed against DeleteRelationships: the
// per-API cursor hash namespaces them apart, so decode fails.
func TestDeleteRelationshipsRejectsForeignReadCursor(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	readCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err := client.ReadRelationships(readCtx, &v1.ReadRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{ResourceType: "document"},
		OptionalLimit:      1,
	})
	require.NoError(err)

	first, err := stream.Recv()
	require.NoError(err)
	require.NotNil(first.AfterResultCursor)
	cancel()

	_, err = client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter:            &v1.RelationshipFilter{ResourceType: "document"},
		OptionalLimit:                 100,
		OptionalAllowPartialDeletions: true,
		OptionalCursor:                first.AfterResultCursor,
	})
	require.Error(err)
	require.Equal(codes.InvalidArgument, status.Code(err), "a read cursor must be rejected by delete: %v", err)
}

// TestDeleteRelationshipsCursorRequiresLimitAndPartial verifies that an
// optional_cursor is only accepted together with a limit and partial deletions.
func TestDeleteRelationshipsCursorRequiresLimitAndPartial(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})
	require := require.New(t)

	conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true,
		testserver.DefaultTestServerConfig,
		tf.StandardDatastoreWithData)
	client := v1.NewPermissionsServiceClient(conn)

	// Any non-nil cursor; the limit/partial validation runs before it is decoded.
	readCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err := client.ReadRelationships(readCtx, &v1.ReadRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{ResourceType: "document"},
		OptionalLimit:      1,
	})
	require.NoError(err)
	first, err := stream.Recv()
	require.NoError(err)
	someCursor := first.AfterResultCursor
	require.NotNil(someCursor)
	cancel()

	// Cursor without a limit is rejected.
	_, err = client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter:            &v1.RelationshipFilter{ResourceType: "document"},
		OptionalAllowPartialDeletions: true,
		OptionalCursor:                someCursor,
	})
	require.Equal(codes.InvalidArgument, status.Code(err), "cursor without limit must be rejected: %v", err)

	// Cursor without partial deletions is rejected.
	_, err = client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
		RelationshipFilter: &v1.RelationshipFilter{ResourceType: "document"},
		OptionalLimit:      100,
		OptionalCursor:     someCursor,
	})
	require.Equal(codes.InvalidArgument, status.Code(err), "cursor without partial deletions must be rejected: %v", err)
}

func TestWriteAndDeleteRelationshipsZedTokensCarrySchemaHash(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, testutil.GoLeakIgnores()...)
	})

	for _, tc := range []struct {
		name       string
		mode       datalayer.SchemaMode
		expectHash bool
	}{
		{"read-new-write-both", datalayer.SchemaModeReadNewWriteBoth, true},
		{"read-new-write-new", datalayer.SchemaModeReadNewWriteNew, true},
		{"read-legacy-write-both", datalayer.SchemaModeReadLegacyWriteBoth, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := testserver.DefaultTestServerConfig
			config.DataLayerOpts = []datalayer.DataLayerOption{datalayer.WithSchemaMode(tc.mode)}
			conn, _, _ := testserver.NewTestServerWithConfig(t, 0, memdb.DisableGC, true, config, tf.EmptyDatastore)
			schemaClient := v1.NewSchemaServiceClient(conn)
			client := v1.NewPermissionsServiceClient(conn)

			_, err := schemaClient.WriteSchema(t.Context(), &v1.WriteSchemaRequest{
				Schema: `definition user {}

definition document {
	relation viewer: user
	permission view = viewer
}`,
			})
			require.NoError(t, err)

			readResp, err := schemaClient.ReadSchema(t.Context(), &v1.ReadSchemaRequest{})
			require.NoError(t, err)
			readDecoded, err := zedtoken.Decode(readResp.ReadAt)
			require.NoError(t, err)
			schemaHash := readDecoded.GetV1().GetSchemaHash()

			writeResp, err := client.WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
				Updates: []*v1.RelationshipUpdate{tuple.MustUpdateToV1RelationshipUpdate(tuple.Create(
					tuple.MustParse("document:doc1#viewer@user:tom"),
				))},
			})
			require.NoError(t, err)
			writeDecoded, err := zedtoken.Decode(writeResp.WrittenAt)
			require.NoError(t, err)

			deleteResp, err := client.DeleteRelationships(t.Context(), &v1.DeleteRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{ResourceType: "document", OptionalResourceId: "doc1"},
			})
			require.NoError(t, err)
			deleteDecoded, err := zedtoken.Decode(deleteResp.DeletedAt)
			require.NoError(t, err)

			if !tc.expectHash {
				require.Empty(t, writeDecoded.GetV1().GetSchemaHash())
				require.Empty(t, deleteDecoded.GetV1().GetSchemaHash())
				return
			}
			require.Len(t, schemaHash, 64)
			require.Equal(t, schemaHash, writeDecoded.GetV1().GetSchemaHash())
			require.Equal(t, schemaHash, deleteDecoded.GetV1().GetSchemaHash())

			// The delete token works as at_least_as_fresh.
			_, err = client.CheckPermission(t.Context(), &v1.CheckPermissionRequest{
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_AtLeastAsFresh{AtLeastAsFresh: deleteResp.DeletedAt},
				},
				Resource:   &v1.ObjectReference{ObjectType: "document", ObjectId: "doc1"},
				Permission: "view",
				Subject:    &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: "tom"}},
			})
			require.NoError(t, err)
		})
	}
}
