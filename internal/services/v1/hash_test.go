package v1

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/datastore/revisions"
	"github.com/authzed/spicedb/pkg/cursor"
	"github.com/authzed/spicedb/pkg/datalayer"
	dispatchv1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
)

func TestReadRelationshipsHashStability(t *testing.T) {
	tcs := []struct {
		name         string
		request      *v1.ReadRelationshipsRequest
		expectedHash string
	}{
		{
			"basic read",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType: "someresourcetype",
				},
			},
			"0a0e721527f9e3b2",
		},
		{
			"full read",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"0375e86e0c72f281",
		},
		{
			"different resource type",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype2",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"a7d3548f8303f0ba",
		},
		{
			"different resource id",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo2",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"77c9a81be9232973",
		},
		{
			"different resource relation",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation2",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"765b640f81f98ff5",
		},
		{
			"no subject filter",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
				},
				OptionalLimit: 1000,
			},
			"42abbaaaf9d6cb12",
		},
		{
			"different subject type",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype2",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"55b37fccd04ae2df",
		},
		{
			"different subject id",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject2",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"0ba2e49c26fb8ae1",
		},
		{
			"different subject relation",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation2",
						},
					},
				},
				OptionalLimit: 1000,
			},
			"73e715ccd9ea2225",
		},
		{
			"different limit",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "someresourcetype",
					OptionalResourceId: "foo",
					OptionalRelation:   "somerelation",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "somesubjectype",
						OptionalSubjectId: "somesubject",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "subrelation",
						},
					},
				},
				OptionalLimit: 999,
			},
			"7e7fdc450bf08327",
		},
		{
			"resource id and subject relation without resource relation",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "org",
					OptionalResourceId: "acme",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType: "role",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "member",
						},
					},
				},
			},
			"1b0455728cd81b91",
		},
		{
			"resource id and ellipsis subject relation without resource relation",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "org",
					OptionalResourceId: "acme",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:      "role",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{},
					},
				},
			},
			"98dfdb637fb29aad",
		},
		{
			"resource id and subject type without resource relation",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "org",
					OptionalResourceId: "acme",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType: "role",
					},
				},
			},
			"6c0048e73c254e0a",
		},
		{
			"resource id and subject id with subject relation without resource relation",
			&v1.ReadRelationshipsRequest{
				RelationshipFilter: &v1.RelationshipFilter{
					ResourceType:       "org",
					OptionalResourceId: "acme",
					OptionalSubjectFilter: &v1.SubjectFilter{
						SubjectType:       "role",
						OptionalSubjectId: "admin",
						OptionalRelation: &v1.SubjectFilter_RelationFilter{
							Relation: "member",
						},
					},
				},
			},
			"d5c22be8218c9ca2",
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			verr := tc.request.Validate()
			require.NoError(t, verr)

			hash, err := computeReadRelationshipsRequestHash(tc.request)
			require.NoError(t, err)
			require.Equal(t, tc.expectedHash, hash)
		})
	}
}

// TestReadRelationshipsHashIncludesResourceIDPrefix verifies that a
// ReadRelationships cursor hash covers optional_resource_id_prefix, so reusing a
// cursor after the prefix changes is rejected rather than silently skipping the
// rows that sort before the old cursor position. Requests without a prefix must
// keep hashing exactly as they did before the prefix was hashed, so cursors
// already handed out for them stay valid.
func TestReadRelationshipsHashIncludesResourceIDPrefix(t *testing.T) {
	require := require.New(t)

	hashForPrefix := func(prefix string) string {
		hash, err := computeReadRelationshipsRequestHash(&v1.ReadRelationshipsRequest{
			RelationshipFilter: &v1.RelationshipFilter{
				ResourceType:             "org",
				OptionalResourceIdPrefix: prefix,
			},
			OptionalLimit: 5,
		})
		require.NoError(err)
		return hash
	}

	noPrefixHash := hashForPrefix("")
	require.Equal("ba54dbaa96caee24", noPrefixHash, "a prefix-free request must hash as it did before the prefix was hashed")

	org1Hash := hashForPrefix("org1")
	org2Hash := hashForPrefix("org2")

	require.NotEqual(noPrefixHash, org1Hash, "adding a prefix must change the hash")
	require.NotEqual(noPrefixHash, org2Hash, "adding a prefix must change the hash")
	require.NotEqual(org1Hash, org2Hash, "changing the prefix must change the hash")
}

// TestReadRelationshipsCursorRejectsChangedResourceIDPrefix verifies that a cursor
// minted for one optional_resource_id_prefix does not decode once that prefix is
// changed, added or removed.
func TestReadRelationshipsCursorRejectsChangedResourceIDPrefix(t *testing.T) {
	require := require.New(t)

	hashForPrefix := func(prefix string) string {
		hash, err := computeReadRelationshipsRequestHash(&v1.ReadRelationshipsRequest{
			RelationshipFilter: &v1.RelationshipFilter{
				ResourceType:             "org",
				OptionalResourceIdPrefix: prefix,
			},
			OptionalLimit: 5,
		})
		require.NoError(err)
		return hash
	}

	org2Hash := hashForPrefix("org2")
	org1Hash := hashForPrefix("org1")
	noPrefixHash := hashForPrefix("")

	dispatchCursor := &dispatchv1.Cursor{DispatchVersion: 1, Sections: []string{"org:org2#member@user:alice"}}
	rev := revisions.NewForTransactionID(1)

	org2Cursor, err := cursor.EncodeFromDispatchCursor(dispatchCursor, org2Hash, rev, datalayer.NoSchemaHashInTransaction, nil)
	require.NoError(err)

	_, _, err = cursor.DecodeToDispatchCursor(org2Cursor, org2Hash)
	require.NoError(err, "a cursor must decode under the prefix it was minted for")

	_, _, err = cursor.DecodeToDispatchCursor(org2Cursor, org1Hash)
	require.Error(err, "a cursor must be rejected when the prefix changes")

	_, _, err = cursor.DecodeToDispatchCursor(org2Cursor, noPrefixHash)
	require.Error(err, "a cursor must be rejected when the prefix is removed")

	noPrefixCursor, err := cursor.EncodeFromDispatchCursor(dispatchCursor, noPrefixHash, rev, datalayer.NoSchemaHashInTransaction, nil)
	require.NoError(err)

	_, _, err = cursor.DecodeToDispatchCursor(noPrefixCursor, org2Hash)
	require.Error(err, "a cursor must be rejected when a prefix is added")
}

func TestLRHashStability(t *testing.T) {
	tcs := []struct {
		name         string
		request      *v1.LookupResourcesRequest
		expectedHash string
	}{
		{
			"basic LR",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 1000,
			},
			"cf1d767007d04edc",
		},
		{
			"different LR subject",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "sarah",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 1000,
			},
			"3aecab574a273b45",
		},
		{
			"different LR resource",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource2",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 1000,
			},
			"67a8f4c53250f14a",
		},
		{
			"different LR resource permission",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "viewer",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 1000,
			},
			"63d0ca03f244fc44",
		},
		{
			"different limit LR",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "sarah",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 999,
			},
			"b26e38746b7dd856",
		},
		{
			"LR with different consistency",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_FullyConsistent{
						FullyConsistent: true,
					},
				},
				OptionalLimit: 1000,
			},
			"77f27e2d566ebfbe",
		},
		{
			"basic LR with caveat context",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 1000,
				Context: func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{
						"somecondition":    42,
						"anothercondition": "hello world",
					})
					return s
				}(),
			},
			"cbaa1004df7bd467",
		},
		{
			"basic LR with different caveat context",
			&v1.LookupResourcesRequest{
				ResourceObjectType: "resource",
				Permission:         "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
				Consistency: &v1.Consistency{
					Requirement: &v1.Consistency_MinimizeLatency{
						MinimizeLatency: true,
					},
				},
				OptionalLimit: 1000,
				Context: func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{
						"somecondition":    43,
						"anothercondition": "hello world",
					})
					return s
				}(),
			},
			"1afac87f34a901c4",
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			verr := tc.request.Validate()
			require.NoError(t, verr)

			hash, err := computeLRRequestHash(tc.request)
			require.NoError(t, err)
			require.Equal(t, tc.expectedHash, hash)
		})
	}
}

func TestCheckBulkPermissionsItemWithoutResourceIDHashStability(t *testing.T) {
	tcs := []struct {
		name         string
		request      *v1.CheckBulkPermissionsRequestItem
		expectedHash string
	}{
		{
			"basic bulk check item",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"1bb4418571995a32",
		},
		{
			"different resource ID, should still be the same hash",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid2",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"1bb4418571995a32",
		},
		{
			"basic bulk check item - transcribed letter",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resourc",
					ObjectId:   "esomeid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"aa035599b6525b1d",
		},
		{
			"different resource type",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource2",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"3cedf7fb7805705d",
		},
		{
			"different permission",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view2",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"4497a1419274b340",
		},
		{
			"different subject type",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user2",
						ObjectId:   "tom",
					},
				},
			},
			"89c6106d825c579a",
		},
		{
			"different subject id",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom2",
					},
				},
			},
			"af0b171b98c325aa",
		},
		{
			"different subject relation",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
					OptionalRelation: "foo",
				},
			},
			"624b6989fcd41287",
		},
		{
			"with context",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
					OptionalRelation: "foo",
				},
				Context: func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{
						"somecondition":    42,
						"anothercondition": "hello world",
					})
					return s
				}(),
			},
			"b52787f4dcfda909",
		},
		{
			"with different context",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
					OptionalRelation: "foo",
				},
				Context: func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{
						"somecondition":    42,
						"anothercondition": "hi there",
					})
					return s
				}(),
			},
			"01890cb311887418",
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			verr := tc.request.Validate()
			require.NoError(t, verr)

			hash, err := computeCheckBulkPermissionsItemHashWithoutResourceID(tc.request)
			require.NoError(t, err)
			require.Equal(t, tc.expectedHash, hash)
		})
	}
}

func TestCheckBulkPermissionsItemWIDHashStability(t *testing.T) {
	tcs := []struct {
		name         string
		request      *v1.CheckBulkPermissionsRequestItem
		expectedHash string
	}{
		{
			"basic bulk check item",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"afdf81991b9fea82",
		},
		{
			"different resource ID, should be a different hash",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid2",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"aef33bb5fef05e09",
		},
		{
			"basic bulk check item - transcribed letter",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resourc",
					ObjectId:   "esomeid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"b46fcb0d87f7878a",
		},
		{
			"different resource type",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource2",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"eeec3e95226dc10b",
		},
		{
			"different permission",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view2",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
				},
			},
			"4470347cbcd50f28",
		},
		{
			"different subject type",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user2",
						ObjectId:   "tom",
					},
				},
			},
			"4c8a61948de1f861",
		},
		{
			"different subject id",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom2",
					},
				},
			},
			"15390b3ad12e998a",
		},
		{
			"different subject relation",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
					OptionalRelation: "foo",
				},
			},
			"beeba065b897035f",
		},
		{
			"with context",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
					OptionalRelation: "foo",
				},
				Context: func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{
						"somecondition":    42,
						"anothercondition": "hello world",
					})
					return s
				}(),
			},
			"a2379564a6a20756",
		},
		{
			"with different context",
			&v1.CheckBulkPermissionsRequestItem{
				Resource: &v1.ObjectReference{
					ObjectType: "resource",
					ObjectId:   "someid",
				},
				Permission: "view",
				Subject: &v1.SubjectReference{
					Object: &v1.ObjectReference{
						ObjectType: "user",
						ObjectId:   "tom",
					},
					OptionalRelation: "foo",
				},
				Context: func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{
						"somecondition":    42,
						"anothercondition": "hi there",
					})
					return s
				}(),
			},
			"779beae0e00a7427",
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			verr := tc.request.Validate()
			require.NoError(t, verr)

			hash, err := computeCheckBulkPermissionsItemHash(tc.request)
			require.NoError(t, err)
			require.Equal(t, tc.expectedHash, hash)
		})
	}
}

// TestDeleteRelationshipsCursorHashNamespacing verifies that a DeleteRelationships
// cursor is namespaced away from ReadRelationships/LookupResources cursors: the
// request hashes differ even for equivalent filters, and a cursor minted for one
// API is rejected on decode by another. This prevents a delete cursor from being
// replayed against a read (or LR), and vice versa.
func TestDeleteRelationshipsCursorHashNamespacing(t *testing.T) {
	require := require.New(t)

	filter := &v1.RelationshipFilter{
		ResourceType:       "document",
		OptionalResourceId: "doc1",
		OptionalRelation:   "viewer",
	}

	delHash, err := computeDeleteRelationshipsRequestHash(&v1.DeleteRelationshipsRequest{
		RelationshipFilter: filter,
		OptionalLimit:      100,
	})
	require.NoError(err)

	readHash, err := computeReadRelationshipsRequestHash(&v1.ReadRelationshipsRequest{
		RelationshipFilter: filter,
		OptionalLimit:      100,
	})
	require.NoError(err)

	require.NotEqual(delHash, readHash, "delete and read cursor hashes must differ for equivalent filters")

	// A cursor minted with the delete hash must not decode under the read hash.
	dispatchCursor := &dispatchv1.Cursor{DispatchVersion: 1, Sections: []string{"document:doc1#viewer@user:alice"}}
	rev := revisions.NewForTransactionID(1)

	deleteCursor, err := cursor.EncodeFromDispatchCursor(dispatchCursor, delHash, rev, datalayer.NoSchemaHashInTransaction, nil)
	require.NoError(err)

	_, _, err = cursor.DecodeToDispatchCursor(deleteCursor, delHash)
	require.NoError(err, "delete cursor must decode under its own hash")

	_, _, err = cursor.DecodeToDispatchCursor(deleteCursor, readHash)
	require.Error(err, "delete cursor must be rejected under the read hash")

	// And a read cursor must not decode under the delete hash.
	readCursor, err := cursor.EncodeFromDispatchCursor(dispatchCursor, readHash, rev, datalayer.NoSchemaHashInTransaction, nil)
	require.NoError(err)

	_, _, err = cursor.DecodeToDispatchCursor(readCursor, delHash)
	require.Error(err, "read cursor must be rejected under the delete hash")
}
