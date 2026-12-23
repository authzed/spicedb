package graph

import (
	"fmt"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/caveats"
	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/dispatch"
	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/internal/testfixtures"
	itestutil "github.com/authzed/spicedb/internal/testutil"
	"github.com/authzed/spicedb/pkg/datalayer"
	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/tuple"
)

var (
	caveatexpr   = caveats.CaveatExprForTesting
	caveatAndCtx = caveats.MustCaveatExprForTestingWithContext
	caveatAnd    = caveats.And
	caveatInvert = caveats.Invert
	caveatOr     = caveats.Or
)

func TestSimpleLookupSubjects(t *testing.T) {
	testCases := []struct {
		resourceType     string
		resourceID       string
		permission       string
		subjectType      string
		subjectRelation  string
		expectedSubjects []string
	}{
		{
			"document",
			"masterplan",
			"view",
			"user",
			"...",
			[]string{"auditor", "chief_financial_officer", "eng_lead", "legal", "owner", "product_manager", "vp_product"},
		},
		{
			"document",
			"masterplan",
			"edit",
			"user",
			"...",
			[]string{"product_manager"},
		},
		{
			"document",
			"masterplan",
			"view_and_edit",
			"user",
			"...",
			[]string{},
		},
		{
			"document",
			"specialplan",
			"view",
			"user",
			"...",
			[]string{"multiroleguy"},
		},
		{
			"document",
			"specialplan",
			"edit",
			"user",
			"...",
			[]string{"multiroleguy"},
		},
		{
			"document",
			"specialplan",
			"viewer_and_editor",
			"user",
			"...",
			[]string{"multiroleguy", "missingrolegal"},
		},
		{
			"document",
			"specialplan",
			"view_and_edit",
			"user",
			"...",
			[]string{"multiroleguy"},
		},
		{
			"folder",
			"company",
			"view",
			"user",
			"...",
			[]string{"auditor", "legal", "owner"},
		},
		{
			"folder",
			"strategy",
			"view",
			"user",
			"...",
			[]string{"auditor", "legal", "owner", "vp_product"},
		},
		{
			"document",
			"masterplan",
			"parent",
			"folder",
			"...",
			[]string{"plans", "strategy"},
		},
		{
			"document",
			"masterplan",
			"view",
			"folder",
			"...",
			[]string{},
		},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("simple-lookup-subjects:%s:%s:%s:%s:%s", tc.resourceType, tc.resourceID, tc.permission, tc.subjectType, tc.subjectRelation), func(t *testing.T) {
			require := require.New(t)

			ctx, dis, revision := newLocalDispatcher(t)
			defer dis.Close()

			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](ctx)

			err := dis.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: RR(tc.resourceType, tc.permission).ToCoreRR(),
				ResourceIds:      []string{tc.resourceID},
				SubjectRelation:  RR(tc.subjectType, tc.subjectRelation).ToCoreRR(),
				Metadata: &v1.ResolverMeta{
					AtRevision:     revision.String(),
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			}, stream)

			require.NoError(err)

			foundSubjectIds := []string{}
			for _, result := range stream.Results() {
				results, ok := result.FoundSubjectsByResourceId[tc.resourceID]
				if ok {
					for _, found := range results.FoundSubjects {
						if len(found.ExcludedSubjects) > 0 {
							continue
						}

						foundSubjectIds = append(foundSubjectIds, found.SubjectId)
					}
				}
			}

			sort.Strings(foundSubjectIds)
			sort.Strings(tc.expectedSubjects)
			require.Equal(tc.expectedSubjects, foundSubjectIds)

			// Ensure every subject found has access.
			for _, subjectID := range foundSubjectIds {
				checkResult, err := dis.DispatchCheck(ctx, &v1.DispatchCheckRequest{
					ResourceRelation: RR(tc.resourceType, tc.permission).ToCoreRR(),
					ResourceIds:      []string{tc.resourceID},
					ResultsSetting:   v1.DispatchCheckRequest_ALLOW_SINGLE_RESULT,
					Subject:          ONR(tc.subjectType, subjectID, tc.subjectRelation).ToCoreONR(),
					Metadata: &v1.ResolverMeta{
						AtRevision:     revision.String(),
						DepthRemaining: 50,
						SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
					},
				})

				require.NoError(err)
				require.Equal(v1.ResourceCheckResult_MEMBER, checkResult.ResultsByResourceId[tc.resourceID].Membership)
			}
			dis.Close()
		})
	}
}

func TestLookupSubjectsMaxDepth(t *testing.T) {
	require := require.New(t)

	rawDS, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
	require.NoError(err)

	ds, _ := testfixtures.StandardDatastoreWithSchema(t, rawDS)

	ctx := log.Logger.WithContext(datalayer.ContextWithHandle(t.Context()))
	require.NoError(datalayer.SetInContext(ctx, datalayer.NewDataLayer(ds)))

	tpl := tuple.MustParse("folder:oops#owner@folder:oops#owner")
	revision, err := common.WriteRelationships(ctx, ds, tuple.UpdateOperationCreate, tpl)
	require.NoError(err)

	dis, err := NewLocalOnlyDispatcher(MustNewDefaultDispatcherParametersForTesting())
	require.NoError(err)
	t.Cleanup(func() {
		dis.Close()
	})
	stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](ctx)

	err = dis.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
		ResourceRelation: RR("folder", "owner").ToCoreRR(),
		ResourceIds:      []string{"oops"},
		SubjectRelation:  RR("user", "...").ToCoreRR(),
		Metadata: &v1.ResolverMeta{
			AtRevision:     revision.String(),
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	}, stream)
	require.Error(err)
}

func TestLookupSubjectsDispatchCount(t *testing.T) {
	testCases := []struct {
		resourceType          string
		resourceID            string
		permission            string
		subjectType           string
		subjectRelation       string
		expectedDispatchCount int
	}{
		{
			"document",
			"masterplan",
			"view",
			"user",
			"...",
			13,
		},
		{
			"document",
			"masterplan",
			"view_and_edit",
			"user",
			"...",
			5,
		},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("dispatch-count-lookup-subjects:%s:%s:%s:%s:%s", tc.resourceType, tc.resourceID, tc.permission, tc.subjectType, tc.subjectRelation), func(t *testing.T) {
			require := require.New(t)

			ctx, dis, revision := newLocalDispatcher(t)
			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](ctx)

			err := dis.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: RR(tc.resourceType, tc.permission).ToCoreRR(),
				ResourceIds:      []string{tc.resourceID},
				SubjectRelation:  RR(tc.subjectType, tc.subjectRelation).ToCoreRR(),
				Metadata: &v1.ResolverMeta{
					AtRevision:     revision.String(),
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			}, stream)

			require.NoError(err)
			for _, result := range stream.Results() {
				require.LessOrEqual(int(result.Metadata.DispatchCount), tc.expectedDispatchCount, "Found dispatch count greater than expected")
			}
		})
	}
}

// sharedNestedGroupRelationships builds a graph where document:doc#viewer@group:top#member
// fans out to `instances` shared groups, each reached via `parents` parent groups.
// Each parent also has its own nested group at the same depth, so the shared group's
// FoundSubjects are combined with each parent's own subjects during dispatch.
// It returns the relationships and the expected FoundSubjects for document:doc#view.
//
//	document:doc#viewer
//	  └── group:top
//	        ├── group:shared{i}-parent{p}  (for each i in instances, p in parents)
//	        │     ├── group:shared{i}      (shared across all parents of instance i)
//	        │     │     ├── group:shared{i}-left   ──▶ 3 users
//	        │     │     └── group:shared{i}-right  ──▶ 2 users
//	        │     └── group:shared{i}-parent{p}-own
//	        │           └── group:shared{i}-parent{p}-own-inner ──▶ 1 user
func sharedNestedGroupRelationships(instances, parents int) ([]tuple.Relationship, []*v1.FoundSubject) {
	rels := []tuple.Relationship{tuple.MustParse("document:doc#viewer@group:top#member")}
	var expected []*v1.FoundSubject
	addMember := func(group, member string) {
		rels = append(rels, tuple.MustParse("group:"+group+"#member@"+member))
	}
	addUser := func(group, user string) {
		addMember(group, "user:"+user)
		expected = append(expected, &v1.FoundSubject{SubjectId: user})
	}

	for i := range instances {
		shared := fmt.Sprintf("shared%d", i)
		addMember(shared, "group:"+shared+"-left#member")
		addMember(shared, "group:"+shared+"-right#member")
		for u := range 3 {
			addUser(shared+"-left", fmt.Sprintf("%s-left-user%d", shared, u))
		}
		for u := range 2 {
			addUser(shared+"-right", fmt.Sprintf("%s-right-user%d", shared, u))
		}

		for p := range parents {
			parent := fmt.Sprintf("%s-parent%d", shared, p)
			own := parent + "-own"
			addMember("top", "group:"+parent+"#member")
			addMember(parent, "group:"+shared+"#member")
			addMember(parent, "group:"+own+"#member")
			addMember(own, "group:"+own+"-inner#member")
			addUser(own+"-inner", own+"-user")
		}
	}
	return rels, expected
}

func TestLookupSubjectsOverSchema(t *testing.T) {
	sharedGroupRels, sharedGroupExpected := sharedNestedGroupRelationships(6, 8)

	testCases := []struct {
		name          string
		schema        string
		relationships []tuple.Relationship
		start         tuple.ObjectAndRelation
		target        tuple.RelationReference
		expected      []*v1.FoundSubject
	}{
		{
			"self does not match another subject type",
			`use self
			definition user {}
			definition group {
				permission identity = self
			}`,
			nil,
			ONR("group", "eng", "identity"),
			RR("user", tuple.Ellipsis),
			nil,
		},
		{
			"self does not match a subject set",
			`use self
			definition user {}
			definition group {
				relation member: user
				permission identity = self
			}`,
			nil,
			ONR("group", "eng", "identity"),
			RR("group", "member"),
			nil,
		},
		{
			"basic caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user | user with somecaveat
				permission view = viewer
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:tom"), "somecaveat"),
				tuple.MustParse("document:first#viewer@user:sarah"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "sarah",
				},
				{
					SubjectId:        "tom",
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
		{
			"union caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user | user with somecaveat
				relation editor: user | user with somecaveat
				permission view = viewer + editor
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:tom"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#editor@user:tom"), "somecaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId:        "tom",
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
		{
			"union short-circuited caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user | user with somecaveat
				relation editor: user | user with somecaveat
				permission view = viewer + editor
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("document:first#viewer@user:tom"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#editor@user:tom"), "somecaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
			},
		},
		{
			"intersection caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat anothercaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user | user with somecaveat
				relation editor: user | user with anothercaveat
				permission view = viewer & editor
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:tom"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#editor@user:tom"), "anothercaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:sarah"), "somecaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
					CaveatExpression: caveatAnd(
						caveatexpr("somecaveat"),
						caveatexpr("anothercaveat"),
					),
				},
			},
		},
		{
			"exclusion caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat anothercaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user | user with somecaveat
				relation banned: user | user with anothercaveat
				permission view = viewer - banned
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:tom"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#banned@user:tom"), "anothercaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:sarah"), "somecaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId:        "sarah",
					CaveatExpression: caveatexpr("somecaveat"),
				},
				{
					SubjectId: "tom",
					CaveatExpression: caveatAnd(
						caveatexpr("somecaveat"),
						caveatInvert(caveatexpr("anothercaveat")),
					),
				},
			},
		},
		{
			"arrow caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 definition org {
				relation viewer: user								
			 }

		 	 definition document {
				relation org: org with somecaveat
				permission view = org->viewer
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#org@org:someorg"), "somecaveat"),
				tuple.MustParse("org:someorg#viewer@user:tom"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId:        "tom",
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
		{
			"arrow and relation caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat anothercaveat(somecondition int) {
				somecondition == 42
			 }

			 definition org {
				relation viewer: user with anothercaveat					
			 }

		 	 definition document {
				relation org: org with somecaveat
				permission view = org->viewer
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#org@org:someorg"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("org:someorg#viewer@user:tom"), "anothercaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
					CaveatExpression: caveatAnd(
						caveatexpr("somecaveat"),
						caveatexpr("anothercaveat"),
					),
				},
			},
		},
		{
			"caveated wildcard with exclusions caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat anothercaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user:* with somecaveat
				relation banned: user with anothercaveat
				permission view = viewer - banned
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:*"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#banned@user:tom"), "anothercaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "*",
					ExcludedSubjects: []*v1.FoundSubject{
						{
							SubjectId:        "tom",
							CaveatExpression: caveatexpr("anothercaveat"),
						},
					},
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
		{
			"caveated wildcard with exclusions caveated",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat anothercaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat thirdcaveat(somecondition int) {
				somecondition == 42
			 }

		 	 definition document {
				relation viewer: user:* with somecaveat
				relation banned: user with anothercaveat
				relation explicitly_allowed: user with thirdcaveat
				permission view = (viewer - banned) + explicitly_allowed
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#viewer@user:*"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#banned@user:tom"), "anothercaveat"),
				tuple.MustWithCaveat(tuple.MustParse("document:first#explicitly_allowed@user:tom"), "thirdcaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId:        "tom",
					CaveatExpression: caveatexpr("thirdcaveat"),
				},
				{
					SubjectId: "*",
					ExcludedSubjects: []*v1.FoundSubject{
						{
							SubjectId: "tom",
							CaveatExpression: caveatAnd(
								caveatexpr("anothercaveat"),
								caveatInvert(caveatexpr("thirdcaveat")),
							),
						},
					},
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
		{
			"multiple via arrows",
			`definition user {}
		
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat anothercaveat(somecondition int) {
				somecondition == 42
			 }

			 caveat thirdcaveat(somecondition int) {
				somecondition == 42
			 }

			 definition org {
				relation viewer: user | user with anothercaveat				
			 }

		 	 definition document {
				relation org: org with somecaveat | org with thirdcaveat
				permission view = org->viewer
  		 }`,
			[]tuple.Relationship{
				tuple.MustWithCaveat(tuple.MustParse("document:first#org@org:someorg"), "somecaveat"),
				tuple.MustWithCaveat(tuple.MustParse("org:someorg#viewer@user:tom"), "anothercaveat"),
				tuple.MustParse("org:someorg#viewer@user:sarah"),

				tuple.MustWithCaveat(tuple.MustParse("document:first#org@org:anotherorg"), "thirdcaveat"),
				tuple.MustWithCaveat(tuple.MustParse("org:anotherorg#viewer@user:amy"), "anothercaveat"),
			},
			ONR("document", "first", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
					CaveatExpression: caveatAnd(
						caveatexpr("somecaveat"),
						caveatexpr("anothercaveat"),
					),
				},
				{
					SubjectId:        "sarah",
					CaveatExpression: caveatexpr("somecaveat"),
				},
				{
					SubjectId: "amy",
					CaveatExpression: caveatAnd(
						caveatexpr("thirdcaveat"),
						caveatexpr("anothercaveat"),
					),
				},
			},
		},
		{
			"arrow over different relations of the same subject",
			`definition user {}
	
			 definition folder {
				relation parent: folder
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
				relation folder: folder | folder#parent
				permission view = folder->view
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder2#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
				tuple.MustParse("document:somedoc#folder@folder:folder2#parent"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
				{
					SubjectId: "fred",
				},
			},
		},
		{
			"caveated arrow over different relations of the same subject",
			`definition user {}
	
			 caveat somecaveat(somecondition int) {
				somecondition == 42
			 }

			 definition folder {
				relation parent: folder
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
				relation folder: folder | folder#parent with somecaveat
				permission view = folder->view
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder2#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
				tuple.MustWithCaveat(tuple.MustParse("document:somedoc#folder@folder:folder2#parent"), "somecaveat"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
				{
					SubjectId:        "fred",
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
		{
			"simple arrow",
			`definition user {}
	
			 definition folder {
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
				relation folder: folder
				permission view = folder->view
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder1#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
				{
					SubjectId: "fred",
				},
			},
		},
		{
			"simple any arrow",
			`definition user {}
	
			 definition folder {
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
				relation folder: folder
				permission view = folder.any(view)
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder1#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
				{
					SubjectId: "fred",
				},
			},
		},
		{
			"simple all arrow",
			`definition user {}
	
			 definition folder {
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
				relation folder: folder
				permission view = folder.all(view)
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder1#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
				{
					SubjectId: "fred",
				},
			},
		},
		{
			"all arrow multiple",
			`definition user {}
	
			 definition folder {
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
				relation folder: folder
				permission view = folder.all(view)
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder1#viewer@user:fred"),
				tuple.MustParse("folder:folder2#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
				tuple.MustParse("document:somedoc#folder@folder:folder2"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "fred",
				},
			},
		},
		{
			"all arrow over multiple resource IDs",
			`definition user {}
	
			 definition organization {
			 	relation member: user
			 }

			 definition folder {
   			    relation parent: organization
				permission view = parent.all(member)
			 }

		 	 definition document {
				relation folder: folder
				permission view = folder->view
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
				tuple.MustParse("document:somedoc#folder@folder:folder2"),
				tuple.MustParse("folder:folder1#parent@organization:org1"),
				tuple.MustParse("folder:folder2#parent@organization:org2"),
				tuple.MustParse("folder:folder2#parent@organization:org3"),
				tuple.MustParse("organization:org1#member@user:fred"),
				tuple.MustParse("organization:org2#member@user:tom"),
				tuple.MustParse("organization:org3#member@user:tom"),
				tuple.MustParse("organization:org2#member@user:sarah"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
				{
					SubjectId: "fred",
				},
			},
		},
		{
			"intersection arrow over caveated teams",
			`definition user {}
	
			 definition team {
			 	relation member: user | user with anothercaveat
			 }

			 caveat caveat1(someparam1 int) {
				someparam1 == 42
			 }

 			 caveat caveat2(someparam2 int) {
				someparam2 == 42
			 }

			 caveat anothercaveat(anotherparam int) {
			 	anotherparam == 43
			 }

		 	 definition document {
				relation team: team with caveat1 | team with caveat2
				permission view = team.all(member)
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse(`document:somedoc#team@team:team1[caveat1:{":someparam1":42}]`),
				tuple.MustParse(`document:somedoc#team@team:team2[caveat2:{":someparam2":43}]`),
				tuple.MustParse(`team:team1#member@user:tom`),
				tuple.MustParse(`team:team2#member@user:tom`),
				tuple.MustParse(`team:team1#member@user:fred`),
				tuple.MustParse(`team:team2#member@user:fred[anothercaveat:{":anotherparam":43}]`),
				tuple.MustParse(`team:team1#member@user:sarah`),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
					CaveatExpression: caveatAnd(
						caveatAndCtx("caveat1", map[string]any{"someparam1": 42}),
						caveatAndCtx("caveat2", map[string]any{"someparam2": 43}),
					),
				},
				{
					SubjectId: "fred",
					CaveatExpression: caveatAnd(
						caveatAnd(
							caveatAndCtx("caveat1", map[string]any{"someparam1": 42}),
							caveatAndCtx("caveat2", map[string]any{"someparam2": 43}),
						),
						caveatAndCtx("anothercaveat", map[string]any{"anotherparam": 43}),
					),
				},
			},
		},
		{
			"all arrow minus banned",
			`definition user {}
	
			 definition folder {
				relation viewer: user
				permission view = viewer
			 }

		 	 definition document {
			 	relation banned: user
				relation folder: folder
				permission view = folder.all(view) - banned
  		 }`,
			[]tuple.Relationship{
				tuple.MustParse("folder:folder1#viewer@user:tom"),
				tuple.MustParse("folder:folder1#viewer@user:fred"),
				tuple.MustParse("document:somedoc#folder@folder:folder1"),
				tuple.MustParse("document:somedoc#banned@user:fred"),
				tuple.MustParse("document:somedoc#banned@user:sarah"),
			},
			ONR("document", "somedoc", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "tom",
				},
			},
		},
		{
			"recursive all arrow ",
			`definition user {}

			definition folder {
				relation parent: folder
				relation owner: user

				permission view = parent.all(owner)
			}

			definition document {
				relation folder: folder
				permission view = folder.all(view)
			}`,
			[]tuple.Relationship{
				tuple.MustParse("folder:root1#owner@user:tom"),
				tuple.MustParse("folder:root1#owner@user:fred"),
				tuple.MustParse("folder:root1#owner@user:sarah"),
				tuple.MustParse("folder:root2#owner@user:fred"),
				tuple.MustParse("folder:root2#owner@user:sarah"),

				tuple.MustParse("folder:child1#parent@folder:root1"),
				tuple.MustParse("folder:child1#parent@folder:root2"),

				tuple.MustParse("folder:child2#parent@folder:root1"),
				tuple.MustParse("folder:child2#parent@folder:root2"),

				tuple.MustParse("document:doc1#folder@folder:child1"),
				tuple.MustParse("document:doc1#folder@folder:child2"),
			},
			ONR("document", "doc1", "view"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "fred",
				},
				{
					SubjectId: "sarah",
				},
			},
		},
		{
			"nested group shared by several parents",
			`definition user {}

			definition group {
				relation member: user | group#member
			}

			definition document {
				relation viewer: group#member
				permission view = viewer
			}`,
			sharedGroupRels,
			ONR("document", "doc", "view"),
			RR("user", "..."),
			sharedGroupExpected,
		},
		{
			// Regression (wrong authorization decision): a `permission = rel.all(x)` arrow is
			// dispatched with 2+ resource IDs (the normal nested-dispatch case, here reached through
			// `collection.viewall = docs->view`). Each resource's subjects MUST be gated by ONLY that
			// resource's own arrow-edge caveat. doc1's parent edge is caveated; doc2's is NOT, so
			// bob (a viewer only via doc2->f2) is UNCONDITIONAL. Before the fix a single request-scoped
			// caveat accumulated doc1's `somecaveat` and stamped it onto bob too, so a client evaluating
			// the condition false would silently drop bob — a real viewer wrongly denied.
			"intersection arrow caveat is per-resource across nested dispatch",
			`definition user {}

			caveat somecaveat(somecondition int) {
				somecondition == 42
			}

			definition folder {
				relation viewer: user
				permission view = viewer
			}

			definition document {
				relation parent: folder with somecaveat
				permission view = parent.all(view)
			}

			definition collection {
				relation docs: document
				permission viewall = docs->view
			}`,
			[]tuple.Relationship{
				tuple.MustParse("folder:f1#viewer@user:alice"),
				tuple.MustParse("folder:f2#viewer@user:bob"),
				tuple.MustWithCaveat(tuple.MustParse("document:doc1#parent@folder:f1"), "somecaveat"),
				tuple.MustParse("document:doc2#parent@folder:f2"),
				tuple.MustParse("collection:c1#docs@document:doc1"),
				tuple.MustParse("collection:c1#docs@document:doc2"),
			},
			ONR("collection", "c1", "viewall"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId:        "alice",
					CaveatExpression: caveatexpr("somecaveat"),
				},
				{
					SubjectId: "bob",
				},
			},
		},
		{
			// Mirror of the case above: the caveat is on the OTHER resource's edge (doc2, not
			// doc1). The per-resource fix is symmetric — resource order and which edge is caveated
			// must not matter. Here alice (viewer only via doc1's UNcaveated edge) is unconditional
			// and bob (via doc2's caveated edge) is conditional.
			"intersection arrow caveat is per-resource (mirror: caveat on the other edge)",
			`definition user {}

			caveat somecaveat(somecondition int) {
				somecondition == 42
			}

			definition folder {
				relation viewer: user
				permission view = viewer
			}

			definition document {
				relation parent: folder with somecaveat
				permission view = parent.all(view)
			}

			definition collection {
				relation docs: document
				permission viewall = docs->view
			}`,
			[]tuple.Relationship{
				tuple.MustParse("folder:f1#viewer@user:alice"),
				tuple.MustParse("folder:f2#viewer@user:bob"),
				tuple.MustParse("document:doc1#parent@folder:f1"),
				tuple.MustWithCaveat(tuple.MustParse("document:doc2#parent@folder:f2"), "somecaveat"),
				tuple.MustParse("collection:c1#docs@document:doc1"),
				tuple.MustParse("collection:c1#docs@document:doc2"),
			},
			ONR("collection", "c1", "viewall"),
			RR("user", "..."),
			[]*v1.FoundSubject{
				{
					SubjectId: "alice",
				},
				{
					SubjectId:        "bob",
					CaveatExpression: caveatexpr("somecaveat"),
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require := require.New(t)

			dispatcher, err := NewLocalOnlyDispatcher(MustNewDefaultDispatcherParametersForTesting())
			require.NoError(err)
			t.Cleanup(func() {
				dispatcher.Close()
			})

			ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
			require.NoError(err)

			ds, revision := testfixtures.DatastoreFromSchemaAndTestRelationships(t, ds, tc.schema, tc.relationships)

			ctx := datalayer.ContextWithHandle(t.Context())
			require.NoError(datalayer.SetInContext(ctx, datalayer.NewDataLayer(ds)))

			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](ctx)
			err = dispatcher.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: tc.start.RelationReference().ToCoreRR(),
				ResourceIds:      []string{tc.start.ObjectID},
				SubjectRelation:  tc.target.ToCoreRR(),
				Metadata: &v1.ResolverMeta{
					AtRevision:     revision.String(),
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			}, stream)
			require.NoError(err)

			results := []*v1.FoundSubject{} //nolint: prealloc  // we can't easily know the correct size
			for _, streamResult := range stream.Results() {
				for _, foundSubjects := range streamResult.FoundSubjectsByResourceId {
					results = append(results, foundSubjects.FoundSubjects...)
				}
			}

			itestutil.RequireEquivalentSets(t, tc.expected, results)
		})
	}
}

// TestLookupSubjectsIntersectionArrowCaveatIsPerResource drives the REAL dispatcher straight at the
// intersection-arrow path (lookupViaIntersectionTupleToUserset) with a single DispatchLookupSubjects
// carrying 2 resource IDs — the exact shape a nested dispatch produces. doc1's `parent` edge is
// caveated; doc2's is NOT. The caveat gates doc1's arrow edge ONLY, so bob (a viewer solely through
// doc2) MUST come back UNCONDITIONAL. Asserting per resource ID (not the flattened union) proves the
// fix at the function boundary: before it, the shared request-scoped caveat leaked `somecaveat` onto
// doc2's subject and bob was wrongly marked conditional.
func TestLookupSubjectsIntersectionArrowCaveatIsPerResource(t *testing.T) {
	require := require.New(t)

	dispatcher, err := NewLocalOnlyDispatcher(MustNewDefaultDispatcherParametersForTesting())
	require.NoError(err)
	t.Cleanup(func() {
		dispatcher.Close()
	})

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
	require.NoError(err)

	schema := `definition user {}

	caveat somecaveat(somecondition int) {
		somecondition == 42
	}

	definition folder {
		relation viewer: user
		permission view = viewer
	}

	definition document {
		relation parent: folder with somecaveat
		permission view = parent.all(view)
	}`

	rels := []tuple.Relationship{
		tuple.MustParse("folder:f1#viewer@user:alice"),
		tuple.MustParse("folder:f2#viewer@user:bob"),
		tuple.MustWithCaveat(tuple.MustParse("document:doc1#parent@folder:f1"), "somecaveat"),
		tuple.MustParse("document:doc2#parent@folder:f2"),
	}

	ds, revision := testfixtures.DatastoreFromSchemaAndTestRelationships(t, ds, schema, rels)

	ctx := datalayer.ContextWithHandle(t.Context())
	require.NoError(datalayer.SetInContext(ctx, datalayer.NewDataLayer(ds)))

	stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](ctx)
	err = dispatcher.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
		ResourceRelation: RR("document", "view").ToCoreRR(),
		ResourceIds:      []string{"doc1", "doc2"},
		SubjectRelation:  RR("user", "...").ToCoreRR(),
		Metadata: &v1.ResolverMeta{
			AtRevision:     revision.String(),
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	}, stream)
	require.NoError(err)

	byResource := map[string][]*v1.FoundSubject{}
	for _, streamResult := range stream.Results() {
		for resourceID, foundSubjects := range streamResult.FoundSubjectsByResourceId {
			byResource[resourceID] = append(byResource[resourceID], foundSubjects.FoundSubjects...)
		}
	}

	// doc1: alice, gated by somecaveat — the edge that actually carries the caveat.
	itestutil.RequireEquivalentSets(t, []*v1.FoundSubject{
		{SubjectId: "alice", CaveatExpression: caveatexpr("somecaveat")},
	}, byResource["doc1"])

	// doc2: bob, UNCONDITIONAL. This is the assertion that fails on the unfixed code, where the
	// shared caveat wrongly stamped somecaveat onto bob.
	require.Len(byResource["doc2"], 1, "expected exactly one subject for doc2, got %v", byResource["doc2"])
	require.Equal("bob", byResource["doc2"][0].SubjectId)
	require.Nil(byResource["doc2"][0].CaveatExpression,
		"bob is an unconditional viewer via doc2's uncaveated parent edge; got leaked caveat %v",
		byResource["doc2"][0].CaveatExpression)
}
