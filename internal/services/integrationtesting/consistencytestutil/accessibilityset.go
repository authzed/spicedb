package consistencytestutil

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/developmentmembership"
	"github.com/authzed/spicedb/internal/dispatch"
	"github.com/authzed/spicedb/internal/dispatch/graph"
	"github.com/authzed/spicedb/internal/graph/computed"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/genutil/mapz"
	graphutil "github.com/authzed/spicedb/pkg/graph"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
	dispatchv1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/validationfile"
)

// ObjectAndPermission contains an object ID and whether it is a caveated result.
type ObjectAndPermission struct {
	ObjectID   string
	IsCaveated bool
}

type Accessibility int

const (
	// NotAccessible indicates that the subject is not accessible for the resource+permission.
	NotAccessible Accessibility = 0

	// NotAccessibleDueToPrespecifiedCaveat indicates that the subject is not accessible for the
	// resource+permission due to a caveat whose context is fully prespecified on the relationship.
	NotAccessibleDueToPrespecifiedCaveat Accessibility = 1

	// AccessibleDirectly indicates that the subject is directly accessible for the resource+permission,
	// rather than via a wildcard.
	AccessibleDirectly Accessibility = 2

	// AccessibleViaWildcardOnly indicates that the subject is only granted permission by virtue
	// of a wildcard being present, i.e. the subject is not directly found for a relation used by
	// the permission.
	AccessibleViaWildcardOnly Accessibility = 3

	// AccessibleBecauseTheSame indicates that the resource+permission and subject are exactly
	// the same.
	AccessibleBecauseTheSame Accessibility = 4
)

// AccessibilitySet is a helper for tracking the accessibility, permissions, resources
// and subjects found for consistency testing.
type AccessibilitySet struct {
	// ResourcesByNamespace is a multimap of all defined resources, by resource namespace.
	ResourcesByNamespace *mapz.MultiMap[string, tuple.ObjectAndRelation]

	// SubjectsByNamespace is a multimap of all defined subjects, by subject namespace.
	SubjectsByNamespace *mapz.MultiMap[string, tuple.ObjectAndRelation]

	// RelationshipsByResourceNamespace is a multimap of all defined relationships, by resource namespace.
	RelationshipsByResourceNamespace *mapz.MultiMap[string, tuple.Relationship]

	// UncomputedPermissionshipByRelationship is a map from a relationship string of the form
	// "resourceType:resourceObjectID#permission@subjectType:subjectObjectID" to its
	// associated *uncomputed* (i.e. caveats not processed) permissionship state.
	UncomputedPermissionshipByRelationship map[string]dispatchv1.ResourceCheckResult_Membership

	// PermissionshipByRelationship is a map from a relationship string of the form
	// "resourceType:resourceObjectID#permission@subjectType:subjectObjectID" to its
	// associated computed (i.e. caveats processed) permissionship state.
	PermissionshipByRelationship map[string]dispatchv1.ResourceCheckResult_Membership

	// AccessibilityByRelationship is a map from a relationship string of the form
	// "resourceType:resourceObjectID#permission@subjectType:subjectObjectID" to its
	// associated computed accessibility state.
	AccessibilityByRelationship map[string]Accessibility
}

// addSelfCandidates includes objects on either side of a relationship as both
// resources and terminal subjects for types using self. Check still determines
// membership, including under intersections and exclusions.
func addSelfCandidates(t *testing.T, definitions []*core.NamespaceDefinition, resourcesByNamespace, subjectsByNamespace *mapz.MultiMap[string, tuple.ObjectAndRelation]) {
	t.Helper()

	for _, ns := range definitions {
		for _, relation := range ns.Relation {
			self, err := graphutil.WalkRewrite(relation.UsersetRewrite, func(child *core.SetOperation_Child) (any, error) {
				if _, ok := child.ChildType.(*core.SetOperation_Child_XSelf); ok {
					return true, nil
				}
				return nil, nil
			})
			require.NoError(t, err)
			if self == nil {
				continue
			}

			resources, _ := resourcesByNamespace.Get(ns.Name)
			subjects, _ := subjectsByNamespace.Get(ns.Name)
			resourceIDs := mapz.NewSet[string]()
			terminalIDs := mapz.NewSet[string]()
			for _, resource := range resources {
				resourceIDs.Add(resource.ObjectID)
			}
			for _, subject := range subjects {
				if subject.ObjectID == tuple.PublicWildcard {
					continue
				}
				if subject.Relation == tuple.Ellipsis {
					terminalIDs.Add(subject.ObjectID)
				}
				if resourceIDs.Add(subject.ObjectID) {
					resourcesByNamespace.Add(ns.Name, subject.WithRelation(relation.Name))
				}
			}
			for _, id := range resourceIDs.AsSlice() {
				if !terminalIDs.Has(id) {
					subjectsByNamespace.Add(ns.Name, tuple.ONR(ns.Name, id, tuple.Ellipsis))
				}
			}
			break
		}
	}
}

// BuildAccessibilitySet builds and returns an accessibility set for the given consistency
// cluster and data. Note that this function does *a lot* of checks, and should not be used
// outside of testing.
func BuildAccessibilitySet(t *testing.T, ctx context.Context, populated *validationfile.PopulatedValidationFile, ds datastore.Datastore) *AccessibilitySet {
	// Compute all relationships and objects by namespace.
	relsByResourceNamespace := mapz.NewMultiMap[string, tuple.Relationship]()
	resourcesByNamespace := mapz.NewMultiMap[string, tuple.ObjectAndRelation]()
	subjectsByNamespace := mapz.NewMultiMap[string, tuple.ObjectAndRelation]()
	allObjectIds := mapz.NewSet[string]()

	for _, tpl := range populated.Relationships {
		relsByResourceNamespace.Add(tpl.Resource.ObjectType, tpl)
		resourcesByNamespace.Add(tpl.Resource.ObjectType, tpl.Resource)
		subjectsByNamespace.Add(tpl.Subject.ObjectType, tpl.Subject)
		allObjectIds.Add(tpl.Resource.ObjectID)

		if tpl.Subject.ObjectID != tuple.PublicWildcard {
			allObjectIds.Add(tpl.Subject.ObjectID)
		}
	}

	addSelfCandidates(t, populated.NamespaceDefinitions, resourcesByNamespace, subjectsByNamespace)

	// Run a *dispatched* check for each {resource+permission, defined subject} pair and
	// record the results. Note that we use a dispatched check to ensure that we
	// find caveated subjects. We then run a fully caveated-processed check on the
	// caveated results to see if they are static.
	//
	// NOTE: We only conduct checks here for subjects identified above,
	// rather than every possible subject, as the latter would make the consistency test suite
	// VERY slow, due to the combinatorial size of all possible subjects.
	headRevisionResult, err := ds.HeadRevision(ctx)
	require.NoError(t, err)
	headRevision := headRevisionResult.Revision

	params, err := graph.NewDefaultDispatcherParametersForTesting()
	require.NoError(t, err)
	dispatcher, err := graph.NewLocalOnlyDispatcher(params)
	require.NoError(t, err)
	t.Cleanup(func() { dispatcher.Close() })
	permissionshipByRelationship := map[string]dispatchv1.ResourceCheckResult_Membership{}
	uncomputedPermissionshipByRelationship := map[string]dispatchv1.ResourceCheckResult_Membership{}
	accessibilityByRelationship := map[string]Accessibility{}

	for _, resourceType := range populated.NamespaceDefinitions {
		for _, possibleResourceID := range allObjectIds.AsSlice() {
			for _, relationOrPermission := range resourceType.Relation {
				for _, subject := range subjectsByNamespace.Values() {
					if subject.ObjectID == tuple.PublicWildcard {
						continue
					}

					resourceRelation := tuple.RelationReference{
						ObjectType: resourceType.Name,
						Relation:   relationOrPermission.Name,
					}

					results, err := dispatcher.DispatchCheck(ctx, &dispatchv1.DispatchCheckRequest{
						ResourceRelation: resourceRelation.ToCoreRR(),
						ResourceIds:      []string{possibleResourceID},
						Subject:          subject.ToCoreONR(),
						ResultsSetting:   dispatchv1.DispatchCheckRequest_ALLOW_SINGLE_RESULT,
						Metadata: &dispatchv1.ResolverMeta{
							AtRevision:     headRevision.String(),
							DepthRemaining: 50,
							TraversalBloom: dispatchv1.MustNewTraversalBloomFilter(50),
							SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
						},
					})
					require.NoError(t, err)

					resourceAndRelation := tuple.ObjectAndRelation{
						ObjectType: resourceType.Name,
						ObjectID:   possibleResourceID,
						Relation:   relationOrPermission.Name,
					}
					permString := tuple.MustString(tuple.Relationship{
						RelationshipReference: tuple.RelationshipReference{
							Resource: resourceAndRelation,
							Subject:  subject,
						},
					})

					if result, ok := results.ResultsByResourceId[possibleResourceID]; ok {
						membership := result.Membership
						uncomputedPermissionshipByRelationship[permString] = membership

						// If the subject is caveated, run a computed check to determine if it
						// statically has permission (or not). This can happen if the caveat context
						// is fully specified on the relationship.
						if membership == dispatchv1.ResourceCheckResult_CAVEATED_MEMBER {
							cr, _, err := computed.ComputeCheck(ctx, dispatcher,
								caveattypes.Default.TypeSet,
								computed.CheckParameters{
									ResourceType:  resourceRelation,
									Subject:       subject,
									CaveatContext: nil,
									AtRevision:    headRevision,
									MaximumDepth:  50,
									SchemaHash:    datalayer.NoSchemaHashForTesting,
								},
								possibleResourceID,
								100,
							)
							require.NoError(t, err)
							membership = cr.Membership
						}

						permissionshipByRelationship[permString] = membership

						switch membership {
						case dispatchv1.ResourceCheckResult_NOT_MEMBER:
							accessibilityByRelationship[permString] = NotAccessibleDueToPrespecifiedCaveat

						case dispatchv1.ResourceCheckResult_CAVEATED_MEMBER:
							fallthrough

						case dispatchv1.ResourceCheckResult_MEMBER:
							if tuple.ONREqual(resourceAndRelation, subject) {
								accessibilityByRelationship[permString] = AccessibleBecauseTheSame
							} else {
								if isAccessibleViaWildcardOnly(t, ctx, dispatcher, headRevision, resourceAndRelation, subject) {
									accessibilityByRelationship[permString] = AccessibleViaWildcardOnly
								} else {
									accessibilityByRelationship[permString] = AccessibleDirectly
								}
							}

						default:
							panic("unknown membership result")
						}
					} else {
						uncomputedPermissionshipByRelationship[permString] = dispatchv1.ResourceCheckResult_NOT_MEMBER
						permissionshipByRelationship[permString] = dispatchv1.ResourceCheckResult_NOT_MEMBER
						accessibilityByRelationship[permString] = NotAccessible
					}
				}
			}
		}
	}

	return &AccessibilitySet{
		RelationshipsByResourceNamespace:       relsByResourceNamespace,
		ResourcesByNamespace:                   resourcesByNamespace,
		SubjectsByNamespace:                    subjectsByNamespace,
		PermissionshipByRelationship:           permissionshipByRelationship,
		UncomputedPermissionshipByRelationship: uncomputedPermissionshipByRelationship,
		AccessibilityByRelationship:            accessibilityByRelationship,
	}
}

// UncomputedPermissionshipFor returns the uncomputed permissionship for the given
// resource+permission and subject. If not found, returns false.
func (as *AccessibilitySet) UncomputedPermissionshipFor(resourceAndRelation tuple.ObjectAndRelation, subject tuple.ObjectAndRelation) (dispatchv1.ResourceCheckResult_Membership, bool) {
	relString := tuple.MustString(tuple.Relationship{
		RelationshipReference: tuple.RelationshipReference{
			Resource: resourceAndRelation,
			Subject:  subject,
		},
	})
	permissionship, ok := as.UncomputedPermissionshipByRelationship[relString]
	return permissionship, ok
}

// AccessibiliyAndPermissionshipFor returns the computed accessibility and permissionship for the
// given resource+permission and subject. If not found, returns false.
func (as *AccessibilitySet) AccessibilityAndPermissionshipFor(resourceAndRelation tuple.ObjectAndRelation, subject tuple.ObjectAndRelation) (Accessibility, dispatchv1.ResourceCheckResult_Membership, bool) {
	relString := tuple.MustString(tuple.Relationship{
		RelationshipReference: tuple.RelationshipReference{
			Resource: resourceAndRelation,
			Subject:  subject,
		},
	})
	accessibility, ok := as.AccessibilityByRelationship[relString]
	if !ok {
		return NotAccessible, dispatchv1.ResourceCheckResult_UNKNOWN, false
	}

	permissionship := as.PermissionshipByRelationship[relString]
	return accessibility, permissionship, ok
}

// DirectlyAccessibleDefinedSubjects returns all subjects that have direct access/permission on the
// resource+permission. Direct access is defined as not being granted access via a wildcard.
func (as *AccessibilitySet) DirectlyAccessibleDefinedSubjects(resourceAndRelation tuple.ObjectAndRelation) []tuple.ObjectAndRelation {
	found := make([]tuple.ObjectAndRelation, 0)
	for relString, accessibility := range as.AccessibilityByRelationship {
		if accessibility != AccessibleDirectly {
			continue
		}

		parsed := tuple.MustParse(relString)
		if !tuple.ONREqual(parsed.Resource, resourceAndRelation) {
			continue
		}

		found = append(found, parsed.Subject)
	}
	return found
}

// DirectlyAccessibleDefinedSubjectsOfType returns all subjects that have direct access/permission on the
// resource+permission and match the given subject type.
// Direct access is defined as not being granted access via a wildcard.
func (as *AccessibilitySet) DirectlyAccessibleDefinedSubjectsOfType(resourceAndRelation tuple.ObjectAndRelation, subjectType tuple.RelationReference) map[string]ObjectAndPermission {
	found := map[string]ObjectAndPermission{}
	for relString, accessibility := range as.AccessibilityByRelationship {
		// NOTE: we also ignore subjects granted access by being themselves.
		if accessibility != AccessibleDirectly && accessibility != AccessibleBecauseTheSame {
			continue
		}

		parsed := tuple.MustParse(relString)
		if !tuple.ONREqual(parsed.Resource, resourceAndRelation) {
			continue
		}

		if parsed.Subject.ObjectType != subjectType.ObjectType || parsed.Subject.Relation != subjectType.Relation {
			continue
		}

		permissionship := as.PermissionshipByRelationship[relString]

		found[parsed.Subject.ObjectID] = ObjectAndPermission{
			ObjectID:   parsed.Subject.ObjectID,
			IsCaveated: permissionship == dispatchv1.ResourceCheckResult_CAVEATED_MEMBER,
		}
	}
	return found
}

// SubjectTypes returns all *defined* subject types found.
func (as *AccessibilitySet) SubjectTypes() []tuple.RelationReference {
	subjectTypes := map[string]tuple.RelationReference{}
	for _, subject := range as.SubjectsByNamespace.Values() {
		subjectTypes[tuple.StringRR(subject.RelationReference())] = subject.RelationReference()
	}
	return slices.Collect(maps.Values(subjectTypes))
}

// AllSubjectsNoWildcards returns all *defined*, non-wildcard subjects found.
func (as *AccessibilitySet) AllSubjectsNoWildcards() []tuple.ObjectAndRelation {
	subjects := make([]tuple.ObjectAndRelation, 0)
	seenSubjects := mapz.NewSet[string]()
	for _, subject := range as.SubjectsByNamespace.Values() {
		if subject.ObjectID == tuple.PublicWildcard {
			continue
		}
		if seenSubjects.Add(tuple.StringONR(subject)) {
			subjects = append(subjects, subject)
		}
	}
	return subjects
}

// AllResourcesNoWildcards returns all defined resources without wildcards.
func (as *AccessibilitySet) AllResourcesNoWildcards() []tuple.ObjectAndRelation {
	resources := make([]tuple.ObjectAndRelation, 0)
	seenResources := mapz.NewSet[string]()
	for _, resource := range as.ResourcesByNamespace.Values() {
		if seenResources.Add(tuple.StringONR(resource)) {
			resources = append(resources, resource)
		}
	}
	return resources
}

// LookupAccessibleResources returns all resources of the given type that are accessible to the
// given subject.
func (as *AccessibilitySet) LookupAccessibleResources(resourceType tuple.RelationReference, subject tuple.ObjectAndRelation) map[string]ObjectAndPermission {
	foundResources := map[string]ObjectAndPermission{}
	for permString, permissionship := range as.PermissionshipByRelationship {
		if permissionship == dispatchv1.ResourceCheckResult_NOT_MEMBER {
			continue
		}

		parsed := tuple.MustParse(permString)
		if parsed.Resource.ObjectType != resourceType.ObjectType ||
			parsed.Resource.Relation != resourceType.Relation {
			continue
		}

		if parsed.Subject.ObjectType != subject.ObjectType ||
			parsed.Subject.ObjectID != subject.ObjectID ||
			parsed.Subject.Relation != subject.Relation {
			continue
		}

		foundResources[parsed.Resource.ObjectID] = ObjectAndPermission{
			ObjectID:   parsed.Resource.ObjectID,
			IsCaveated: permissionship == dispatchv1.ResourceCheckResult_CAVEATED_MEMBER,
		}
	}

	return foundResources
}

// LookupAccessibleSubjects returns all subjects that have access to the given resource.
func (as *AccessibilitySet) LookupAccessibleSubjects(resource tuple.ObjectAndRelation) map[string]ObjectAndPermission {
	foundSubjects := map[string]ObjectAndPermission{}
	for permString, permissionship := range as.PermissionshipByRelationship {
		if permissionship == dispatchv1.ResourceCheckResult_NOT_MEMBER {
			continue
		}

		parsed := tuple.MustParse(permString)
		if parsed.Resource.ObjectType != resource.ObjectType ||
			parsed.Resource.ObjectID != resource.ObjectID ||
			parsed.Resource.Relation != resource.Relation {
			continue
		}

		if parsed.Subject.ObjectID == tuple.PublicWildcard {
			continue
		}

		subjectKey := tuple.StringONR(parsed.Subject)
		foundSubjects[subjectKey] = ObjectAndPermission{
			ObjectID:   subjectKey,
			IsCaveated: permissionship == dispatchv1.ResourceCheckResult_CAVEATED_MEMBER,
		}
	}

	return foundSubjects
}

func isAccessibleViaWildcardOnly(
	t *testing.T,
	ctx context.Context,
	dispatcher dispatch.Dispatcher,
	revision datastore.Revision,
	resourceAndPermission tuple.ObjectAndRelation,
	subject tuple.ObjectAndRelation,
) bool {
	resp, err := dispatcher.DispatchExpand(ctx, &dispatchv1.DispatchExpandRequest{
		ResourceAndRelation: resourceAndPermission.ToCoreONR(),
		Metadata: &dispatchv1.ResolverMeta{
			AtRevision:     revision.String(),
			DepthRemaining: 100,
			TraversalBloom: dispatchv1.MustNewTraversalBloomFilter(100),
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
		ExpansionMode: dispatchv1.DispatchExpandRequest_RECURSIVE,
	})
	require.NoError(t, err)

	subjectsFound, err := developmentmembership.AccessibleExpansionSubjects(resp.TreeNode)
	require.NoError(t, err)
	return !subjectsFound.Contains(subject)
}
