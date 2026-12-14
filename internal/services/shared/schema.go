package shared

import (
	"context"
	"errors"
	"maps"

	"go.opentelemetry.io/otel"

	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/internal/namespace"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	"github.com/authzed/spicedb/pkg/datastore/queryshape"
	caveatdiff "github.com/authzed/spicedb/pkg/diff/caveats"
	nsdiff "github.com/authzed/spicedb/pkg/diff/namespace"
	"github.com/authzed/spicedb/pkg/genutil/mapz"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
	"github.com/authzed/spicedb/pkg/schema"
	"github.com/authzed/spicedb/pkg/schemadsl/compiler"
	"github.com/authzed/spicedb/pkg/spiceerrors"
	"github.com/authzed/spicedb/pkg/tuple"
)

var tracer = otel.Tracer("spicedb/internal/services/shared")

// ValidatedSchemaChanges is a set of validated schema changes that can be applied to the datastore.
type ValidatedSchemaChanges struct {
	compiled             *compiler.CompiledSchema
	validatedDefinitions map[string]*schema.ValidatedDefinition
	newCaveatDefNames    *mapz.Set[string]
	newObjectDefNames    *mapz.Set[string]
	// additiveOnly indicates whether all operations should be applied
	// or only those operations which are additive (i.e. not changes or deletions)
	additiveOnly bool
	schemaText   string
}

// ValidateSchemaChanges validates the schema found in the compiled schema and returns a
// ValidatedSchemaChanges, if fully validated.
func ValidateSchemaChanges(ctx context.Context, compiled *compiler.CompiledSchema, caveatTypeSet *caveattypes.TypeSet, additiveOnly bool, schemaText string) (*ValidatedSchemaChanges, error) {
	ctx, span := tracer.Start(ctx, "schema.ValidateSchemaChanges")
	defer span.End()
	// 1) Validate the caveats defined.
	newCaveatDefNames := mapz.NewSet[string]()
	for _, caveatDef := range compiled.CaveatDefinitions {
		if err := namespace.ValidateCaveatDefinition(caveatTypeSet, caveatDef); err != nil {
			return nil, err
		}

		newCaveatDefNames.Insert(caveatDef.Name)
	}

	// 2) Validate the type definitions.
	newObjectDefNames := mapz.NewSet[string]()
	validatedDefinitions := make(map[string]*schema.ValidatedDefinition, len(compiled.ObjectDefinitions))
	res := schema.ResolverForSchema(compiled)
	ts := schema.NewTypeSystem(res)

	for _, nsdef := range compiled.ObjectDefinitions {
		vts, err := ts.GetValidatedDefinition(ctx, nsdef.GetName())
		if err != nil {
			return nil, err
		}

		validatedDefinitions[nsdef.Name] = vts
		newObjectDefNames.Insert(nsdef.Name)
	}

	return &ValidatedSchemaChanges{
		compiled:             compiled,
		validatedDefinitions: validatedDefinitions,
		newCaveatDefNames:    newCaveatDefNames,
		newObjectDefNames:    newObjectDefNames,
		additiveOnly:         additiveOnly,
		schemaText:           schemaText,
	}, nil
}

// AppliedSchemaChanges holds information about the applied schema changes.
type AppliedSchemaChanges struct {
	// TotalOperationCount holds the total number of "dispatch" operations performed by the schema
	// being applied.
	TotalOperationCount int

	// NewObjectDefNames contains the names of the newly added object definitions.
	NewObjectDefNames []string

	// RemovedObjectDefNames contains the names of the removed object definitions.
	RemovedObjectDefNames []string

	// NewCaveatDefNames contains the names of the newly added caveat definitions.
	NewCaveatDefNames []string

	// RemovedCaveatDefNames contains the names of the removed caveat definitions.
	RemovedCaveatDefNames []string

	// SchemaHash is the hash of the resulting schema. It is a bypass sentinel
	// when the changes were applied via the additive-only or legacy-only storage
	// paths, which do not produce a unified schema hash.
	SchemaHash datalayer.SchemaHash
}

// ApplySchemaChanges applies schema changes found in the validated changes struct, via the specified
// ReadWriteTransaction.
func ApplySchemaChanges(ctx context.Context, rwt datalayer.ReadWriteTransaction, caveatTypeSet *caveattypes.TypeSet, validated *ValidatedSchemaChanges) (*AppliedSchemaChanges, error) {
	return ApplySchemaChangesWithQuerier(ctx, rwt, rwt, caveatTypeSet, validated)
}

// ApplySchemaChangesWithQuerier applies schema changes like ApplySchemaChanges, but runs the
// checks for relationships that the changes would orphan against querier instead of rwt.
func ApplySchemaChangesWithQuerier(ctx context.Context, rwt datalayer.ReadWriteTransaction, querier RelationshipQuerier, caveatTypeSet *caveattypes.TypeSet, validated *ValidatedSchemaChanges) (*AppliedSchemaChanges, error) {
	ctx, span := tracer.Start(ctx, "schema.ApplySchemaChanges")
	defer span.End()
	existingCaveats, existingObjectDefs, err := readExistingDefinitions(ctx, rwt)
	if err != nil {
		return nil, err
	}
	return applySchemaChangesOverExisting(ctx, rwt, querier, caveatTypeSet, validated, existingCaveats, existingObjectDefs)
}

// CheckSchemaChanges runs the checks of ApplySchemaChanges against reader, without writing
// anything: it fails if the changes would leave relationships without schema. It returns the
// text of the schema it diffed against, which is empty if there is no schema.
func CheckSchemaChanges(ctx context.Context, reader datalayer.RevisionedReader, caveatTypeSet *caveattypes.TypeSet, validated *ValidatedSchemaChanges) (string, error) {
	ctx, span := tracer.Start(ctx, "schema.CheckSchemaChanges")
	defer span.End()
	existingCaveats, existingObjectDefs, err := readExistingDefinitions(ctx, reader)
	if err != nil {
		return "", err
	}
	if _, err := checkSchemaChanges(ctx, reader, caveatTypeSet, validated, existingCaveats, existingObjectDefs); err != nil {
		return "", err
	}
	return ExistingSchemaText(ctx, reader)
}

// ExistingSchemaText returns the text of the schema reader sees, or an empty string if there
// is no schema.
func ExistingSchemaText(ctx context.Context, reader datalayer.RevisionedReader) (string, error) {
	sr, err := reader.ReadSchema(ctx)
	if err != nil {
		if errors.Is(err, datastore.ErrSchemaNotFound) {
			return "", nil
		}
		return "", err
	}
	text, err := sr.SchemaText(ctx)
	if errors.Is(err, datastore.ErrSchemaNotFound) {
		return "", nil
	}
	return text, err
}

// readExistingDefinitions returns the caveat and object definitions reader sees. Both are empty
// if there is no schema.
func readExistingDefinitions(ctx context.Context, reader datalayer.RevisionedReader) ([]*core.CaveatDefinition, []*core.NamespaceDefinition, error) {
	sr, err := reader.ReadSchema(ctx)
	if err != nil {
		if errors.Is(err, datastore.ErrSchemaNotFound) {
			return nil, nil, nil
		}
		return nil, nil, err
	}

	existingCaveatDefs, err := sr.ListAllCaveatDefinitions(ctx)
	if err != nil {
		return nil, nil, err
	}
	existingCaveats := make([]*core.CaveatDefinition, 0, len(existingCaveatDefs))
	for _, caveatDef := range existingCaveatDefs {
		existingCaveats = append(existingCaveats, caveatDef.Definition)
	}

	existingTypeDefs, err := sr.ListAllTypeDefinitions(ctx)
	if err != nil {
		return nil, nil, err
	}
	existingObjectDefs := make([]*core.NamespaceDefinition, 0, len(existingTypeDefs))
	for _, typeDef := range existingTypeDefs {
		existingObjectDefs = append(existingObjectDefs, typeDef.Definition)
	}

	return existingCaveats, existingObjectDefs, nil
}

// ApplySchemaChangesOverExisting applies schema changes found in the validated changes struct, against
// existing caveat and object definitions given.
// The idea is that the given schema will be diffed against the existing objects given, and any
// objects not named in one of those two which are present in the datastore will be preserved.
func ApplySchemaChangesOverExisting(
	ctx context.Context,
	rwt datalayer.ReadWriteTransaction,
	caveatTypeSet *caveattypes.TypeSet,
	validated *ValidatedSchemaChanges,
	existingCaveats []*core.CaveatDefinition,
	existingObjectDefs []*core.NamespaceDefinition,
) (*AppliedSchemaChanges, error) {
	return applySchemaChangesOverExisting(ctx, rwt, rwt, caveatTypeSet, validated, existingCaveats, existingObjectDefs)
}

// checkedSchemaChanges is the result of checkSchemaChanges.
type checkedSchemaChanges struct {
	caveatDefsWithChanges  []*core.CaveatDefinition
	objectDefsWithChanges  []*core.NamespaceDefinition
	existingCaveatDefNames *mapz.Set[string]
	existingObjectDefNames *mapz.Set[string]
	removedCaveatDefNames  *mapz.Set[string]
	removedObjectDefNames  *mapz.Set[string]
}

// checkSchemaChanges diffs the validated changes against the existing definitions and uses
// querier to check that the changes leave no relationship without schema.
func checkSchemaChanges(
	ctx context.Context,
	querier RelationshipQuerier,
	caveatTypeSet *caveattypes.TypeSet,
	validated *ValidatedSchemaChanges,
	existingCaveats []*core.CaveatDefinition,
	existingObjectDefs []*core.NamespaceDefinition,
) (*checkedSchemaChanges, error) {
	// Build a map of existing caveats to determine those being removed, if any.
	existingCaveatDefMap := make(map[string]*core.CaveatDefinition, len(existingCaveats))
	existingCaveatDefNames := mapz.NewSet[string]()

	for _, existingCaveat := range existingCaveats {
		existingCaveatDefMap[existingCaveat.Name] = existingCaveat
		existingCaveatDefNames.Insert(existingCaveat.Name)
	}

	// For each caveat definition, perform a diff and ensure the changes will not result in type errors.
	caveatDefsWithChanges := make([]*core.CaveatDefinition, 0, len(validated.compiled.CaveatDefinitions))
	for _, caveatDef := range validated.compiled.CaveatDefinitions {
		diff, err := sanityCheckCaveatChanges(caveatTypeSet, caveatDef, existingCaveatDefMap)
		if err != nil {
			return nil, err
		}

		if len(diff.Deltas()) > 0 {
			caveatDefsWithChanges = append(caveatDefsWithChanges, caveatDef)
		}
	}

	removedCaveatDefNames := existingCaveatDefNames.Subtract(validated.newCaveatDefNames)

	// Build a map of existing definitions to determine those being removed, if any.
	existingObjectDefMap := make(map[string]*core.NamespaceDefinition, len(existingObjectDefs))
	existingObjectDefNames := mapz.NewSet[string]()
	for _, existingDef := range existingObjectDefs {
		existingObjectDefMap[existingDef.Name] = existingDef
		existingObjectDefNames.Insert(existingDef.Name)
	}

	// For each definition, perform a diff and ensure the changes will not result in any
	// breaking changes.
	objectDefsWithChanges := make([]*core.NamespaceDefinition, 0, len(validated.compiled.ObjectDefinitions))
	for _, nsdef := range validated.compiled.ObjectDefinitions {
		diff, err := sanityCheckNamespaceChanges(ctx, querier, nsdef, existingObjectDefMap)
		if err != nil {
			return nil, err
		}

		if len(diff.Deltas()) > 0 {
			objectDefsWithChanges = append(objectDefsWithChanges, nsdef)
		}
	}

	log.Ctx(ctx).
		Trace().
		Int("objectDefinitions", len(validated.compiled.ObjectDefinitions)).
		Int("caveatDefinitions", len(validated.compiled.CaveatDefinitions)).
		Int("objectDefsWithChanges", len(objectDefsWithChanges)).
		Int("caveatDefsWithChanges", len(caveatDefsWithChanges)).
		Msg("validated namespace definitions")

	// Ensure that deleting namespaces will not result in any relationships left without associated
	// schema. We only check the resource type as the subject type is handled by the schema validator,
	// which will allow the deletion of the subject type if it is not used in any relation anyway.
	removedObjectDefNames := existingObjectDefNames.Subtract(validated.newObjectDefNames)
	if !validated.additiveOnly {
		if err := removedObjectDefNames.ForEach(func(nsdefName string) error {
			return ensureNoRelationshipsExistWithResourceType(ctx, querier, nsdefName)
		}); err != nil {
			return nil, err
		}
	}

	return &checkedSchemaChanges{
		caveatDefsWithChanges:  caveatDefsWithChanges,
		objectDefsWithChanges:  objectDefsWithChanges,
		existingCaveatDefNames: existingCaveatDefNames,
		existingObjectDefNames: existingObjectDefNames,
		removedCaveatDefNames:  removedCaveatDefNames,
		removedObjectDefNames:  removedObjectDefNames,
	}, nil
}

// applySchemaChangesOverExisting implements ApplySchemaChangesOverExisting, running the
// relationship checks against querier.
func applySchemaChangesOverExisting(
	ctx context.Context,
	rwt datalayer.ReadWriteTransaction,
	querier RelationshipQuerier,
	caveatTypeSet *caveattypes.TypeSet,
	validated *ValidatedSchemaChanges,
	existingCaveats []*core.CaveatDefinition,
	existingObjectDefs []*core.NamespaceDefinition,
) (*AppliedSchemaChanges, error) {
	ctx, span := tracer.Start(ctx, "schema.ApplySchemaChangesOverExisting")
	defer span.End()

	checked, err := checkSchemaChanges(ctx, querier, caveatTypeSet, validated, existingCaveats, existingObjectDefs)
	if err != nil {
		return nil, err
	}
	caveatDefsWithChanges := checked.caveatDefsWithChanges
	objectDefsWithChanges := checked.objectDefsWithChanges
	existingCaveatDefNames := checked.existingCaveatDefNames
	existingObjectDefNames := checked.existingObjectDefNames
	removedCaveatDefNames := checked.removedCaveatDefNames
	removedObjectDefNames := checked.removedObjectDefNames

	// Annotate every definition, not only changed ones: the non-additive path below
	// writes all compiled definitions, so an unannotated copy of an unchanged
	// definition would overwrite the stored, annotated one.
	for _, nsdef := range validated.compiled.ObjectDefinitions {
		vts, ok := validated.validatedDefinitions[nsdef.Name]
		if !ok {
			return nil, spiceerrors.MustBugf("validated type system not found for namespace `%s`", nsdef.Name)
		}

		if err := namespace.AnnotateNamespace(vts); err != nil {
			return nil, err
		}
	}

	// The schema hash is produced only by the unified-storage write path.
	// Additive-only changes and legacy-only storage do not produce one.
	schemaHash := datalayer.NoSchemaHashInLegacyMode

	if validated.additiveOnly {
		// DEPRECATED: Use of legacy methods for additive-only schema changes is deprecated.
		// This path is maintained for backwards compatibility but will be removed in a future version.
		lw := rwt.LegacySchemaWriter()

		// Write the new/changes caveats.
		if len(caveatDefsWithChanges) > 0 {
			if err := lw.LegacyWriteCaveats(ctx, caveatDefsWithChanges); err != nil {
				return nil, err
			}
		}

		// Write the new/changed namespaces.
		if len(objectDefsWithChanges) > 0 {
			if err := lw.LegacyWriteNamespaces(ctx, objectDefsWithChanges...); err != nil {
				return nil, err
			}
		}
	} else {
		// Use the WriteSchema method for non-additive changes, which handles
		// writing and deleting in a single operation.

		// Get the list of extant definitions so that we can add them to the
		// list of definitions that should be written in the single shot
		var allExtantDefinitions map[string]datastore.SchemaDefinition
		sr, err := rwt.ReadSchema(ctx)
		if err != nil {
			if !errors.Is(err, datastore.ErrSchemaNotFound) {
				return nil, err
			}
			// No existing schema — treat as empty, same as the ApplySchemaChanges caller does.
		} else {
			allExtantDefinitions, err = sr.ListAllSchemaDefinitions(ctx)
			if err != nil {
				return nil, err
			}
		}

		writtenDefinitionNames := mapz.NewSet[string]()
		for _, def := range validated.compiled.CaveatDefinitions {
			writtenDefinitionNames.Add(def.Name)
		}
		for _, def := range validated.compiled.ObjectDefinitions {
			writtenDefinitionNames.Add(def.Name)
		}

		changedDefinitionNames := writtenDefinitionNames.Union(removedObjectDefNames).Union(removedCaveatDefNames)

		unchangedDefinitions := make([]datastore.SchemaDefinition, 0)
		for _, def := range allExtantDefinitions {
			if !changedDefinitionNames.Has(def.GetName()) {
				unchangedDefinitions = append(unchangedDefinitions, def)
			}
		}

		// Build the full list of schema definitions to write
		definitions := make([]datastore.SchemaDefinition, 0, len(validated.compiled.ObjectDefinitions)+len(validated.compiled.CaveatDefinitions)+len(unchangedDefinitions))
		for _, caveatDef := range validated.compiled.CaveatDefinitions {
			definitions = append(definitions, caveatDef)
		}
		for _, objectDef := range validated.compiled.ObjectDefinitions {
			definitions = append(definitions, objectDef)
		}
		definitions = append(definitions, unchangedDefinitions...)

		// WriteSchema will handle writing new/changed definitions and deleting removed ones
		writtenSchemaHash, err := rwt.WriteSchema(ctx, definitions, validated.schemaText, caveatTypeSet)
		if err != nil {
			return nil, err
		}
		schemaHash = writtenSchemaHash
	}

	log.Ctx(ctx).Trace().
		Interface("objectDefinitions", validated.compiled.ObjectDefinitions).
		Interface("caveatDefinitions", validated.compiled.CaveatDefinitions).
		Object("addedOrChangedObjectDefinitions", validated.newObjectDefNames).
		Object("removedObjectDefinitions", removedObjectDefNames).
		Object("addedOrChangedCaveatDefinitions", validated.newCaveatDefNames).
		Object("removedCaveatDefinitions", removedCaveatDefNames).
		Msg("completed schema update")

	return &AppliedSchemaChanges{
		TotalOperationCount:   len(validated.compiled.ObjectDefinitions) + len(validated.compiled.CaveatDefinitions) + removedObjectDefNames.Len() + removedCaveatDefNames.Len(),
		NewObjectDefNames:     validated.newObjectDefNames.Subtract(existingObjectDefNames).AsSlice(),
		RemovedObjectDefNames: removedObjectDefNames.AsSlice(),
		NewCaveatDefNames:     validated.newCaveatDefNames.Subtract(existingCaveatDefNames).AsSlice(),
		RemovedCaveatDefNames: removedCaveatDefNames.AsSlice(),
		SchemaHash:            schemaHash,
	}, nil
}

// sanityCheckCaveatChanges ensures that a caveat definition being written does not break
// the types of the parameters that may already exist on relationships.
func sanityCheckCaveatChanges(
	caveatTypeSet *caveattypes.TypeSet,
	caveatDef *core.CaveatDefinition,
	existingDefs map[string]*core.CaveatDefinition,
) (*caveatdiff.Diff, error) {
	// Ensure that the updated namespace does not break the existing tuple data.
	existing := existingDefs[caveatDef.Name]
	diff, err := caveatdiff.DiffCaveats(existing, caveatDef, caveatTypeSet)
	if err != nil {
		return nil, err
	}

	for _, delta := range diff.Deltas() {
		switch delta.Type {
		case caveatdiff.RemovedParameter:
			return diff, NewSchemaWriteDataValidationError("cannot remove parameter `%s` on caveat `%s`", []any{delta.ParameterName, caveatDef.Name}, map[string]string{
				"caveat_name":    caveatDef.Name,
				"parameter_name": delta.ParameterName,
				"operation":      "remove_parameter",
			})

		case caveatdiff.ParameterTypeChanged:
			return diff, NewSchemaWriteDataValidationError("cannot change the type of parameter `%s` on caveat `%s`", []any{delta.ParameterName, caveatDef.Name}, map[string]string{
				"caveat_name":    caveatDef.Name,
				"parameter_name": delta.ParameterName,
				"operation":      "change_parameter_type",
			})
		}
	}

	return diff, nil
}

// ensureNoRelationshipsExistWithResourceType ensures that no relationships exist within the namespace with the given name as a resource type.
// NOTE: this does *not* check for use of the namespace as a subject type, as that should be handled by the caller.
func ensureNoRelationshipsExistWithResourceType(ctx context.Context, querier RelationshipQuerier, namespaceName string) error {
	qy, qyErr := querier.QueryRelationships(
		ctx,
		datastore.RelationshipsFilter{OptionalResourceType: namespaceName},
		options.WithLimit(options.LimitOne),
		options.WithQueryShape(queryshape.FindResourceOfType),
		options.WithSkipCaveats(true),
	)
	return errorIfTupleIteratorReturnsTuples(
		ctx,
		qy,
		qyErr,
		"cannot delete object definition `%s`, as at least one relationship exists under it",
		[]any{namespaceName},
		map[string]string{
			"resource_type": namespaceName,
			"operation":     "delete_object_definition",
		},
	)
}

// sanityCheckNamespaceChanges ensures that a namespace definition being written does not result
// in breaking changes, such as relationships without associated defined schema object definitions
// and relations.
func sanityCheckNamespaceChanges(
	ctx context.Context,
	querier RelationshipQuerier,
	nsdef *core.NamespaceDefinition,
	existingDefs map[string]*core.NamespaceDefinition,
) (*nsdiff.Diff, error) {
	// Ensure that the updated namespace does not break the existing tuple data.
	existing := existingDefs[nsdef.Name]
	diff, err := nsdiff.DiffNamespaces(existing, nsdef)
	if err != nil {
		return nil, err
	}

	for _, delta := range diff.Deltas() {
		switch delta.Type {
		case nsdiff.RemovedRelation:
			// NOTE: We add the subject filters here to ensure the reverse relationship index is used
			// by the datastores. As there is no index that has {namespace, relation} directly, but there
			// *is* an index that has {subject_namespace, subject_relation, namespace, relation}, we can
			// force the datastore to use the reverse index by adding the subject filters.
			var previousRelation *core.Relation
			for _, relation := range existing.Relation {
				if relation.Name == delta.RelationName {
					previousRelation = relation
					break
				}
			}

			if previousRelation == nil {
				return nil, spiceerrors.MustBugf("relation `%s` not found in existing namespace definition", delta.RelationName)
			}

			subjectSelectors := make([]datastore.SubjectsSelector, 0, len(previousRelation.TypeInformation.AllowedDirectRelations))
			for _, allowedType := range previousRelation.TypeInformation.AllowedDirectRelations {
				subjectSelectors = append(subjectSelectors, datastore.SubjectsSelector{
					OptionalSubjectType: allowedType.Namespace,
					RelationFilter:      subjectRelationFilterForAllowedType(allowedType),
				})
			}

			qy, qyErr := querier.QueryRelationships(
				ctx,
				datastore.RelationshipsFilter{
					OptionalResourceType:      nsdef.Name,
					OptionalResourceRelation:  delta.RelationName,
					OptionalSubjectsSelectors: subjectSelectors,
				},
				options.WithLimit(options.LimitOne),
				options.WithQueryShape(queryshape.FindResourceAndSubjectWithRelations),
				options.WithSkipCaveats(true),
			)

			err = errorIfTupleIteratorReturnsTuples(
				ctx,
				qy,
				qyErr,
				"cannot delete relation `%s` in object definition `%s`, as at least one relationship exists under it",
				[]any{delta.RelationName, nsdef.Name},
				map[string]string{
					"resource_type": nsdef.Name,
					"relation":      delta.RelationName,
					"operation":     "delete_relation",
				},
			)
			if err != nil {
				return diff, err
			}

			// Also check for right sides of tuples.
			spiceerrors.DebugAssertf(func() bool {
				return delta.RelationName != tuple.Ellipsis && delta.RelationName != ""
			}, "relation name should not be empty or ellipsis when checking for reverse relationships")

			qy, qyErr = querier.ReverseQueryRelationships(
				ctx,
				datastore.SubjectsFilter{
					SubjectType:    nsdef.Name,
					RelationFilter: datastore.SubjectRelationFilter{}.WithRelation(delta.RelationName),
				},
				options.WithLimitForReverse(options.LimitOne),
				options.WithQueryShapeForReverse(queryshape.FindSubjectOfTypeAndRelation),
				options.WithSkipCaveatsForReverse(true),
			)
			err = errorIfTupleIteratorReturnsTuples(
				ctx,
				qy,
				qyErr,
				"cannot delete relation `%s` in object definition `%s`, as at least one relationship references it as part of a subject",
				[]any{delta.RelationName, nsdef.Name},
				map[string]string{
					"resource_type": nsdef.Name,
					"relation":      delta.RelationName,
					"operation":     "delete_relation_reverse_check",
				},
			)
			if err != nil {
				return diff, err
			}

		case nsdiff.RelationAllowedTypeRemoved:
			// A wildcard type matches only `*` subjects, and a concrete type matches every
			// subject except `*`: wildcard relationships belong to the wildcard type, which
			// may remain on the relation.
			var optionalSubjectIds, excludedSubjectIds []string
			var optionalCaveatNameFilter datastore.CaveatNameFilter
			if delta.AllowedType.GetPublicWildcard() != nil {
				optionalSubjectIds = []string{tuple.PublicWildcard}
			} else {
				excludedSubjectIds = []string{tuple.PublicWildcard}
			}

			if delta.AllowedType.GetRequiredCaveat() != nil && delta.AllowedType.GetRequiredCaveat().CaveatName != "" {
				optionalCaveatNameFilter = datastore.WithCaveatName(delta.AllowedType.GetRequiredCaveat().CaveatName)
			} else {
				optionalCaveatNameFilter = datastore.WithNoCaveat()
			}

			expirationOption := datastore.ExpirationFilterOptionNoExpiration
			if delta.AllowedType.RequiredExpiration != nil {
				expirationOption = datastore.ExpirationFilterOptionHasExpiration
			}

			qyr, qyrErr := querier.QueryRelationships(
				ctx,
				datastore.RelationshipsFilter{
					OptionalResourceType:     nsdef.Name,
					OptionalResourceRelation: delta.RelationName,
					OptionalSubjectsSelectors: []datastore.SubjectsSelector{
						{
							OptionalSubjectType:        delta.AllowedType.Namespace,
							OptionalSubjectIds:         optionalSubjectIds,
							OptionalExcludedSubjectIds: excludedSubjectIds,
							RelationFilter:             subjectRelationFilterForAllowedType(delta.AllowedType),
						},
					},
					OptionalCaveatNameFilter: optionalCaveatNameFilter,
					OptionalExpirationOption: expirationOption,
				},
				options.WithLimit(options.LimitOne),
				options.WithQueryShape(queryshape.FindResourceRelationForSubjectRelation),
			)
			err = errorIfTupleIteratorReturnsTuples(
				ctx,
				qyr,
				qyrErr,
				"cannot remove allowed type `%s` from relation `%s` in object definition `%s`, as a relationship exists with it",
				[]any{schema.SourceForAllowedRelation(delta.AllowedType), delta.RelationName, nsdef.Name},
				map[string]string{
					"resource_type": nsdef.Name,
					"relation":      delta.RelationName,
					"allowed_type":  schema.SourceForAllowedRelation(delta.AllowedType),
					"operation":     "remove_allowed_type",
				},
			)
			if err != nil {
				return diff, err
			}
		}
	}
	return diff, nil
}

func subjectRelationFilterForAllowedType(allowedType *core.AllowedRelation) datastore.SubjectRelationFilter {
	rel := allowedType.GetRelation()
	if allowedType.GetPublicWildcard() != nil {
		// NOTE: wildcards are always stored as `...` in the relationship
		rel = tuple.Ellipsis
	}
	return datastore.SubjectRelationFilter{}.WithRelation(rel)
}

// errorIfTupleIteratorReturnsTuples takes a tuple iterator and any error that was generated
// when the original iterator was created, and returns an error if iterator contains any tuples.
func errorIfTupleIteratorReturnsTuples(_ context.Context, qy datastore.RelationshipIterator, qyErr error, message string, args []any, metadata map[string]string) error {
	if qyErr != nil {
		return qyErr
	}

	for rel, err := range qy {
		if err != nil {
			return err
		}

		strValue, err := tuple.String(rel)
		if err != nil {
			return err
		}

		// Create metadata with relationship information
		fullMetadata := maps.Clone(metadata)
		if fullMetadata == nil {
			fullMetadata = make(map[string]string)
		}
		fullMetadata["relationship"] = strValue
		// NOTE: gocritic doesn't like this form of an append,
		// but creating a new slice of []any and then running it through
		// the rest of the code produces different error messages,
		// so we're leaving it as-is
		newArgs := append(args, strValue) //nolint:gocritic
		return NewSchemaWriteDataValidationError(message+": %s", newArgs, fullMetadata)
	}

	return nil
}
