package compiler

import (
	"bufio"
	"container/list"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"

	"buf.build/go/protovalidate"
	"github.com/jzelinskie/stringz"

	"github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/pkg/caveats"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/genutil/mapz"
	"github.com/authzed/spicedb/pkg/namespace"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
	"github.com/authzed/spicedb/pkg/schemadsl/dslshape"
	"github.com/authzed/spicedb/pkg/schemadsl/input"
	"github.com/authzed/spicedb/pkg/spiceerrors"
)

type translationContext struct {
	objectTypePrefix *string
	mapper           input.PositionMapper
	skipValidate     bool
	allowedFlags     *mapz.Set[string]
	enabledFlags     *mapz.Set[string]
	existingNames    *mapz.Set[string]
	caveatTypeSet    *caveattypes.TypeSet

	// The mapping of partial name -> relations represented by the partial
	compiledPartials map[string][]*core.Relation

	// A mapping of partial name -> partial DSL nodes whose resolution depends on
	// the resolution of the named partial
	unresolvedPartials *mapz.MultiMap[string, *dslNode]
}

func (tctx *translationContext) prefixedPath(definitionName string) (string, error) {
	var prefix, name string
	if err := stringz.SplitInto(definitionName, "/", &prefix, &name); err != nil {
		if tctx.objectTypePrefix == nil {
			return "", fmt.Errorf("found reference `%s` without prefix", definitionName)
		}
		prefix = *tctx.objectTypePrefix
		name = definitionName
	}

	if prefix == "" {
		return name, nil
	}

	return stringz.Join("/", prefix, name), nil
}

const Ellipsis = "..."

func translate(tctx *translationContext, root *dslNode) (*CompiledSchema, error) {
	orderedDefinitions := make([]SchemaDefinition, 0, len(root.GetChildren()))
	var objectDefinitions []*core.NamespaceDefinition
	var caveatDefinitions []*core.CaveatDefinition

	// Copy the name set so that we're not mutating the parent's context
	// as we do our walk
	names := tctx.existingNames.Copy()

	// Enable use flags before any translation occurs, since partials (below)
	// and hoisted imported definitions (in the main loop) are translated before
	// the loop reaches the use nodes in source order.
	for _, topLevelNode := range root.GetChildren() {
		if topLevelNode.GetType() == dslshape.NodeTypeUseFlag {
			if err := translateUseFlag(tctx, topLevelNode); err != nil {
				return nil, err
			}
		}
	}

	// Do an initial pass to translate partials and add them to the
	// translation context. This ensures that they're available for
	// subsequent reference in definition compilation.
	err := collectPartials(tctx, root)
	if err != nil {
		return nil, err
	}

	for _, topLevelNode := range root.GetChildren() {
		switch topLevelNode.GetType() {
		case dslshape.NodeTypeUseFlag:
			err := translateUseFlag(tctx, topLevelNode)
			if err != nil {
				return nil, err
			}
			continue

		case dslshape.NodeTypeCaveatDefinition:
			def, err := translateCaveatDefinition(tctx, topLevelNode)
			if err != nil {
				return nil, err
			}

			caveatDefinitions = append(caveatDefinitions, def)

			name := def.GetName()
			if !names.Add(name) {
				return nil, topLevelNode.WithSourceErrorf(name, "found name reused between multiple definitions and/or caveats: %s", name)
			}

			if _, found := tctx.compiledPartials[name]; found {
				return nil, topLevelNode.WithSourceErrorf(name, "found caveat with same name as existing partial: %s", name)
			}

			orderedDefinitions = append(orderedDefinitions, def)

		case dslshape.NodeTypeDefinition:
			logging.Trace().Msg("adding object definition")
			def, err := translateObjectDefinition(tctx, topLevelNode)
			if err != nil {
				return nil, err
			}

			objectDefinitions = append(objectDefinitions, def)

			name := def.GetName()
			if !names.Add(name) {
				return nil, topLevelNode.WithSourceErrorf(name, "found name reused between multiple definitions and/or caveats: %s", name)
			}

			if _, found := tctx.compiledPartials[name]; found {
				return nil, topLevelNode.WithSourceErrorf(name, "found definition with same name as existing partial: %s", name)
			}

			orderedDefinitions = append(orderedDefinitions, def)
		}
	}

	// Partials are translated before object definitions, so references to object
	// types inside a partial cannot be validated until every definition has been
	// translated. Validate those references now, but only for partials that are
	// never referenced by a definition: a partial that is used has its references
	// validated when it is spliced into the using definition, while an unused
	// partial would otherwise never be type-checked, allowing invalid schemas to
	// compile and surfacing errors in the wrong file (or not at all) in the LSP.
	if !tctx.skipValidate {
		// Map each defined partial to its prefixed path so we can walk
		// partial-to-partial references below.
		partialByPath := make(map[string]*dslNode)
		for _, topLevelNode := range root.GetChildren() {
			if topLevelNode.GetType() != dslshape.NodeTypePartial {
				continue
			}

			partialName, err := topLevelNode.GetString(dslshape.NodePartialPredicateName)
			if err != nil {
				continue
			}

			partialPath, err := tctx.prefixedPath(partialName)
			if err != nil {
				continue
			}

			partialByPath[partialPath] = topLevelNode
		}

		// Compute the set of partial paths reachable (directly or
		// transitively) from object definitions via ...partial references.
		// A partial that is used has its type references validated when it
		// is spliced into the using definition, so we only need to validate
		// partials that are never reached by any definition. An unused
		// partial would otherwise never be type-checked, allowing invalid
		// schemas to compile and surfacing errors in the wrong file (or not
		// at all) in the LSP.
		reachablePartials := mapz.NewSet[string]()
		var stack []string
		for _, topLevelNode := range root.GetChildren() {
			if topLevelNode.GetType() != dslshape.NodeTypeDefinition {
				continue
			}

			for _, child := range topLevelNode.GetChildren() {
				if child.GetType() != dslshape.NodeTypePartialReference {
					continue
				}

				name, err := child.GetString(dslshape.NodePartialReferencePredicateName)
				if err != nil {
					continue
				}

				path, err := tctx.prefixedPath(name)
				if err != nil {
					continue
				}

				if reachablePartials.Add(path) {
					stack = append(stack, path)
				}
			}
		}

		for len(stack) > 0 {
			path := stack[len(stack)-1]
			stack = stack[:len(stack)-1]

			partialNode, ok := partialByPath[path]
			if !ok {
				continue
			}

			for _, child := range partialNode.GetChildren() {
				if child.GetType() != dslshape.NodeTypePartialReference {
					continue
				}

				name, err := child.GetString(dslshape.NodePartialReferencePredicateName)
				if err != nil {
					continue
				}

				refPath, err := tctx.prefixedPath(name)
				if err != nil {
					continue
				}

				if reachablePartials.Add(refPath) {
					stack = append(stack, refPath)
				}
			}
		}

		definedDefs := make(map[string]*mapz.Set[string], len(objectDefinitions))
		for _, def := range objectDefinitions {
			rels := mapz.NewSet[string]()
			for _, rel := range def.GetRelation() {
				rels.Add(rel.GetName())
			}
			definedDefs[def.GetName()] = rels
		}

		definedCaveats := mapz.NewSet[string]()
		for _, caveatDef := range caveatDefinitions {
			definedCaveats.Add(caveatDef.GetName())
		}

		for _, topLevelNode := range root.GetChildren() {
			if topLevelNode.GetType() != dslshape.NodeTypePartial {
				continue
			}

			partialName, err := topLevelNode.GetString(dslshape.NodePartialPredicateName)
			if err != nil {
				continue
			}

			partialPath, err := tctx.prefixedPath(partialName)
			if err != nil {
				continue
			}

			if reachablePartials.Has(partialPath) {
				continue
			}

			if _, ok := tctx.compiledPartials[partialPath]; !ok {
				continue
			}

			if err := validatePartialTypeRefs(tctx, topLevelNode, definedDefs, definedCaveats); err != nil {
				return nil, err
			}
		}
	}

	// Strip the type annotation metadata if typechecking isn't enabled.
	if !tctx.enabledFlags.Has("typechecking") {
		for _, def := range objectDefinitions {
			for _, rel := range def.GetRelation() {
				err := namespace.SetTypeAnnotations(rel, nil)
				if err != nil {
					return nil, err
				}
			}
		}
	}

	return &CompiledSchema{
		CaveatDefinitions:  caveatDefinitions,
		ObjectDefinitions:  objectDefinitions,
		OrderedDefinitions: orderedDefinitions,
		rootNode:           root,
		mapper:             tctx.mapper,
	}, nil
}

// validatePartialTypeRefs checks that every type reference inside an unused
// partial has no duplicates and resolves to defined object definitions,
// relations/permissions, and caveats. Because partials are translated before
// object definitions, this cannot be done while collecting partials, and is
// done here instead so that the partial's own source location is reported when
// a reference is invalid (matching loadCompiled's behavior for used partials).
func validatePartialTypeRefs(tctx *translationContext, partialNode *dslNode, definedDefs map[string]*mapz.Set[string], definedCaveats *mapz.Set[string]) error {
	var typeNodes []*dslNode
	for _, child := range partialNode.GetChildren() {
		if child.GetType() == dslshape.NodeTypeRelation || child.GetType() == dslshape.NodeTypePermission {
			typeNodes = append(typeNodes, child)
		}
	}

	for _, typeNode := range typeNodes {
		relationName, _ := typeNode.GetString(dslshape.NodePredicateName)
		encountered := mapz.NewSet[string]()
		for _, allowedTypesNode := range typeNode.List(dslshape.NodeRelationPredicateAllowedTypes) {
			switch allowedTypesNode.GetType() {
			case dslshape.NodeTypeSpecificTypeReference:
				if err := validatePartialTypeRef(tctx, allowedTypesNode, definedDefs, definedCaveats, encountered, relationName); err != nil {
					return err
				}
			case dslshape.NodeTypeTypeReference:
				for _, typeRef := range allowedTypesNode.List(dslshape.NodeTypeReferencePredicateType) {
					if typeRef.GetType() != dslshape.NodeTypeSpecificTypeReference {
						continue
					}
					if err := validatePartialTypeRef(tctx, typeRef, definedDefs, definedCaveats, encountered, relationName); err != nil {
						return err
					}
				}
			}
		}
	}

	return nil
}

func sourceForAllowedRelation(allowedRel *core.AllowedRelation) string {
	caveatAndTraits := ""
	hasCaveat := allowedRel.GetRequiredCaveat() != nil
	hasExpiration := allowedRel.GetRequiredExpiration() != nil
	if hasCaveat || hasExpiration {
		caveatAndTraits = " with "
		if hasCaveat {
			caveatAndTraits += allowedRel.GetRequiredCaveat().GetCaveatName()
		}
		if hasCaveat && hasExpiration {
			caveatAndTraits += " and "
		}
		if hasExpiration {
			caveatAndTraits += "expiration"
		}
	}

	if allowedRel.GetPublicWildcard() != nil {
		return allowedRel.GetNamespace() + ":*" + caveatAndTraits
	}
	if rel := allowedRel.GetRelation(); rel != Ellipsis {
		return allowedRel.GetNamespace() + "#" + rel + caveatAndTraits
	}
	return allowedRel.GetNamespace() + caveatAndTraits
}

// validatePartialTypeRef checks that a single type reference inside an unused
// partial is not duplicated and resolves to a defined object definition,
// relation/permission (when specified), and caveat (when specified).
func validatePartialTypeRef(
	tctx *translationContext,
	typeRef *dslNode,
	definedDefs map[string]*mapz.Set[string],
	definedCaveats *mapz.Set[string],
	encountered *mapz.Set[string],
	relationName string,
) error {
	allowedRel, err := translateSpecificTypeReference(tctx, typeRef)
	if err != nil {
		return typeRef.Errorf("%w", err)
	}

	source := sourceForAllowedRelation(allowedRel)
	if !encountered.Add(source) {
		return typeRef.Errorf("duplicate allowed relation `%s` on relation `%s`", source, relationName)
	}

	ns := allowedRel.GetNamespace()
	rels, ok := definedDefs[ns]
	if !ok {
		return typeRef.Errorf("could not lookup definition `%s` for relation `%s`: object definition `%s` not found",
			ns, relationName, ns)
	}

	if allowedRel.GetPublicWildcard() == nil && allowedRel.GetRelation() != Ellipsis {
		if !rels.Has(allowedRel.GetRelation()) {
			return typeRef.Errorf("relation/permission `%s` not found under definition `%s`",
				allowedRel.GetRelation(), ns)
		}
	}

	if allowedRel.GetRequiredCaveat() != nil {
		caveatName := allowedRel.GetRequiredCaveat().GetCaveatName()
		if !definedCaveats.Has(caveatName) {
			return typeRef.Errorf("could not lookup caveat `%s` for relation `%s`: caveat `%s` not found",
				caveatName, relationName, caveatName)
		}
	}

	return nil
}

func translateCaveatDefinition(tctx *translationContext, defNode *dslNode) (*core.CaveatDefinition, error) {
	definitionName, err := defNode.GetString(dslshape.NodeCaveatDefinitionPredicateName)
	if err != nil {
		return nil, defNode.WithSourceErrorf(definitionName, "invalid definition name: %w", err)
	}

	// parameters
	paramNodes := defNode.List(dslshape.NodeCaveatDefinitionPredicateParameters)
	if len(paramNodes) == 0 {
		return nil, defNode.WithSourceErrorf(definitionName, "caveat `%s` must have at least one parameter defined", definitionName)
	}

	// NOTE: the environment must be constructed per caveat definition, as each
	// caveat has its own, isolated set of parameters.
	env := caveats.NewEnvironmentWithTypeSet(tctx.caveatTypeSet)
	parameters := make(map[string]caveattypes.VariableType, len(paramNodes))
	for _, paramNode := range paramNodes {
		paramName, err := paramNode.GetString(dslshape.NodeCaveatParameterPredicateName)
		if err != nil {
			return nil, paramNode.WithSourceErrorf(paramName, "invalid parameter name: %w", err)
		}

		if _, ok := parameters[paramName]; ok {
			return nil, paramNode.WithSourceErrorf(paramName, "duplicate parameter `%s` defined on caveat `%s`", paramName, definitionName)
		}

		typeRefNode, err := paramNode.Lookup(dslshape.NodeCaveatParameterPredicateType)
		if err != nil {
			return nil, paramNode.WithSourceErrorf(paramName, "invalid type for parameter: %w", err)
		}

		translatedType, err := translateCaveatTypeReference(tctx, typeRefNode)
		if err != nil {
			return nil, paramNode.WithSourceErrorf(paramName, "invalid type for caveat parameter `%s` on caveat `%s`: %w", paramName, definitionName, err)
		}

		parameters[paramName] = *translatedType
		err = env.AddVariable(paramName, *translatedType)
		if err != nil {
			return nil, paramNode.WithSourceErrorf(paramName, "invalid type for caveat parameter `%s` on caveat `%s`: %w", paramName, definitionName, err)
		}
	}

	caveatPath, err := tctx.prefixedPath(definitionName)
	if err != nil {
		return nil, defNode.Errorf("%w", err)
	}

	// caveat expression.
	expressionStringNode, err := defNode.Lookup(dslshape.NodeCaveatDefinitionPredicateExpession)
	if err != nil {
		return nil, defNode.WithSourceErrorf(definitionName, "invalid expression: %w", err)
	}

	expressionString, err := expressionStringNode.GetString(dslshape.NodeCaveatExpressionPredicateExpression)
	if err != nil {
		return nil, defNode.WithSourceErrorf(expressionString, "invalid expression: %w", err)
	}

	rnge, err := expressionStringNode.Range(tctx.mapper)
	if err != nil {
		return nil, defNode.WithSourceErrorf(expressionString, "invalid expression: %w", err)
	}

	source, err := caveats.NewSource(expressionString, caveatPath)
	if err != nil {
		return nil, defNode.WithSourceErrorf(expressionString, "invalid expression: %w", err)
	}

	compiled, err := caveats.CompileCaveatWithSource(env, caveatPath, source, rnge.Start())
	if err != nil {
		return nil, expressionStringNode.WithSourceErrorf(expressionString, "invalid expression for caveat `%s`: %w", definitionName, err)
	}

	def, err := namespace.CompiledCaveatDefinition(env, caveatPath, compiled)
	if err != nil {
		return nil, err
	}

	def.Metadata = addComments(def.Metadata, defNode)
	def.SourcePosition = getSourcePosition(defNode, tctx.mapper)
	return def, nil
}

func translateCaveatTypeReference(tctx *translationContext, typeRefNode *dslNode) (*caveattypes.VariableType, error) {
	typeName, err := typeRefNode.GetString(dslshape.NodeCaveatTypeReferencePredicateType)
	if err != nil {
		return nil, typeRefNode.WithSourceErrorf(typeName, "invalid type name: %w", err)
	}

	childTypeNodes := typeRefNode.List(dslshape.NodeCaveatTypeReferencePredicateChildTypes)
	childTypes := make([]caveattypes.VariableType, 0, len(childTypeNodes))
	for _, childTypeNode := range childTypeNodes {
		translated, err := translateCaveatTypeReference(tctx, childTypeNode)
		if err != nil {
			return nil, err
		}
		childTypes = append(childTypes, *translated)
	}

	constructedType, err := tctx.caveatTypeSet.BuildType(typeName, childTypes)
	if err != nil {
		return nil, typeRefNode.WithSourceErrorf(typeName, "%w", err)
	}

	return constructedType, nil
}

func translateObjectDefinition(tctx *translationContext, defNode *dslNode) (*core.NamespaceDefinition, error) {
	definitionName, err := defNode.GetString(dslshape.NodeDefinitionPredicateName)
	if err != nil {
		return nil, defNode.WithSourceErrorf(definitionName, "invalid definition name: %w", err)
	}

	errorOnMissingReference := true
	relationsAndPermissions, _, err := translateRelationsAndPermissions(tctx, defNode, errorOnMissingReference)
	if err != nil {
		return nil, err
	}

	nspath, err := tctx.prefixedPath(definitionName)
	if err != nil {
		return nil, defNode.Errorf("%w", err)
	}

	if len(relationsAndPermissions) == 0 {
		ns := namespace.Namespace(nspath)
		ns.Metadata = addComments(ns.Metadata, defNode)
		ns.SourcePosition = getSourcePosition(defNode, tctx.mapper)

		if !tctx.skipValidate {
			if err = protovalidate.Validate(ns); err != nil {
				return nil, defNode.Errorf("error in object definition %s: %w", nspath, err)
			}
		}

		return ns, nil
	}

	ns := namespace.Namespace(nspath, relationsAndPermissions...)
	ns.Metadata = addComments(ns.Metadata, defNode)
	ns.SourcePosition = getSourcePosition(defNode, tctx.mapper)

	if !tctx.skipValidate {
		if err := protovalidate.Validate(ns); err != nil {
			return nil, defNode.Errorf("error in object definition %s: %w", nspath, err)
		}
	}

	return ns, nil
}

// NOTE: This function behaves differently based on an errorOnMissingReference flag.
// A value of true treats that as an error state, since all partials should be resolved when translating definitions,
// where the false value returns the name of the partial for collection for future processing
// when translating partials.
func translateRelationsAndPermissions(tctx *translationContext, astNode *dslNode, errorOnMissingReference bool) ([]*core.Relation, string, error) {
	relationsAndPermissions := []*core.Relation{}
	for _, definitionChildNode := range astNode.GetChildren() {
		if definitionChildNode.GetType() == dslshape.NodeTypeComment {
			continue
		}

		if definitionChildNode.GetType() == dslshape.NodeTypePartialReference {
			partialContents, unresolvedPartial, err := translatePartialReference(tctx, definitionChildNode, errorOnMissingReference)
			if err != nil {
				return nil, "", err
			}
			if unresolvedPartial != "" {
				return nil, unresolvedPartial, nil
			}
			relationsAndPermissions = append(relationsAndPermissions, partialContents...)
			continue
		}

		relationOrPermission, err := translateRelationOrPermission(tctx, definitionChildNode)
		if err != nil {
			return nil, "", err
		}

		relationsAndPermissions = append(relationsAndPermissions, relationOrPermission)
	}
	return relationsAndPermissions, "", nil
}

func getSourcePosition(dslNode *dslNode, mapper input.PositionMapper) *core.SourcePosition {
	if !dslNode.Has(dslshape.NodePredicateStartRune) {
		return nil
	}

	sourceRange, err := dslNode.Range(mapper)
	if err != nil {
		return nil
	}

	line, col, err := sourceRange.Start().LineAndColumn()
	if err != nil {
		return nil
	}

	uintLine := spiceerrors.MustSafecast[uint64](line)
	uintCol := spiceerrors.MustSafecast[uint64](col)

	return &core.SourcePosition{
		ZeroIndexedLineNumber:     uintLine,
		ZeroIndexedColumnPosition: uintCol,
	}
}

func addComments(mdmsg *core.Metadata, dslNode *dslNode) *core.Metadata {
	for _, child := range dslNode.GetChildren() {
		if child.GetType() == dslshape.NodeTypeComment {
			value, err := child.GetString(dslshape.NodeCommentPredicateValue)
			if err == nil {
				mdmsg, _ = namespace.AddComment(mdmsg, normalizeComment(value))
			}
		}
	}
	return mdmsg
}

func normalizeComment(value string) string {
	var lines []string
	scanner := bufio.NewScanner(strings.NewReader(value))
	for scanner.Scan() {
		trimmed := strings.TrimSpace(scanner.Text())
		lines = append(lines, trimmed)
	}
	return strings.Join(lines, "\n")
}

func translateRelationOrPermission(tctx *translationContext, relOrPermNode *dslNode) (*core.Relation, error) {
	switch relOrPermNode.GetType() {
	case dslshape.NodeTypeRelation:
		rel, err := translateRelation(tctx, relOrPermNode)
		if err != nil {
			return nil, err
		}
		rel.Metadata = addComments(rel.Metadata, relOrPermNode)
		rel.SourcePosition = getSourcePosition(relOrPermNode, tctx.mapper)
		return rel, err

	case dslshape.NodeTypePermission:
		rel, err := translatePermission(tctx, relOrPermNode)
		if err != nil {
			return nil, err
		}
		rel.Metadata = addComments(rel.Metadata, relOrPermNode)
		rel.SourcePosition = getSourcePosition(relOrPermNode, tctx.mapper)
		return rel, err

	default:
		return nil, relOrPermNode.Errorf("unknown definition top-level node type %s", relOrPermNode.GetType())
	}
}

func translateRelation(tctx *translationContext, relationNode *dslNode) (*core.Relation, error) {
	relationName, err := relationNode.GetString(dslshape.NodePredicateName)
	if err != nil {
		return nil, relationNode.Errorf("invalid relation name: %w", err)
	}

	allowedDirectTypes := []*core.AllowedRelation{}
	for _, typeRef := range relationNode.List(dslshape.NodeRelationPredicateAllowedTypes) {
		allowedRelations, err := translateAllowedRelations(tctx, typeRef)
		if err != nil {
			return nil, err
		}

		allowedDirectTypes = append(allowedDirectTypes, allowedRelations...)
	}

	relation, err := namespace.Relation(relationName, nil, allowedDirectTypes...)
	if err != nil {
		return nil, err
	}

	if !tctx.skipValidate {
		if err := protovalidate.Validate(relation); err != nil {
			return nil, relationNode.Errorf("error in relation %s: %w", relationName, err)
		}
	}

	return relation, nil
}

func translatePermission(tctx *translationContext, permissionNode *dslNode) (*core.Relation, error) {
	permissionName, err := permissionNode.GetString(dslshape.NodePredicateName)
	if err != nil {
		return nil, permissionNode.Errorf("invalid permission name: %w", err)
	}

	// Check for optional type annotations
	var typeAnnotations []string
	typeAnnotationNode, err := permissionNode.Lookup(dslshape.NodePermissionPredicateTypeAnnotations)
	if err == nil {
		annotations, err := extractTypeAnnotations(tctx, typeAnnotationNode)
		if err != nil {
			return nil, permissionNode.Errorf("error extracting type annotations: %w", err)
		}
		typeAnnotations = annotations
	}

	expressionNode, err := permissionNode.Lookup(dslshape.NodePermissionPredicateComputeExpression)
	if err != nil {
		return nil, permissionNode.Errorf("invalid permission expression: %w", err)
	}

	rewrite, err := translateExpression(tctx, expressionNode)
	if err != nil {
		return nil, err
	}

	permission, err := namespace.Relation(permissionName, rewrite)
	if err != nil {
		return nil, err
	}

	// Store type annotations in metadata
	if len(typeAnnotations) > 0 {
		err = namespace.SetTypeAnnotations(permission, typeAnnotations)
		if err != nil {
			return nil, permissionNode.Errorf("error adding type annotations to metadata: %w", err)
		}
	}

	if !tctx.skipValidate {
		if err := protovalidate.Validate(permission); err != nil {
			return nil, permissionNode.Errorf("error in permission %s: %w", permissionName, err)
		}
	}

	return permission, nil
}

// extractTypeAnnotations is a helper function to return the identifiers under the type annotation
// node, normalized with the object type prefix in the same manner as relation type references.
// When typechecking is not enabled, the annotations are returned as-is, since they are stripped
// from the compiled schema.
func extractTypeAnnotations(tctx *translationContext, typeAnnotationNode *dslNode) ([]string, error) {
	children := typeAnnotationNode.List(dslshape.NodeTypeAnnotationPredicateTypes)

	annotations := make([]string, 0, len(children))

	for _, child := range children {
		typeName, err := child.GetString(dslshape.NodeIdentiferPredicateValue)
		if err != nil {
			return nil, err
		}

		if tctx.enabledFlags.Has("typechecking") {
			typeName, err = tctx.prefixedPath(typeName)
			if err != nil {
				return nil, err
			}
		}

		annotations = append(annotations, typeName)
	}

	return annotations, nil
}

func translateBinary(tctx *translationContext, expressionNode *dslNode) (*core.SetOperation_Child, *core.SetOperation_Child, error) {
	leftChild, err := expressionNode.Lookup(dslshape.NodeExpressionPredicateLeftExpr)
	if err != nil {
		return nil, nil, err
	}

	rightChild, err := expressionNode.Lookup(dslshape.NodeExpressionPredicateRightExpr)
	if err != nil {
		return nil, nil, err
	}

	leftOperation, err := translateExpressionOperation(tctx, leftChild)
	if err != nil {
		return nil, nil, err
	}

	rightOperation, err := translateExpressionOperation(tctx, rightChild)
	if err != nil {
		return nil, nil, err
	}

	return leftOperation, rightOperation, nil
}

func translateExpression(tctx *translationContext, expressionNode *dslNode) (*core.UsersetRewrite, error) {
	translated, err := translateExpressionDirect(tctx, expressionNode)
	if err != nil {
		return translated, err
	}

	translated.SourcePosition = getSourcePosition(expressionNode, tctx.mapper)
	return translated, nil
}

func collapseOps(op *core.SetOperation_Child, handler func(rewrite *core.UsersetRewrite) *core.SetOperation) []*core.SetOperation_Child {
	if op.GetUsersetRewrite() == nil {
		return []*core.SetOperation_Child{op}
	}

	usersetRewrite := op.GetUsersetRewrite()
	operation := handler(usersetRewrite)
	if operation == nil {
		return []*core.SetOperation_Child{op}
	}

	collapsed := make([]*core.SetOperation_Child, 0, len(operation.Child))
	for _, child := range operation.Child {
		collapsed = append(collapsed, collapseOps(child, handler)...)
	}
	return collapsed
}

func translateExpressionDirect(tctx *translationContext, expressionNode *dslNode) (*core.UsersetRewrite, error) {
	// For union and intersection, we collapse a tree of binary operations into a flat list containing child
	// operations of the *same* type.
	translate := func(
		builder func(firstChild *core.SetOperation_Child, rest ...*core.SetOperation_Child) *core.UsersetRewrite,
		lookup func(rewrite *core.UsersetRewrite) *core.SetOperation,
	) (*core.UsersetRewrite, error) {
		leftOperation, rightOperation, err := translateBinary(tctx, expressionNode)
		if err != nil {
			return nil, err
		}
		var ops []*core.SetOperation_Child //nolint: prealloc  // we can't know how long `ops` should be ahead of time
		ops = append(ops, collapseOps(leftOperation, lookup)...)
		ops = append(ops, collapseOps(rightOperation, lookup)...)
		return builder(ops[0], ops[1:]...), nil
	}

	switch expressionNode.GetType() {
	case dslshape.NodeTypeUnionExpression:
		return translate(namespace.Union, func(rewrite *core.UsersetRewrite) *core.SetOperation {
			return rewrite.GetUnion()
		})

	case dslshape.NodeTypeIntersectExpression:
		return translate(namespace.Intersection, func(rewrite *core.UsersetRewrite) *core.SetOperation {
			return rewrite.GetIntersection()
		})

	case dslshape.NodeTypeExclusionExpression:
		// Order matters for exclusions, so do not perform the optimization.
		leftOperation, rightOperation, err := translateBinary(tctx, expressionNode)
		if err != nil {
			return nil, err
		}
		return namespace.Exclusion(leftOperation, rightOperation), nil

	default:
		op, err := translateExpressionOperation(tctx, expressionNode)
		if err != nil {
			return nil, err
		}

		return namespace.Union(op), nil
	}
}

func translateExpressionOperation(tctx *translationContext, expressionOpNode *dslNode) (*core.SetOperation_Child, error) {
	translated, err := translateExpressionOperationDirect(tctx, expressionOpNode)
	if err != nil {
		return translated, err
	}

	translated.SourcePosition = getSourcePosition(expressionOpNode, tctx.mapper)
	return translated, nil
}

func translateExpressionOperationDirect(tctx *translationContext, expressionOpNode *dslNode) (*core.SetOperation_Child, error) {
	switch expressionOpNode.GetType() {
	case dslshape.NodeTypeIdentifier:
		referencedRelationName, err := expressionOpNode.GetString(dslshape.NodeIdentiferPredicateValue)
		if err != nil {
			return nil, err
		}

		return namespace.ComputedUserset(referencedRelationName), nil

	case dslshape.NodeTypeNilExpression:
		return namespace.Nil(), nil

	case dslshape.NodeTypeSelfExpression:
		return namespace.Self(), nil

	case dslshape.NodeTypeArrowExpression:
		leftChild, err := expressionOpNode.Lookup(dslshape.NodeExpressionPredicateLeftExpr)
		if err != nil {
			return nil, err
		}

		rightChild, err := expressionOpNode.Lookup(dslshape.NodeExpressionPredicateRightExpr)
		if err != nil {
			return nil, err
		}

		if leftChild.GetType() != dslshape.NodeTypeIdentifier {
			return nil, leftChild.Errorf("Nested arrows not yet supported")
		}

		tuplesetRelation, err := leftChild.GetString(dslshape.NodeIdentiferPredicateValue)
		if err != nil {
			return nil, err
		}

		usersetRelation, err := rightChild.GetString(dslshape.NodeIdentiferPredicateValue)
		if err != nil {
			return nil, err
		}

		if expressionOpNode.Has(dslshape.NodeArrowExpressionFunctionName) {
			functionName, err := expressionOpNode.GetString(dslshape.NodeArrowExpressionFunctionName)
			if err != nil {
				return nil, err
			}

			return namespace.FunctionedTupleToUserset(tuplesetRelation, functionName, usersetRelation)
		}

		return namespace.TupleToUserset(tuplesetRelation, usersetRelation), nil

	case dslshape.NodeTypeUnionExpression:
		fallthrough

	case dslshape.NodeTypeIntersectExpression:
		fallthrough

	case dslshape.NodeTypeExclusionExpression:
		rewrite, err := translateExpression(tctx, expressionOpNode)
		if err != nil {
			return nil, err
		}
		return namespace.Rewrite(rewrite), nil

	default:
		return nil, expressionOpNode.Errorf("unknown expression node type %s", expressionOpNode.GetType())
	}
}

func translateAllowedRelations(tctx *translationContext, typeRefNode *dslNode) ([]*core.AllowedRelation, error) {
	switch typeRefNode.GetType() {
	case dslshape.NodeTypeTypeReference:
		references := []*core.AllowedRelation{}
		for _, subRefNode := range typeRefNode.List(dslshape.NodeTypeReferencePredicateType) {
			subReferences, err := translateAllowedRelations(tctx, subRefNode)
			if err != nil {
				return []*core.AllowedRelation{}, err
			}

			references = append(references, subReferences...)
		}
		return references, nil

	case dslshape.NodeTypeSpecificTypeReference:
		ref, err := translateSpecificTypeReference(tctx, typeRefNode)
		if err != nil {
			return []*core.AllowedRelation{}, err
		}
		return []*core.AllowedRelation{ref}, nil

	default:
		return nil, typeRefNode.Errorf("unknown type ref node type %s", typeRefNode.GetType())
	}
}

func translateSpecificTypeReference(tctx *translationContext, typeRefNode *dslNode) (*core.AllowedRelation, error) {
	typePath, err := typeRefNode.GetString(dslshape.NodeSpecificReferencePredicateType)
	if err != nil {
		return nil, typeRefNode.Errorf("invalid type name: %w", err)
	}

	nspath, err := tctx.prefixedPath(typePath)
	if err != nil {
		return nil, typeRefNode.Errorf("%w", err)
	}

	relationName := Ellipsis
	if typeRefNode.Has(dslshape.NodeSpecificReferencePredicateRelation) {
		relationName, err = typeRefNode.GetString(dslshape.NodeSpecificReferencePredicateRelation)
		if err != nil {
			return nil, typeRefNode.Errorf("invalid type relation: %w", err)
		}
	}
	ref := &core.AllowedRelation{
		Namespace: nspath,
		RelationOrWildcard: &core.AllowedRelation_Relation{
			Relation: relationName,
		},
	}

	if typeRefNode.Has(dslshape.NodeSpecificReferencePredicateWildcard) {
		ref.RelationOrWildcard = &core.AllowedRelation_PublicWildcard_{
			PublicWildcard: &core.AllowedRelation_PublicWildcard{},
		}
	}

	// Add the caveat(s), if any.
	err = addWithCaveats(tctx, typeRefNode, ref)
	if err != nil {
		return nil, typeRefNode.Errorf("invalid caveat: %w", err)
	}

	// Add the expiration trait, if any.
	err = addWithExpiration(tctx, typeRefNode, ref)
	if err != nil {
		return nil, typeRefNode.Errorf("invalid expiration: %w", err)
	}

	if !tctx.skipValidate {
		if err := protovalidate.Validate(ref); err != nil {
			return nil, typeRefNode.Errorf("invalid type relation: %w", err)
		}
	}

	ref.SourcePosition = getSourcePosition(typeRefNode, tctx.mapper)
	return ref, nil
}

func addWithExpiration(tctx *translationContext, typeRefNode *dslNode, ref *core.AllowedRelation) error {
	if traitNode, err := typeRefNode.Lookup(dslshape.NodeSpecificReferencePredicateTrait); err == nil {
		traitName, err := traitNode.GetString(dslshape.NodeTraitPredicateTrait)
		if err != nil {
			return err
		}

		if traitName != "expiration" {
			return fmt.Errorf("invalid trait: %s", traitName)
		}

		if !tctx.allowedFlags.Has("expiration") {
			return errors.New("expiration trait is not allowed")
		}

		ref.RequiredExpiration = &core.ExpirationTrait{}
	}
	return nil
}

func addWithCaveats(tctx *translationContext, typeRefNode *dslNode, ref *core.AllowedRelation) error {
	caveats := typeRefNode.List(dslshape.NodeSpecificReferencePredicateCaveat)
	if len(caveats) == 0 {
		return nil
	}

	if len(caveats) != 1 {
		return errors.New("only one caveat is currently allowed per type reference")
	}

	name, err := caveats[0].GetString(dslshape.NodeCaveatPredicateCaveat)
	if err != nil {
		return err
	}

	nspath, err := tctx.prefixedPath(name)
	if err != nil {
		return err
	}

	ref.RequiredCaveat = &core.AllowedCaveat{
		CaveatName: nspath,
	}
	return nil
}

type importResolutionContext struct {
	sourceFS     fs.FS
	sourcePrefix string
	mapper       input.PositionMapper
}

func newImportResolutionContext(fs fs.FS, mapper input.PositionMapper, sourcePrefix string) (*importResolutionContext, error) {
	if fs == nil {
		return nil, errors.New("import resolution context requires a non-nil filesystem")
	}
	if mapper == nil {
		return nil, errors.New("import resolution context requires a non-nil position mapper")
	}

	return &importResolutionContext{
		sourceFS:     fs,
		sourcePrefix: sourcePrefix,
		mapper:       mapper,
	}, nil
}

// translateImports takes a parsed schema and recursively translates import syntax and replaces
// import nodes with parsed nodes from the target files
func (itctx *importResolutionContext) translateImports(root *dslNode, locallyVisitedFiles, globallyVisitedFiles *mapz.Set[string]) error {
	// The set of files that we've visited on a particular leg of the recursion.
	// This allows for detection of circular imports.
	// NOTE: This depends on an assumption that a depth-first search will always
	// find a cycle, even if we're otherwise marking globally visited nodes.
	if locallyVisitedFiles == nil {
		locallyVisitedFiles = mapz.NewSet[string]()
	}
	// The global set of files we've visited in the import process.
	// If these collide we short circuit, preventing duplicate imports.
	if globallyVisitedFiles == nil {
		globallyVisitedFiles = mapz.NewSet[string]()
	}

	// We create a new list so that we can maintain the order
	// of imported nodes
	importedDefinitionNodes := list.New()

	for _, topLevelNode := range root.GetChildren() {
		// Process import nodes; ignore the others
		if topLevelNode.GetType() == dslshape.NodeTypeImport {
			// Do the handling of recursive imports etc here
			importPath, err := topLevelNode.GetString(dslshape.NodeImportPredicatePath)
			if err != nil {
				return err
			}

			if err := validateFilepath(importPath, topLevelNode, itctx.mapper); err != nil {
				return err
			}
			if itctx.sourceFS == nil {
				return errors.New("import statement found but no source filesystem was configured for compilation")
			}
			filePath := path.Join(itctx.sourcePrefix, importPath)

			newSourcePrefix := path.Dir(filePath)

			currentLocallyVisitedFiles := locallyVisitedFiles.Copy()

			if ok := currentLocallyVisitedFiles.Add(filePath); !ok {
				errMsg := fmt.Errorf("circular import detected: %s has been visited on this branch", filePath)
				return toContextError(errMsg.Error(), filePath, topLevelNode, itctx.mapper)
			}

			if ok := globallyVisitedFiles.Add(filePath); !ok {
				// If the file has already been visited, we short-circuit the import process
				// by not reading the schema file in and compiling a schema with an empty string.
				// This prevents duplicate definitions from ending up in the output, as well
				// as preventing circular imports.
				logging.Debug().Str("filepath", filePath).Msg("file has already been visited in another part of the walk")
				continue
			}

			// Do the actual import here
			// This is a new node provided by the translateImport
			parsedImportRoot, importedContent, err := importFile(itctx.sourceFS, filePath, topLevelNode, itctx.mapper)
			if err != nil {
				return err
			}

			// Register the imported file so position mapping works correctly for cross-file references.
			itctx.mapper.RegisterImportedFile(input.Source(filePath), importedContent)

			// We recurse on that node to resolve any further imports
			irc, err := newImportResolutionContext(itctx.sourceFS, itctx.mapper, newSourcePrefix)
			if err != nil {
				return err
			}
			err = irc.translateImports(parsedImportRoot, currentLocallyVisitedFiles, globallyVisitedFiles)
			if err != nil {
				return err
			}

			// And then append the definition to the list of definitions to be added
			for _, importedNode := range parsedImportRoot.GetChildren() {
				if importedNode.GetType() != dslshape.NodeTypeImport {
					importedDefinitionNodes.PushBack(importedNode)
				}
			}
		}
	}

	// finally, take the list of definitions to add and prepend them
	// (effectively hoists definitions)
	root.ConnectAndHoistMany(dslshape.NodePredicateChild, importedDefinitionNodes)

	return nil
}

func collectPartials(tctx *translationContext, rootNode *dslNode) error {
	for _, topLevelNode := range rootNode.GetChildren() {
		if topLevelNode.GetType() == dslshape.NodeTypePartial {
			err := translatePartial(tctx, topLevelNode)
			if err != nil {
				return err
			}
		}
	}
	if tctx.unresolvedPartials.Len() != 0 {
		return fmt.Errorf("could not resolve partials: [%s]. this may indicate a circular reference", strings.Join(tctx.unresolvedPartials.Keys(), ", "))
	}
	return nil
}

// This function modifies the translation context, so we don't need to return anything from it.
func translatePartial(tctx *translationContext, partialNode *dslNode) error {
	partialName, err := partialNode.GetString(dslshape.NodePartialPredicateName)
	if err != nil {
		return err
	}
	// Use the prefixed path to align with namespace and definition compilation
	partialPath, err := tctx.prefixedPath(partialName)
	if err != nil {
		return err
	}
	// This needs to return the unresolved name.
	errorOnMissingReference := false
	relationsAndPermissions, unresolvedPartial, err := translateRelationsAndPermissions(tctx, partialNode, errorOnMissingReference)
	if err != nil {
		return err
	}
	if unresolvedPartial != "" {
		tctx.unresolvedPartials.Add(unresolvedPartial, partialNode)
		return nil
	}

	tctx.compiledPartials[partialPath] = relationsAndPermissions

	// Since we've successfully compiled a partial, check the unresolved partials to see if any other partial was
	// waiting on this partial
	// NOTE: we're making an assumption here that a partial can't end up back in the same
	// list of unresolved partials - if it hangs again in a different spot, it will end up in a different
	// list of unresolved partials.
	waitingPartials, _ := tctx.unresolvedPartials.Get(partialPath)
	for _, waitingPartialNode := range waitingPartials {
		err := translatePartial(tctx, waitingPartialNode)
		if err != nil {
			return err
		}
	}
	// Clear out this partial's key from the unresolved partials if it's not already empty.
	tctx.unresolvedPartials.RemoveKey(partialPath)
	return nil
}

// NOTE: we treat partial references in definitions and partials differently because a missing partial
// reference in definition compilation is an error state, where a missing partial reference in a
// partial definition is an indeterminate state.
func translatePartialReference(tctx *translationContext, partialReferenceNode *dslNode, errorOnMissingReference bool) ([]*core.Relation, string, error) {
	name, err := partialReferenceNode.GetString(dslshape.NodePartialReferencePredicateName)
	if err != nil {
		return nil, "", err
	}
	path, err := tctx.prefixedPath(name)
	if err != nil {
		return nil, "", err
	}
	relationsAndPermissions, ok := tctx.compiledPartials[path]
	if !ok {
		if errorOnMissingReference {
			return nil, "", partialReferenceNode.Errorf("could not find partial reference with name %s", path)
		}
		// If the partial isn't present and we're not throwing an error, we return the name of the missing partial
		// This behavior supports partial collection
		return nil, path, nil
	}
	return relationsAndPermissions, "", nil
}

// Translate use node and add flag to list of enabled flags
func translateUseFlag(tctx *translationContext, useFlagNode *dslNode) error {
	flagName, err := useFlagNode.GetString(dslshape.NodeUseFlagPredicateName)
	if err != nil {
		return err
	}
	// NOTE: we're okay with multiple instances of a given `use` directive in
	// composable schemas, because each file may declare it separately
	// and that should be valid.

	// TODO: make this check the list of allowed flags. this will be required for
	// `use import` support.
	tctx.enabledFlags.Insert(flagName)
	return nil
}
