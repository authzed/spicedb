package schema

import (
	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	"github.com/authzed/spicedb/pkg/datastore/queryshape"
)

// IndexPrimaryKey is a synthetic index that represents the primary key of the relation_tuple table.
var IndexPrimaryKey = common.IndexDefinition{
	Name:       "pk_relation_tuple",
	ColumnsSQL: `PRIMARY KEY (namespace, object_id, relation, userset_namespace, userset_object_id, userset_relation)`,
	Shapes: []queryshape.Shape{
		queryshape.CheckPermissionSelectDirectSubjects,
		queryshape.CheckPermissionSelectIndirectSubjects,
		queryshape.FindResourceOfType,
		queryshape.AllSubjectsForResources,
	},
	PreferredSortOrder: options.ByResource,
}

// IndexRelationshipBySubject is an index for looking up relationships by subject.
var IndexRelationshipBySubject = common.IndexDefinition{
	Name:       "ix_relation_tuple_by_subject",
	ColumnsSQL: `relation_tuple (userset_object_id, userset_namespace, userset_relation, namespace, relation)`,
	Shapes: []queryshape.Shape{
		queryshape.MatchingResourcesForSubject,
	},
	PreferredSortOrder: options.BySubject,
}

// IndexRelationshipBySubjectRelation is an index for looking up relationships by subject type and relation.
// Used by schema delta checking.
var IndexRelationshipBySubjectRelation = common.IndexDefinition{
	Name:               "ix_relation_tuple_by_subject_relation",
	ColumnsSQL:         `relation_tuple (userset_namespace, userset_relation, namespace, relation)`,
	PreferredSortOrder: options.BySubject,
}

// IndexRelationshipWithIntegrity is an index for looking up relationships with integrity.
var IndexRelationshipWithIntegrity = common.IndexDefinition{
	Name:       "ix_relation_tuple_with_integrity",
	ColumnsSQL: `relation_tuple_with_integrity (namespace, object_id, relation, userset_namespace, userset_object_id, userset_relation) STORING (integrity_key_id, integrity_hash, timestamp, caveat_name, caveat_context)`,
	Shapes: []queryshape.Shape{
		queryshape.CheckPermissionSelectDirectSubjects,
		queryshape.CheckPermissionSelectIndirectSubjects,
	},
	PreferredSortOrder: options.ByResource,
}

var crdbAllIndexes = []common.IndexDefinition{
	IndexPrimaryKey,
	IndexRelationshipBySubject,
	IndexRelationshipBySubjectRelation,
	IndexRelationshipWithIntegrity,
}

var crdbWithoutIntegrityIndexes = []common.IndexDefinition{
	IndexPrimaryKey,
	IndexRelationshipBySubject,
	IndexRelationshipBySubjectRelation,
}

// TODO: add new indexes to integrity to match the existing ones on non-integrity.
var crdbWithIntegrityIndexes = []common.IndexDefinition{
	IndexRelationshipWithIntegrity,
}

var NoIndexingHint common.IndexingHint = nil

// IndexingHintForQueryShape returns an indexing hint for the given query shape, if any.
func IndexingHintForQueryShape(schema common.SchemaInformation, qs queryshape.Shape, optionalFilter *datastore.RelationshipsFilter) (common.IndexingHint, error) {
	if schema.IntegrityEnabled {
		// Don't force anything since we don't have the other indexes.
		return NoIndexingHint, nil
	}

	switch qs {
	case queryshape.CheckPermissionSelectDirectSubjects:
		return forcedIndex{IndexPrimaryKey}, nil

	case queryshape.CheckPermissionSelectIndirectSubjects:
		return forcedIndex{IndexPrimaryKey}, nil

	case queryshape.AllSubjectsForResources:
		return forcedIndex{IndexPrimaryKey}, nil

	case queryshape.MatchingResourcesForSubject:
		return forcedIndex{IndexRelationshipBySubject}, nil

	case queryshape.FindResourceOfType:
		return forcedIndex{IndexPrimaryKey}, nil

	case queryshape.FindResourceAndSubjectWithRelations:
		return forcedIndex{IndexRelationshipBySubjectRelation}, nil

	case queryshape.FindSubjectOfTypeAndRelation:
		return forcedIndex{IndexRelationshipBySubjectRelation}, nil

	case queryshape.FindResourceRelationForSubjectRelation:
		return forcedIndex{IndexRelationshipBySubjectRelation}, nil

	default:
		if optionalFilter != nil {
			// If we have a filter, see if there's an index for it.
			index, force, err := indexForFilter(*optionalFilter, indexesForSchema(schema))
			if err != nil {
				return nil, err
			}

			switch {
			case index == nil:
				return NoIndexingHint, nil
			case force:
				return forcedIndex{*index}, nil
			default:
				// Keep the sort order of the matching index, so that results and cursors are
				// ordered the same as when the index is forced, but let CockroachDB choose
				// the access path.
				return sortOrderHint{index.PreferredSortOrder}, nil
			}
		}

		return NoIndexingHint, nil
	}
}

// IndexForFilter returns the index to use for a given relationships filter or nil if no index is forced.
func IndexForFilter(schema common.SchemaInformation, filter datastore.RelationshipsFilter) (*common.IndexDefinition, error) {
	index, force, err := indexForFilter(filter, indexesForSchema(schema))
	if err != nil || !force {
		return nil, err
	}

	return index, nil
}

func indexesForSchema(schema common.SchemaInformation) []common.IndexDefinition {
	if schema.IntegrityEnabled {
		return crdbWithIntegrityIndexes
	}

	return crdbWithoutIntegrityIndexes
}
