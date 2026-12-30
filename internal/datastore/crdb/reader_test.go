package crdb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	"github.com/authzed/spicedb/pkg/datastore/queryshape"
	"github.com/authzed/spicedb/pkg/tuple"
)

func TestQueryRelationshipsResourceIDWithSubjectRelationIsUnhinted(t *testing.T) {
	var sqls []string
	reader := &crdbReader{
		schema: testSchemaInfo(t),
		executor: common.QueryRelationshipsExecutor{
			Executor: func(ctx context.Context, builder common.RelationshipsQueryBuilder) (datastore.RelationshipIterator, error) {
				sql, _, err := builder.SelectSQL()
				require.NoError(t, err)
				sqls = append(sqls, sql)
				return nil, nil
			},
		},
		filterMaximumIDCount: 100,
		atSpecificRevision:   "1234567890.0000000000",
	}

	filter := datastore.RelationshipsFilter{
		OptionalResourceType: "org",
		OptionalResourceIds:  []string{"acme"},
		OptionalSubjectsSelectors: []datastore.SubjectsSelector{
			{
				OptionalSubjectType: "role",
				RelationFilter:      datastore.SubjectRelationFilter{}.WithNonEllipsisRelation("member"),
			},
		},
	}

	limit := uint64(1)
	for _, after := range []options.Cursor{nil, options.ToCursor(tuple.MustParse("org:acme#admin@role:a#member"))} {
		_, err := reader.QueryRelationships(t.Context(), filter,
			options.WithSort(options.ChooseEfficient),
			options.WithLimit(&limit),
			options.WithAfter(after),
			options.WithQueryShape(queryshape.Varying),
		)
		require.NoError(t, err)
	}

	require.Len(t, sqls, 2)
	require.NotEqual(t, sqls[0], sqls[1], "the resumed query must include the cursor")
	for _, sql := range sqls {
		require.Regexp(t, `FROM relation_tuple\s+AS OF SYSTEM TIME 1234567890\.0000000000 WHERE`, sql)
		require.NotContains(t, sql, "@")
		require.Contains(t, sql, "ORDER BY userset_object_id")
	}
}
