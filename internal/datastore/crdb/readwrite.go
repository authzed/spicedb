package crdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	sq "github.com/Masterminds/squirrel"
	"github.com/ccoveille/go-safecast/v2"
	"github.com/jackc/pgx/v5"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/internal/datastore/crdb/schema"
	pgxcommon "github.com/authzed/spicedb/internal/datastore/postgres/common"
	"github.com/authzed/spicedb/internal/datastore/revisions"
	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/datastore/options"
	core "github.com/authzed/spicedb/pkg/proto/core/v1"
	"github.com/authzed/spicedb/pkg/spiceerrors"
	"github.com/authzed/spicedb/pkg/tuple"
)

const (
	errUnableToWriteConfig         = "unable to write namespace config: %w"
	errUnableToDeleteConfig        = "unable to delete namespace config: %w"
	errUnableToWriteRelationships  = "unable to write relationships: %w"
	errUnableToDeleteRelationships = "unable to delete relationships: %w"
	errUnableToSerializeFilter     = "unable to serialize relationship filter: %w"
)

var (
	upsertNamespaceSuffix = fmt.Sprintf(
		"ON CONFLICT (%s) DO UPDATE SET %s = excluded.%s",
		schema.ColNamespace,
		schema.ColConfig,
		schema.ColConfig,
	)
	queryWriteNamespace = psql.Insert(schema.TableNamespace).Columns(
		schema.ColNamespace,
		schema.ColConfig,
	).Suffix(upsertNamespaceSuffix)

	queryDeleteNamespace = psql.Delete(schema.TableNamespace)
)

type crdbReadWriteTXN struct {
	*crdbReader
	tx             pgx.Tx
	relCountChange int64
}

var (
	upsertTupleSuffixWithoutIntegrity = fmt.Sprintf(
		"ON CONFLICT (%s,%s,%s,%s,%s,%s) DO UPDATE SET %s = now(), %s = excluded.%s, %s = excluded.%s, %s = excluded.%s WHERE (relation_tuple.%s <> excluded.%s OR relation_tuple.%s <> excluded.%s OR relation_tuple.%s IS DISTINCT FROM excluded.%s)",
		schema.ColNamespace,
		schema.ColObjectID,
		schema.ColRelation,
		schema.ColUsersetNamespace,
		schema.ColUsersetObjectID,
		schema.ColUsersetRelation,
		schema.ColTimestamp,
		schema.ColCaveatContextName,
		schema.ColCaveatContextName,
		schema.ColCaveatContext,
		schema.ColCaveatContext,
		schema.ColExpiration,
		schema.ColExpiration,
		schema.ColCaveatContextName,
		schema.ColCaveatContextName,
		schema.ColCaveatContext,
		schema.ColCaveatContext,
		schema.ColExpiration,
		schema.ColExpiration,
	)

	upsertTupleSuffixWithIntegrity = fmt.Sprintf(
		"ON CONFLICT (%s,%s,%s,%s,%s,%s) DO UPDATE SET %s = now(), %s = excluded.%s, %s = excluded.%s, %s = excluded.%s, %s = excluded.%s, %s = excluded.%s WHERE (relation_tuple_with_integrity.%s <> excluded.%s OR relation_tuple_with_integrity.%s <> excluded.%s OR relation_tuple_with_integrity.%s IS DISTINCT FROM excluded.%s)",
		schema.ColNamespace,
		schema.ColObjectID,
		schema.ColRelation,
		schema.ColUsersetNamespace,
		schema.ColUsersetObjectID,
		schema.ColUsersetRelation,
		schema.ColTimestamp,
		schema.ColCaveatContextName,
		schema.ColCaveatContextName,
		schema.ColCaveatContext,
		schema.ColCaveatContext,
		schema.ColIntegrityKeyID,
		schema.ColIntegrityKeyID,
		schema.ColIntegrityHash,
		schema.ColIntegrityHash,
		schema.ColExpiration,
		schema.ColExpiration,
		schema.ColCaveatContextName,
		schema.ColCaveatContextName,
		schema.ColCaveatContext,
		schema.ColCaveatContext,
		schema.ColExpiration,
		schema.ColExpiration,
	)

	queryTouchTransaction = fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES ($1::text) ON CONFLICT (%s) DO UPDATE SET %s = now()",
		schema.TableTransactions,
		schema.ColTransactionKey,
		schema.ColTransactionKey,
		schema.ColTimestamp,
	)

	queryWriteCounter = psql.Insert(schema.TableRelationshipCounter).Columns(
		schema.ColCounterName,
		schema.ColCounterSerializedFilter,
		schema.ColCounterCurrentCount,
		schema.ColCounterUpdatedAt,
	)

	queryUpdateCounter = psql.Update(schema.TableRelationshipCounter)

	queryDeleteCounter = psql.Delete(schema.TableRelationshipCounter)
)

func (rwt *crdbReadWriteTXN) insertQuery() sq.InsertBuilder {
	return psql.Insert(rwt.schema.RelationshipTableName)
}

func (rwt *crdbReadWriteTXN) queryDeleteTuples(index *common.IndexDefinition) sq.DeleteBuilder {
	if index == nil {
		return psql.Delete(rwt.schema.RelationshipTableName)
	}
	return psql.Delete(rwt.schema.RelationshipTableName + "@" + index.Name)
}

func (rwt *crdbReadWriteTXN) queryWriteTuple() sq.InsertBuilder {
	if rwt.withIntegrity {
		return rwt.insertQuery().Columns(
			schema.ColNamespace,
			schema.ColObjectID,
			schema.ColRelation,
			schema.ColUsersetNamespace,
			schema.ColUsersetObjectID,
			schema.ColUsersetRelation,
			schema.ColCaveatContextName,
			schema.ColCaveatContext,
			schema.ColExpiration,
			schema.ColIntegrityKeyID,
			schema.ColIntegrityHash,
		)
	}

	return rwt.insertQuery().Columns(
		schema.ColNamespace,
		schema.ColObjectID,
		schema.ColRelation,
		schema.ColUsersetNamespace,
		schema.ColUsersetObjectID,
		schema.ColUsersetRelation,
		schema.ColCaveatContextName,
		schema.ColCaveatContext,
		schema.ColExpiration,
	)
}

func (rwt *crdbReadWriteTXN) queryTouchTuple() sq.InsertBuilder {
	if rwt.withIntegrity {
		return rwt.queryWriteTuple().Suffix(upsertTupleSuffixWithIntegrity)
	}

	return rwt.queryWriteTuple().Suffix(upsertTupleSuffixWithoutIntegrity)
}

func (rwt *crdbReadWriteTXN) RegisterCounter(ctx context.Context, name string, filter *core.RelationshipFilter) error {
	counters, err := rwt.lookupCounters(ctx, name)
	if err != nil {
		return err
	}

	if len(counters) > 0 {
		return datastore.NewCounterAlreadyRegisteredErr(name, filter)
	}

	// Add the counter to the table.
	serialized, err := filter.MarshalVT()
	if err != nil {
		return fmt.Errorf(errUnableToSerializeFilter, err)
	}

	sql, args, err := queryWriteCounter.Values(
		name,
		serialized,
		0,
		nil,
	).ToSql()
	if err != nil {
		return fmt.Errorf("unable to create counter SQL: %w", err)
	}

	_, err = rwt.tx.Exec(ctx, sql, args...)
	if err != nil {
		// If this is a constraint violation, return that the filter is already registered.
		if pgxcommon.IsConstraintFailureError(err) {
			return datastore.NewCounterAlreadyRegisteredErr(name, filter)
		}

		return fmt.Errorf("unable to register counter: %w", err)
	}

	return nil
}

func (rwt *crdbReadWriteTXN) UnregisterCounter(ctx context.Context, name string) error {
	counters, err := rwt.lookupCounters(ctx, name)
	if err != nil {
		return err
	}

	if len(counters) == 0 {
		return datastore.NewCounterNotRegisteredErr(name)
	}

	// Remove the counter from the table.
	sql, args, err := queryDeleteCounter.Where(sq.Eq{schema.ColCounterName: name}).ToSql()
	if err != nil {
		return fmt.Errorf("unable to unregister counter: %w", err)
	}

	_, err = rwt.tx.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("unable to unregister counter: %w", err)
	}

	return nil
}

func (rwt *crdbReadWriteTXN) StoreCounterValue(ctx context.Context, name string, value int, computedAtRevision datastore.Revision) error {
	counters, err := rwt.lookupCounters(ctx, name)
	if err != nil {
		return err
	}

	if len(counters) == 0 {
		return datastore.NewCounterNotRegisteredErr(name)
	}

	computedAtRevisionTimestamp, err := computedAtRevision.(revisions.HLCRevision).AsDecimal()
	if err != nil {
		return fmt.Errorf("unable to store counter value: %w", err)
	}

	// Update the counter in the table.
	sql, args, err := queryUpdateCounter.
		Set(schema.ColCounterCurrentCount, value).
		Set(schema.ColCounterUpdatedAt, computedAtRevisionTimestamp).
		Where(sq.Eq{schema.ColCounterName: name}).
		ToSql()
	if err != nil {
		return fmt.Errorf("unable to store counter value: %w", err)
	}

	_, err = rwt.tx.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("unable to store counter value: %w", err)
	}

	return nil
}

func (rwt *crdbReadWriteTXN) WriteRelationships(ctx context.Context, mutations []tuple.RelationshipUpdate) error {
	bulkWrite := rwt.queryWriteTuple()
	var bulkWriteCount int64

	bulkTouch := rwt.queryTouchTuple()
	var bulkTouchCount int64

	bulkDelete := rwt.queryDeleteTuples(nil)
	var bulkDeleteKeys []any
	var bulkDeleteCount int64

	// Process the actual updates
	for _, mutation := range mutations {
		rel := mutation.Relationship

		var caveatContext map[string]any
		var caveatName string
		if rel.OptionalCaveat != nil {
			caveatName = rel.OptionalCaveat.CaveatName
			caveatContext = rel.OptionalCaveat.Context.AsMap()
		}

		var integrityKeyID *string
		var integrityHash []byte

		if rel.OptionalIntegrity != nil {
			if !rwt.withIntegrity {
				return spiceerrors.MustBugf("attempted to write a relationship with integrity, but the datastore does not support integrity")
			}

			integrityKeyID = &rel.OptionalIntegrity.KeyId
			integrityHash = rel.OptionalIntegrity.Hash
		} else if rwt.withIntegrity {
			return spiceerrors.MustBugf("attempted to write a relationship without integrity, but the datastore requires integrity")
		}

		values := []any{
			rel.Resource.ObjectType,
			rel.Resource.ObjectID,
			rel.Resource.Relation,
			rel.Subject.ObjectType,
			rel.Subject.ObjectID,
			rel.Subject.Relation,
			caveatName,
			caveatContext,
			rel.OptionalExpiration,
		}

		if rwt.withIntegrity {
			values = append(values, integrityKeyID, integrityHash)
		}

		rwt.addOverlapKey(rel.Resource.ObjectType)
		rwt.addOverlapKey(rel.Subject.ObjectType)

		switch mutation.Operation {
		case tuple.UpdateOperationTouch:
			rwt.relCountChange++
			bulkTouch = bulkTouch.Values(values...)
			bulkTouchCount++

		case tuple.UpdateOperationCreate:
			rwt.relCountChange++
			bulkWrite = bulkWrite.Values(values...)
			bulkWriteCount++

		case tuple.UpdateOperationDelete:
			rwt.relCountChange--
			bulkDeleteKeys = append(bulkDeleteKeys,
				rel.Resource.ObjectType, rel.Resource.ObjectID, rel.Resource.Relation,
				rel.Subject.ObjectType, rel.Subject.ObjectID, rel.Subject.Relation)
			bulkDeleteCount++

		default:
			log.Ctx(ctx).Error().Msg("unknown operation type")
			return fmt.Errorf("unknown mutation operation: %v", mutation.Operation)
		}
	}

	if bulkDeleteCount > 0 {
		// One tuple IN list instead of an OR of exact-match clauses: CockroachDB plans
		// a large OR whose terms differ in both resource and subject very slowly.
		var in strings.Builder
		fmt.Fprintf(&in, "(%s, %s, %s, %s, %s, %s) IN (",
			schema.ColNamespace, schema.ColObjectID, schema.ColRelation,
			schema.ColUsersetNamespace, schema.ColUsersetObjectID, schema.ColUsersetRelation)
		for i := int64(0); i < bulkDeleteCount; i++ {
			if i > 0 {
				in.WriteString(", ")
			}
			in.WriteString("(?, ?, ?, ?, ?, ?)")
		}
		in.WriteString(")")
		bulkDelete = bulkDelete.Where(sq.Expr(in.String(), bulkDeleteKeys...))
		sql, args, err := bulkDelete.ToSql()
		if err != nil {
			return fmt.Errorf(errUnableToWriteRelationships, err)
		}

		if _, err := rwt.tx.Exec(ctx, sql, args...); err != nil {
			return fmt.Errorf(errUnableToWriteRelationships, err)
		}
	}

	bulkUpdateQueries := make([]sq.InsertBuilder, 0, 2)
	if bulkWriteCount > 0 {
		bulkUpdateQueries = append(bulkUpdateQueries, bulkWrite)
	}
	if bulkTouchCount > 0 {
		bulkUpdateQueries = append(bulkUpdateQueries, bulkTouch)
	}

	for _, updateQuery := range bulkUpdateQueries {
		sql, args, err := updateQuery.ToSql()
		if err != nil {
			return fmt.Errorf(errUnableToWriteRelationships, err)
		}

		if _, err := rwt.tx.Exec(ctx, sql, args...); err != nil {
			return fmt.Errorf(errUnableToWriteRelationships, err)
		}
	}

	return nil
}

func (rwt *crdbReadWriteTXN) DeleteRelationships(ctx context.Context, filter *v1.RelationshipFilter, opts ...options.DeleteOptionsOption) (datastore.DeleteRelationshipsResult, error) {
	delOpts := options.NewDeleteOptionsWithOptionsAndDefaults(opts...)
	if err := delOpts.ValidateCursoredDelete(); err != nil {
		return datastore.DeleteRelationshipsResult{}, err
	}

	rwt.addOverlapKey(filter.ResourceType)
	if subjectFilter := filter.OptionalSubjectFilter; subjectFilter != nil {
		rwt.addOverlapKey(subjectFilter.SubjectType)
	}

	if delOpts.IsCursoredDelete() {
		return rwt.deleteRelationshipsCursored(ctx, filter, delOpts)
	}

	// Add clauses for the ResourceFilter
	dsFilter, err := datastore.RelationshipsFilterFromPublicFilter(filter)
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, fmt.Errorf("unable to translate relationship filter: %w", err)
	}

	index, err := schema.IndexForFilter(rwt.schema, dsFilter)
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, fmt.Errorf("unable to determine index for filter: %w", err)
	}

	query := rwt.queryDeleteTuples(index)

	if filter.ResourceType != "" {
		query = query.Where(sq.Eq{schema.ColNamespace: filter.ResourceType})
	}
	if filter.OptionalResourceId != "" {
		query = query.Where(sq.Eq{schema.ColObjectID: filter.OptionalResourceId})
	}
	if filter.OptionalRelation != "" {
		query = query.Where(sq.Eq{schema.ColRelation: filter.OptionalRelation})
	}
	if filter.OptionalResourceIdPrefix != "" {
		likeClause, err := common.BuildLikePrefixClause(schema.ColObjectID, filter.OptionalResourceIdPrefix)
		if err != nil {
			return datastore.DeleteRelationshipsResult{}, fmt.Errorf("unable to build like clause: %w", err)
		}

		query = query.Where(likeClause)
	}

	// Add clauses for the SubjectFilter
	if subjectFilter := filter.OptionalSubjectFilter; subjectFilter != nil {
		query = query.Where(sq.Eq{schema.ColUsersetNamespace: subjectFilter.SubjectType})
		if subjectFilter.OptionalSubjectId != "" {
			query = query.Where(sq.Eq{schema.ColUsersetObjectID: subjectFilter.OptionalSubjectId})
		}
		if relationFilter := subjectFilter.OptionalRelation; relationFilter != nil {
			query = query.Where(sq.Eq{schema.ColUsersetRelation: cmp.Or(relationFilter.Relation, datastore.Ellipsis)})
		}
	}

	// Add the limit, if any.
	var delLimit uint64
	if delOpts.DeleteLimit != nil && *delOpts.DeleteLimit > 0 {
		delLimit = *delOpts.DeleteLimit
	}

	if delLimit > 0 {
		query = query.Limit(delLimit)
	}

	sql, args, err := query.ToSql()
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, fmt.Errorf(errUnableToDeleteRelationships, err)
	}

	modified, err := rwt.tx.Exec(ctx, sql, args...)
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, fmt.Errorf(errUnableToDeleteRelationships, err)
	}

	rwt.relCountChange -= modified.RowsAffected()
	rowsAffected, err := safecast.Convert[uint64](modified.RowsAffected())
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, spiceerrors.MustBugf("could not cast RowsAffected to uint64: %v", err)
	}

	return datastore.DeleteRelationshipsResult{
		NumDeleted:   rowsAffected,
		LimitReached: delLimit > 0 && rowsAffected == delLimit,
	}, nil
}

func (rwt *crdbReadWriteTXN) deleteRelationshipsCursored(
	ctx context.Context,
	filter *v1.RelationshipFilter,
	delOpts *options.DeleteOptions,
) (datastore.DeleteRelationshipsResult, error) {
	sql, args, _, err := buildCursoredDeleteQuery(rwt.schema, filter, delOpts)
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, err
	}

	// The statement's final form is a SELECT over the deleting CTE, so it is
	// read with Query rather than Exec. It returns at most one row: the last
	// relationship deleted, in delete order, plus the total deleted.
	rows, err := rwt.tx.Query(ctx, sql, args...)
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, fmt.Errorf(errUnableToDeleteRelationships, err)
	}
	defer rows.Close()

	var last tuple.Relationship
	var total int64
	found := false

	for rows.Next() {
		if err := rows.Scan(
			&last.Resource.ObjectType,
			&last.Resource.ObjectID,
			&last.Resource.Relation,
			&last.Subject.ObjectType,
			&last.Subject.ObjectID,
			&last.Subject.Relation,
			&total,
		); err != nil {
			return datastore.DeleteRelationshipsResult{}, fmt.Errorf(errUnableToDeleteRelationships, err)
		}
		found = true
	}

	if err := rows.Err(); err != nil {
		return datastore.DeleteRelationshipsResult{}, fmt.Errorf(errUnableToDeleteRelationships, err)
	}

	if !found {
		// Nothing matched; the filter is exhausted.
		return datastore.DeleteRelationshipsResult{}, nil
	}

	rwt.relCountChange -= total

	numDeleted, err := safecast.Convert[uint64](total)
	if err != nil {
		return datastore.DeleteRelationshipsResult{}, spiceerrors.MustBugf("could not cast deleted count to uint64: %v", err)
	}

	return datastore.DeleteRelationshipsResult{
		NumDeleted:   numDeleted,
		LimitReached: numDeleted == *delOpts.DeleteLimit,
		Cursor:       options.ToCursor(last),
	}, nil
}

func (rwt *crdbReadWriteTXN) LegacyWriteNamespaces(ctx context.Context, newConfigs ...*core.NamespaceDefinition) error {
	query := queryWriteNamespace

	for _, newConfig := range newConfigs {
		rwt.addOverlapKey(newConfig.Name)

		serialized, err := newConfig.MarshalVT()
		if err != nil {
			return fmt.Errorf(errUnableToWriteConfig, err)
		}
		query = query.Values(newConfig.Name, serialized)
	}

	writeSQL, writeArgs, err := query.ToSql()
	if err != nil {
		return fmt.Errorf(errUnableToWriteConfig, err)
	}

	if _, err := rwt.tx.Exec(ctx, writeSQL, writeArgs...); err != nil {
		return fmt.Errorf(errUnableToWriteConfig, err)
	}

	return nil
}

func (rwt *crdbReadWriteTXN) LegacyDeleteNamespaces(ctx context.Context, nsNames []string, delOption datastore.DeleteNamespacesRelationshipsOption) error {
	if len(nsNames) == 0 {
		return nil
	}

	querier := pgxcommon.QuerierFuncsFor(rwt.tx)
	// For each namespace, check they exist and collect predicates for the
	// "WHERE" clause to delete the namespaces and (if requested) associated tuples.
	nsClauses := make([]sq.Sqlizer, 0, len(nsNames))
	tplClauses := make([]sq.Sqlizer, 0, len(nsNames))
	for _, nsName := range nsNames {
		_, timestamp, err := rwt.loadNamespace(ctx, querier, nsName)
		if err != nil {
			if errors.As(err, &datastore.NamespaceNotFoundError{}) {
				return err
			}
			return fmt.Errorf(errUnableToDeleteConfig, err)
		}

		for _, nsName := range nsNames {
			nsClauses = append(nsClauses, sq.Eq{schema.ColNamespace: nsName, schema.ColTimestamp: timestamp})
			tplClauses = append(tplClauses, sq.Eq{schema.ColNamespace: nsName})
		}
	}

	delSQL, delArgs, err := queryDeleteNamespace.Where(sq.Or(nsClauses)).ToSql()
	if err != nil {
		return fmt.Errorf(errUnableToDeleteConfig, err)
	}

	_, err = rwt.tx.Exec(ctx, delSQL, delArgs...)
	if err != nil {
		return fmt.Errorf(errUnableToDeleteConfig, err)
	}

	if delOption == datastore.DeleteNamespacesAndRelationships {
		deleteTupleSQL, deleteTupleArgs, err := rwt.queryDeleteTuples(nil).Where(sq.Or(tplClauses)).ToSql()
		if err != nil {
			return fmt.Errorf(errUnableToDeleteConfig, err)
		}

		modified, err := rwt.tx.Exec(ctx, deleteTupleSQL, deleteTupleArgs...)
		if err != nil {
			return fmt.Errorf(errUnableToDeleteConfig, err)
		}

		numRowsDeleted := modified.RowsAffected()
		rwt.relCountChange -= numRowsDeleted
	}

	return nil
}

var copyCols = []string{
	schema.ColNamespace,
	schema.ColObjectID,
	schema.ColRelation,
	schema.ColUsersetNamespace,
	schema.ColUsersetObjectID,
	schema.ColUsersetRelation,
	schema.ColCaveatContextName,
	schema.ColCaveatContext,
	schema.ColExpiration,
}

var copyColsWithIntegrity = []string{
	schema.ColNamespace,
	schema.ColObjectID,
	schema.ColRelation,
	schema.ColUsersetNamespace,
	schema.ColUsersetObjectID,
	schema.ColUsersetRelation,
	schema.ColCaveatContextName,
	schema.ColCaveatContext,
	schema.ColExpiration,
	schema.ColIntegrityKeyID,
	schema.ColIntegrityHash,
	schema.ColTimestamp,
}

func (rwt *crdbReadWriteTXN) BulkLoad(ctx context.Context, iter datastore.BulkWriteRelationshipSource) (uint64, error) {
	if rwt.withIntegrity {
		return pgxcommon.BulkLoad(ctx, rwt.tx, rwt.schema.RelationshipTableName, copyColsWithIntegrity, iter)
	}

	return pgxcommon.BulkLoad(ctx, rwt.tx, rwt.schema.RelationshipTableName, copyCols, iter)
}

var _ datastore.ReadWriteTransaction = &crdbReadWriteTXN{}
