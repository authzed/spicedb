package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	sq "github.com/Masterminds/squirrel"

	"github.com/authzed/spicedb/internal/datastore/common"
	"github.com/authzed/spicedb/internal/datastore/revisions"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/spiceerrors"
)

var _ datastore.CreatedRelationshipsReader = (*mysqlDatastore)(nil)

// CreatedRelationshipsBaseline implements datastore.CreatedRelationshipsReader.
//
// A MySQL revision is a transaction ID, which a transaction allocates when it starts, not when
// it commits. A transaction with an ID below the head revision can therefore still be in flight,
// and its relationships would appear at that revision once it commits. To pick a revision that no
// such transaction is below, this takes the schema hash lock exclusively, which waits for every
// relationship write holding it to finish, reads the head revision, and releases the lock.
// ReadWriteTx takes the lock before allocating an ID, so no transaction checking the schema hash
// holds an ID without the lock, and every transaction that allocates one afterwards gets a later
// ID.
//
// The lock is held only to read the head revision, but taking it waits for in-flight relationship
// writes, and relationship writes that start while it waits wait behind it.
func (mds *mysqlDatastore) CreatedRelationshipsBaseline(ctx context.Context) (datastore.RevisionWithSchemaHash, error) {
	ctx, span := tracer.Start(ctx, "CreatedRelationshipsBaseline")
	defer span.End()

	// Taking the lock can time out or deadlock, which ReadWriteTx retries, so retry it likewise.
	var err error
	for i := uint8(0); i <= mds.maxRetries; i++ {
		var baseline datastore.RevisionWithSchemaHash
		baseline, err = mds.createdRelationshipsBaseline(ctx)
		if err == nil {
			return baseline, nil
		}
		if !isErrorRetryable(err) {
			return datastore.RevisionWithSchemaHash{}, err
		}
		if i < mds.maxRetries {
			common.SleepOnErr(ctx, err, i)
		}
	}
	return datastore.RevisionWithSchemaHash{}, fmt.Errorf("max retries exceeded: %w", err)
}

func (mds *mysqlDatastore) createdRelationshipsBaseline(ctx context.Context) (datastore.RevisionWithSchemaHash, error) {
	// READ COMMITTED, so that reading the head revision after taking the lock sees every
	// transaction that committed before.
	tx, err := mds.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return datastore.RevisionWithSchemaHash{}, fmt.Errorf("unable to begin transaction: %w", err)
	}
	defer common.LogOnError(ctx, tx.Rollback)

	hash, err := lockSchemaHash(ctx, tx, mds.driver.SchemaRevision(), true)
	if err != nil {
		if errors.Is(err, datastore.ErrSchemaNotFound) {
			// No schema hash, so no lock: there is no baseline.
			return datastore.RevisionWithSchemaHash{Revision: datastore.NoRevision}, nil
		}
		return datastore.RevisionWithSchemaHash{}, err
	}

	query, args, err := mds.GetLastRevision.ToSql()
	if err != nil {
		return datastore.RevisionWithSchemaHash{}, fmt.Errorf(errRevision, err)
	}
	var revision *uint64
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&revision); err != nil {
		return datastore.RevisionWithSchemaHash{}, fmt.Errorf(errRevision, err)
	}
	if revision == nil {
		return datastore.RevisionWithSchemaHash{Revision: datastore.NoRevision}, nil
	}

	return datastore.RevisionWithSchemaHash{
		Revision:   revisions.NewForTransactionID(*revision),
		SchemaHash: string(hash),
	}, nil
}

// RelationshipsCreatedAfter implements datastore.CreatedRelationshipsReader.
//
// The querier reads outside any transaction, so each query sees the relationships committed as
// of the query. Its queries stream their results and apply their filters and limits in SQL, like
// those of any other reader.
func (mds *mysqlDatastore) RelationshipsCreatedAfter(revisionRaw datastore.Revision) (datastore.RelationshipQuerier, error) {
	revision, ok := revisionRaw.(revisions.TransactionIDRevision)
	if !ok {
		return nil, spiceerrors.MustBugf("unexpected revision type %T", revisionRaw)
	}

	createTxFunc := func(ctx context.Context) (*sql.Tx, txCleanupFunc, error) {
		tx, err := mds.db.BeginTx(ctx, mds.readTxOptions)
		if err != nil {
			return nil, nil, err
		}
		return tx, tx.Rollback, nil
	}

	return &mysqlReader{
		mds.QueryBuilder,
		createTxFunc,
		common.QueryRelationshipsExecutor{Executor: newMySQLExecutor(mds.db, mds)},
		buildCreatedAfterFilter(revision),
		mds.filterMaximumIDCount,
		mds.schema,
	}, nil
}

// buildCreatedAfterFilter returns a filter for the live relationships created by transactions
// after revision. It is exact only for a revision from CreatedRelationshipsBaseline, which no
// in-flight transaction is below.
func buildCreatedAfterFilter(revision revisions.TransactionIDRevision) queryFilterer {
	return func(original sq.SelectBuilder) sq.SelectBuilder {
		return original.
			Where(sq.Eq{colDeletedTxn: liveDeletedTxnID}).
			Where(sq.Gt{colCreatedTxn: revision.TransactionID()})
	}
}
