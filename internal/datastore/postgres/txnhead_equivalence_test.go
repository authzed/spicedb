//go:build datastore && postgres

package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/tuple"
)

// TxnHeadMatchesCurrentSnapshotTest checks, while SpiceDB writes and unrelated transactions
// commit concurrently, that the head revision derived from the transaction table sees the
// same SpiceDB transactions as pg_current_snapshot(). One write is held open across the
// concurrent phase so that it commits after transactions with later xids.
func TxnHeadMatchesCurrentSnapshotTest(t *testing.T, ds datastore.Datastore) {
	const (
		writers         = 4
		writesPerWriter = 40
		foreignWriters  = 2
	)

	ctx := t.Context()
	pds := ds.(*pgDatastore)
	writeTestNamespaces(t, ds)

	releaseHeld, waitHeld := holdWrite(t, ds, "held")
	defer releaseHeld()

	openForeign, err := pds.readPool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = openForeign.Rollback(ctx) }()
	_, err = openForeign.Exec(ctx, `SELECT pg_current_xact_id()`)
	require.NoError(t, err)

	writersDone := make(chan struct{})
	untilWritersDone := func(step func() error) func() error {
		return func() error {
			for {
				select {
				case <-writersDone:
					return nil
				default:
				}
				if err := step(); err != nil {
					return err
				}
			}
		}
	}

	var background errgroup.Group
	for range foreignWriters {
		background.Go(untilWritersDone(func() error {
			_, err := pds.readPool.Exec(ctx, `SELECT pg_current_xact_id()`)
			return err
		}))
	}
	checks := 0
	background.Go(untilWritersDone(func() error {
		checks++
		return headMatchesCurrentSnapshot(ctx, pds)
	}))

	var writes errgroup.Group
	for writer := range writers {
		writes.Go(func() error {
			for write := range writesPerWriter {
				_, err := ds.ReadWriteTx(ctx, func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
					return rwt.WriteRelationships(ctx, []tuple.RelationshipUpdate{
						tuple.Touch(tuple.MustParse(fmt.Sprintf("resource:%d-%d#reader@user:1", writer, write))),
					})
				})
				if err != nil {
					return err
				}
			}
			return nil
		})
	}
	writesErr := writes.Wait()
	close(writersDone)
	require.NoError(t, background.Wait())
	require.NoError(t, writesErr)
	require.Positive(t, checks)

	require.NoError(t, headMatchesCurrentSnapshot(ctx, pds))
	releaseHeld()
	require.NoError(t, waitHeld())
	require.NoError(t, headMatchesCurrentSnapshot(ctx, pds))
}

// headMatchesCurrentSnapshot derives the head revision from the transaction table and compares
// it with pg_current_snapshot() under one repeatable-read snapshot. The revision must see no
// transaction that the current snapshot has in progress, and must see every committed row of
// the transaction table.
func headMatchesCurrentSnapshot(ctx context.Context, pds *pgDatastore) error {
	txOptions := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	return pgx.BeginTxFunc(ctx, pds.readPool, txOptions, func(tx pgx.Tx) error {
		head, _, err := pds.getHeadRevisionFromTxnTable(ctx, tx)
		if err != nil {
			return err
		}
		if head == nil {
			return errors.New("the transaction table is empty")
		}

		var current pgSnapshot
		if err := tx.QueryRow(ctx, `SELECT pg_current_snapshot()`).Scan(&current); err != nil {
			return err
		}
		if head.snapshot.xmax > current.xmax {
			return fmt.Errorf("head revision %s extends past the current snapshot %s", head.snapshot, current)
		}
		for _, inProgress := range current.xipList {
			if head.snapshot.txVisible(inProgress) {
				return fmt.Errorf("head revision %s sees xid %d, in progress in the current snapshot %s", head.snapshot, inProgress, current)
			}
		}

		rows, err := tx.Query(ctx, `SELECT xid FROM relation_tuple_transaction`)
		if err != nil {
			return err
		}
		committed, err := pgx.CollectRows(rows, pgx.RowTo[xid8])
		if err != nil {
			return err
		}
		for _, xid := range committed {
			if !head.snapshot.txVisible(xid.Uint64) {
				return fmt.Errorf("head revision %s does not see committed xid %d; current snapshot %s", head.snapshot, xid.Uint64, current)
			}
		}
		return nil
	})
}
