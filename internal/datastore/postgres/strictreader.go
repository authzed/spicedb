package postgres

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/authzed/spicedb/internal/datastore/common"
	pgxcommon "github.com/authzed/spicedb/internal/datastore/postgres/common"
	"github.com/authzed/spicedb/pkg/spiceerrors"
)

// strictReaderQueryFuncs wraps a DBFuncQuerier and adds a strict read assertion to all queries.
// This assertion ensures that the transaction is not reading from the future or from a
// transaction that has not been committed on the replica.
type strictReaderQueryFuncs struct {
	wrapped pgxcommon.DBFuncQuerier

	// batcher, when set, lets reads at a revision that carries its own
	// transaction ID check the replica first and then read, in one round trip
	// on one connection. See checkThenRead.
	batcher  batchSender
	revision postgresRevision
}

// batchSender sends a batch of statements over a single connection.
// *pgx.Conn and *pgxpool.Pool implement it.
type batchSender interface {
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

func (srqf strictReaderQueryFuncs) ExecFunc(ctx context.Context, tagFunc func(ctx context.Context, tag pgconn.CommandTag, err error) error, sql string, args ...any) error {
	// NOTE: it is *required* for the pgx.QueryExecModeSimpleProtocol to be added as pgx will otherwise wrap
	// the query as a prepared statement, which does *not* support running more than a single statement at a time.
	return srqf.rewriteError(srqf.wrapped.ExecFunc(ctx, tagFunc, srqf.addAssertToSelectSQL(sql), append([]any{pgx.QueryExecModeSimpleProtocol}, args...)...))
}

func (srqf strictReaderQueryFuncs) QueryFunc(ctx context.Context, rowsFunc func(ctx context.Context, rows pgx.Rows) error, sql string, args ...any) error {
	if txID, ok := srqf.checkFirstTxID(); ok {
		return srqf.rewriteError(srqf.checkThenRead(ctx, txID, sql, args, func(br pgx.BatchResults) error {
			rows, err := br.Query()
			if err != nil {
				return err
			}
			defer rows.Close()
			if err := rowsFunc(ctx, rows); err != nil {
				return err
			}
			rows.Close()
			if rows.Err() != nil {
				return rows.Err()
			}
			return nil
		}))
	}
	return srqf.rewriteError(srqf.wrapped.QueryFunc(ctx, rowsFunc, srqf.addAssertToSelectSQL(sql), append([]any{pgx.QueryExecModeSimpleProtocol}, args...)...))
}

func (srqf strictReaderQueryFuncs) QueryRowFunc(ctx context.Context, rowFunc func(ctx context.Context, row pgx.Row) error, sql string, args ...any) error {
	if txID, ok := srqf.checkFirstTxID(); ok {
		return srqf.rewriteError(srqf.checkThenRead(ctx, txID, sql, args, func(br pgx.BatchResults) error {
			return rowFunc(ctx, br.QueryRow())
		}))
	}
	return srqf.rewriteError(srqf.wrapped.QueryRowFunc(ctx, rowFunc, srqf.addAssertToSelectSQL(sql), append([]any{pgx.QueryExecModeSimpleProtocol}, args...)...))
}

// checkFirstTxID returns the revision's own transaction ID when the read can
// use checkThenRead. Only revisions constructed from known transactions can use
// this shortcut. A decoded revision may be an older merged Watch checkpoint
// whose transaction ID does not prove that the whole snapshot reached a replica.
func (srqf strictReaderQueryFuncs) checkFirstTxID() (uint64, bool) {
	if srqf.batcher == nil || srqf.revision.decodedFromString {
		return 0, false
	}
	txID, ok := srqf.revision.OptionalTransactionID()
	if !ok {
		return 0, false
	}
	return txID.Uint64, true
}

// checkThenRead runs the guard as its own statement and then the read, in one
// pipelined batch on one connection, so a single round trip.
//
// The guard runs first. Under READ COMMITTED each statement takes its own
// snapshot, and the read's snapshot is taken after the guard has run, so when
// the guard passes the read's snapshot is at least as new as the one the guard
// approved. Neither condition can be undone by a newer snapshot: xmin only
// advances, and a transaction the replica reports committed stays committed.
// If the guard raises, Postgres skips the read.
func (srqf strictReaderQueryFuncs) checkThenRead(ctx context.Context, txID uint64, sql string, args []any, read func(pgx.BatchResults) error) (err error) {
	batch := &pgx.Batch{}
	batch.Queue(replicaCheckFirstGuardSQL, srqf.revision.snapshot.replicaCheckFirstGuardArgs(txID)...)
	batch.Queue(sql, args...)

	// Closing the batch returns its connection to the pool, so it must run even
	// if read panics.
	br := srqf.batcher.SendBatch(ctx, batch)
	defer func() {
		if closeErr := br.Close(); err == nil {
			err = closeErr
		}
	}()

	if _, err := br.Exec(); err != nil {
		return err
	}
	return read(br)
}

func (srqf strictReaderQueryFuncs) rewriteError(err error) error {
	if err == nil {
		return nil
	}

	if pgxcommon.IsReplicationLagError(err) {
		return common.NewRevisionUnavailableError(fmt.Errorf("revision %s is not available on the replica", srqf.revision.String()))
	}

	return err
}

func (srqf strictReaderQueryFuncs) addAssertToSelectSQL(sql string) string {
	spiceerrors.DebugAssertf(func() bool {
		return strings.HasPrefix(sql, "SELECT ")
	}, "strictReaderQueryFuncs can only wrap SELECT queries")

	// The guard checks that the replica's current snapshot contains every
	// transaction that is visible in the revision being read; i.e. that the
	// revision's data is fully present on this replica. This is the inline
	// equivalent of the revision comparison CheckRevision performs, evaluated on
	// the replica's own connection so it is valid even when a load balancer sits in
	// front of the read pool. When it does not hold, the read raises and
	// rewriteError maps the "replica missing revision" error to a
	// RevisionUnavailableError so the caller can fall back to the primary.
	//
	// The guard *must* raise from within the SELECT itself: it is the only
	// statement whose verdict is tied to the snapshot the rows are actually read
	// under. See replicaRevisionGuardExpression.
	//
	// The trailing DO block re-checks the same condition against the replica's
	// snapshot at that later point. It is a backstop, not the guard: it can only
	// turn a read that slipped through into an error, never the reverse, because
	// snapshots only advance and this condition is monotonic in that advance. We
	// run the query *first* as PGX will not be able to read rows if the assertion
	// is run first.
	wrapped := fmt.Sprintf(`
		SELECT * FROM (%s) AS results WHERE %s;
		DO $$
		BEGIN
			ASSERT (select %s), 'replica missing revision';
		END
		$$;
	`, sql,
		srqf.revision.snapshot.replicaRevisionGuardExpression(),
		srqf.revision.snapshot.replicaContainsRevisionPredicate())
	return wrapped
}

// replicaRevisionGuardExpression returns a SQL boolean expression, to be used as
// the WHERE clause of the wrapped SELECT, which is true when the replica's
// current snapshot contains every transaction visible in s (see
// replicaContainsRevisionPredicate) and otherwise *raises*.
//
// Raising, rather than filtering the rows away, is what makes the guard sound.
// Under READ COMMITTED every statement of a multi-statement query takes its own
// snapshot, so a filter-only guard paired with a trailing assertion has a race:
// if the replica catches up between the two statements, the filter drops every
// row (its snapshot was behind) while the assertion passes (its snapshot is not),
// and the caller sees zero rows and no error, i.e. reports the object as not
// existing. Raising from the reading statement ties the verdict to the snapshot
// the rows are read under.
//
// SQL expressions cannot raise directly, so the failure is expressed as a cast
// that cannot succeed, whose message embeds the marker IsReplicationLagError
// looks for. The cast target is boolean because its input function rejects
// invalid input on every supported Postgres version; xid8's does not (before
// Postgres 15 it silently parses unparseable text as 0, which would disable the
// guard entirely).
//
// The expression is deliberately built only from stable and parallel-safe
// functions: those properties are what make Postgres treat it as a gating
// "One-Time Filter", evaluated exactly once before the scan and regardless of
// how many rows match (a volatile expression is instead pushed into the scan's
// per-row filter, where it would never run for a query that matches nothing),
// and let the read still use parallel plans. Only the CASE's untaken branch
// raises, and a stable function keeps the planner from folding it into a
// plan-time error.
func (s pgSnapshot) replicaRevisionGuardExpression() string {
	return fmt.Sprintf(
		`CASE WHEN %s THEN true ELSE (`+
			`'replica missing revision (replica snapshot ' || pg_current_snapshot()::text || `+
			`' does not contain revision %s)')::boolean END`,
		s.replicaContainsRevisionPredicate(), s.String(),
	)
}

// replicaCheckFirstGuardSQL is the guard checkThenRead runs before the read.
// Given replicaCheckFirstGuardArgs for a revision whose own transaction is
// txID, it passes when either:
//
//   - the replica's snapshot contains the revision (see
//     replicaContainsRevisionPredicate), or
//   - the replica reports txID committed. Everything visible in the revision
//     committed on the primary before txID did, so its commit record comes
//     earlier in the WAL, and the replica replays the WAL in order. A standby
//     reports txID "in progress" until it has removed it from its running
//     transactions, so any snapshot taken afterwards sees the commit.
//
// The second condition keeps a caught-up standby serving the read while an
// unrelated, older transaction is still open on the primary: that transaction
// holds the replica's xmin back, so the first condition fails for every newer
// revision. CASE evaluates its conditions in order, so pg_xact_status only runs
// when the first condition fails. For a transaction the replica has not seen
// yet, pg_xact_status raises "is in the future", which IsReplicationLagError
// already maps to a fallback; for one too old to look up it returns NULL, but
// then the first condition has passed.
//
// This must not run inside the reading statement: that statement's snapshot is
// taken before pg_xact_status runs, so the replica could replay txID in between
// and the read would miss it.
//
// The revision is bound as parameters so the text is the same for every
// revision. Under pgx's cache_statement and cache_describe query exec modes, a
// batch first prepares or describes each statement whose text the connection
// has not cached, in a round trip of its own, and cache_statement also keeps a
// prepared statement per distinct text. Revision literals in the text would
// pay that on nearly every read.
var replicaCheckFirstGuardSQL = `SELECT CASE WHEN ` +
	replicaContainsPredicate("$1::xid8", "$2::xid8", "$3::xid8[]") + ` THEN true ` +
	`WHEN pg_xact_status($4::xid8) = 'committed' THEN true ` +
	`ELSE ('replica missing revision (replica snapshot ' || pg_current_snapshot()::text || ` +
	`' does not contain revision ' || $5::text || ')')::boolean END`

// replicaCheckFirstGuardArgs returns the parameters of replicaCheckFirstGuardSQL
// for a read at s whose own transaction is txID. They are strings, so pgx sends
// them as text in every query exec mode, including exec, where it does not ask
// Postgres for the parameter types first, and Postgres parses them as the types
// the guard casts them to.
func (s pgSnapshot) replicaCheckFirstGuardArgs(txID uint64) []any {
	revisionXip := make([]string, 0, len(s.xipList))
	for _, xip := range s.xipList {
		revisionXip = append(revisionXip, strconv.FormatUint(xip, 10))
	}

	return []any{
		strconv.FormatUint(s.committedFrontier(), 10),
		strconv.FormatUint(s.xmax, 10),
		"{" + strings.Join(revisionXip, ",") + "}",
		strconv.FormatUint(txID, 10),
		s.String(),
	}
}

// replicaContainsRevisionPredicate returns a SQL boolean expression, to be
// evaluated on a replica's connection, that is true when the replica's current
// snapshot contains every transaction visible in s. Either of two conditions
// proves it:
//
//   - the replica's xmin has passed every transaction s treats as committed.
//     Every xid below a snapshot's xmin has completed.
//   - the replica's frontier (its snapshot xmax) has reached the revision's xmax,
//     and the replica's in-progress list holds no transaction below the
//     revision's xmax that the revision treats as committed. Commit order does
//     not follow xid order, so the frontier alone proves nothing: the replica can
//     apply higher xids while a lower one is still replaying.
//
// The second condition is only usable when the replica exports its in-progress
// list. A hot standby never does: Postgres keeps a standby snapshot's
// in-progress xids in subxip, and pg_current_snapshot() exports only xip, so
// pg_snapshot_xip() is always empty there even while transactions are replaying.
// A snapshot whose xmin is below its xmax has at least one transaction in
// progress, so an empty list means the list is hidden. The standby's xmin is
// computed from the hidden list and stays accurate, so standbys rely on the
// first condition alone.
func (s pgSnapshot) replicaContainsRevisionPredicate() string {
	revisionXip := make([]string, 0, len(s.xipList))
	for _, xip := range s.xipList {
		revisionXip = append(revisionXip, fmt.Sprintf("'%d'::xid8", xip))
	}

	return replicaContainsPredicate(
		fmt.Sprintf("'%d'::xid8", s.committedFrontier()),
		fmt.Sprintf("'%d'::xid8", s.xmax),
		fmt.Sprintf("ARRAY[%s]::xid8[]", strings.Join(revisionXip, ", ")),
	)
}

// replicaContainsPredicate builds replicaContainsRevisionPredicate from SQL
// expressions for the revision's committed frontier, xmax and in-progress list:
// literals for the inline guard, parameters for replicaCheckFirstGuardSQL.
func replicaContainsPredicate(committedFrontier, xmax, xipList string) string {
	return fmt.Sprintf(
		`(pg_snapshot_xmin(pg_current_snapshot()) >= %[1]s `+
			`OR (EXISTS (SELECT 1 FROM pg_snapshot_xip(pg_current_snapshot())) `+
			`AND pg_snapshot_xmax(pg_current_snapshot()) >= %[2]s `+
			`AND NOT EXISTS (`+
			`SELECT 1 FROM pg_snapshot_xip(pg_current_snapshot()) AS replica_xip `+
			`WHERE replica_xip < %[2]s AND replica_xip <> ALL (%[3]s))))`,
		committedFrontier, xmax, xipList,
	)
}

// committedFrontier returns one past the highest xid that s treats as
// committed: every xid from the result up to s.xmax is in s's in-progress list.
func (s pgSnapshot) committedFrontier() uint64 {
	frontier := s.xmax
	for frontier > s.xmin {
		if _, inProgress := slices.BinarySearch(s.xipList, frontier-1); !inProgress {
			break
		}
		frontier--
	}
	return frontier
}
