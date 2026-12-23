package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
)

type fakeQuerier struct {
	err error
}

func (mc fakeQuerier) QueryFunc(ctx context.Context, rowsFunc func(ctx context.Context, rows pgx.Rows) error, sql string, optionsAndArgs ...any) error {
	return mc.err
}

func (mc fakeQuerier) QueryRowFunc(ctx context.Context, rowFunc func(ctx context.Context, row pgx.Row) error, sql string, optionsAndArgs ...any) error {
	return mc.err
}

func (mc fakeQuerier) ExecFunc(_ context.Context, _ func(ctx context.Context, tag pgconn.CommandTag, err error) error, _ string, _ ...any) error {
	return mc.err
}

/*
NOTE: these tests aren't in a tabular format because we want to
assert require.ErrorsAs against different kinds of errors,
but you can't write a tabular test that takes different kinds of
errors in a struct because you lose type information.
*/

func TestStrictReaderDetectsLagErrors_NoErrors(t *testing.T) {
	mc := fakeQuerier{}
	reader := strictReaderQueryFuncs{
		wrapped: mc,
	}
	for _, err := range runQueries(t.Context(), reader) {
		require.NoError(t, err)
	}
}

func TestStrictReaderDetectsLagErrors_MissingRevisionInvalidArg(t *testing.T) {
	// missing revision on replica - invalid argument
	mc := fakeQuerier{
		err: &pgconn.PgError{Code: "22023", Message: "is in the future"},
	}
	reader := strictReaderQueryFuncs{
		wrapped: mc,
	}
	var expectedErr common.RevisionUnavailableError
	for _, err := range runQueries(t.Context(), reader) {
		require.ErrorAs(t, err, &expectedErr)
	}
}

func TestStrictReaderDetectsLagErrors_MissingRevisionOnReplica(t *testing.T) {
	// missing revision on replica
	mc := fakeQuerier{
		err: &pgconn.PgError{Message: "replica missing revision"},
	}
	reader := strictReaderQueryFuncs{
		wrapped: mc,
	}
	var expectedErr common.RevisionUnavailableError
	for _, err := range runQueries(t.Context(), reader) {
		require.ErrorAs(t, err, &expectedErr)
	}
}

func TestStrictReaderDetectsLagErrors_GuardRaise(t *testing.T) {
	// The inline guard raises by casting a marker string to boolean, which
	// Postgres reports as an invalid-input-syntax error carrying the marker. This
	// pins the contract between replicaRevisionGuardExpression and the error
	// classification, since the two are only connected through the message.
	mc := fakeQuerier{
		err: &pgconn.PgError{
			Code:    "22P02",
			Message: `invalid input syntax for type boolean: "replica missing revision (replica snapshot 100:105:102 does not contain revision 99:104:)"`,
		},
	}
	reader := strictReaderQueryFuncs{
		wrapped: mc,
	}
	var expectedErr common.RevisionUnavailableError
	for _, err := range runQueries(t.Context(), reader) {
		require.ErrorAs(t, err, &expectedErr)
	}
}

func TestStrictReaderDetectsLagErrors_SerializationError(t *testing.T) {
	// serialization error due to conflicting WAL changes on replica
	mc := fakeQuerier{
		err: &pgconn.PgError{Code: "40001"},
	}
	reader := strictReaderQueryFuncs{
		wrapped: mc,
	}
	var expectedErr common.RevisionUnavailableError
	for _, err := range runQueries(t.Context(), reader) {
		require.ErrorAs(t, err, &expectedErr)
	}
}

func TestStrictReaderDetectsLagErrors_UnrelatedError(t *testing.T) {
	// bubbles up unrelated error
	mc := fakeQuerier{
		err: common.NewSerializationError(fmt.Errorf("augh")),
	}
	reader := strictReaderQueryFuncs{
		wrapped: mc,
	}
	var expectedErr common.SerializationError
	for _, err := range runQueries(t.Context(), reader) {
		require.ErrorAs(t, err, &expectedErr)
	}
}

func runQueries(ctx context.Context, reader strictReaderQueryFuncs) []error {
	return []error{
		reader.ExecFunc(ctx, nil, "SELECT 1"),
		reader.QueryFunc(ctx, nil, "SELECT 1"),
		reader.QueryRowFunc(ctx, nil, "SELECT 1"),
	}
}

func TestCommittedFrontier(t *testing.T) {
	for _, tc := range []struct {
		snapshot string
		expected uint64
	}{
		{"100:100:", 100},
		{"100:105:100,102", 105},
		{"100:105:100,103,104", 103},
		{"100:105:100,101,102,103,104", 100},
	} {
		t.Run(tc.snapshot, func(t *testing.T) {
			var s pgSnapshot
			require.NoError(t, s.ScanText(pgtype.Text{String: tc.snapshot, Valid: true}))
			require.Equal(t, tc.expected, s.committedFrontier())
		})
	}

	// A write's revision marks its own xid committed, so the replica must have
	// completed everything up to and including the write.
	var s pgSnapshot
	require.NoError(t, s.ScanText(pgtype.Text{String: "736:736:", Valid: true}))
	require.Equal(t, uint64(737), s.markComplete(736).committedFrontier())
}

// recordingBatcher records the batches it is sent and fails each one.
type recordingBatcher struct {
	batches []*pgx.Batch
}

var errBatchNotSent = errors.New("batch not sent")

func (rb *recordingBatcher) SendBatch(_ context.Context, b *pgx.Batch) pgx.BatchResults {
	rb.batches = append(rb.batches, b)
	return failedBatchResults{}
}

// failedBatchResults fails the batch's first statement. checkThenRead reads no
// further, so the other methods are left unimplemented.
type failedBatchResults struct {
	pgx.BatchResults
}

func (failedBatchResults) Exec() (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errBatchNotSent
}
func (failedBatchResults) Close() error { return nil }

// pgx's cache_statement and cache_describe query exec modes cache statements by
// their text and spend a round trip on each text a connection has not seen, so
// the check-first guard's text must not change with the revision it checks.
func TestCheckFirstGuardTextIsTheSameForEveryRevision(t *testing.T) {
	batcher := &recordingBatcher{}
	for _, tc := range []struct {
		snapshot string
		txID     uint64
		args     []any
	}{
		{"100:100:", 100, []any{"101", "101", "{}", "100", "101:101:"}},
		{"736:740:736,737,739", 739, []any{"740", "740", "{736,737}", "739", "736:740:736,737"}},
	} {
		var s pgSnapshot
		require.NoError(t, s.ScanText(pgtype.Text{String: tc.snapshot, Valid: true}))
		rev := postgresRevision{snapshot: s.markComplete(tc.txID), optionalTxID: xid8{Uint64: tc.txID, Valid: true}}
		require.Equal(t, tc.args, rev.snapshot.replicaCheckFirstGuardArgs(tc.txID))

		reader := strictReaderQueryFuncs{wrapped: fakeQuerier{}, batcher: batcher, revision: rev}
		require.ErrorIs(t, reader.QueryFunc(t.Context(), nil, "SELECT 1"), errBatchNotSent)
	}

	require.Len(t, batcher.batches, 2)
	for _, batch := range batcher.batches {
		require.Equal(t, replicaCheckFirstGuardSQL, batch.QueuedQueries[0].SQL)
	}
}
