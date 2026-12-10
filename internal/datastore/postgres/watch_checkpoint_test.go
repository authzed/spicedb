package postgres

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestMergedWatchCheckpointDoesNotClaimOneTransactionProvesTheWholeRevision(t *testing.T) {
	// Transaction 101 starts first but commits after 102. If their commit
	// timestamps tie, watch orders them by xid and picks 102 as the last
	// revision, even though a standby can replay 102 before 101.
	lateCommit := postgresRevision{
		snapshot:     pgSnapshot{xmin: 101, xmax: 103, xipList: []uint64{101, 102}}.markComplete(101),
		optionalTxID: NewXid8(101),
	}
	earlyCommit := postgresRevision{
		snapshot:     pgSnapshot{xmin: 101, xmax: 103, xipList: []uint64{101, 102}}.markComplete(102),
		optionalTxID: NewXid8(102),
	}

	beforeBoth := postgresRevision{snapshot: pgSnapshot{xmin: 101, xmax: 101}}
	checkpoint := mergeWatchRevisions(beforeBoth, []postgresRevision{lateCommit, earlyCommit})
	require.True(t, checkpoint.snapshot.txVisible(101))
	require.True(t, checkpoint.snapshot.txVisible(102))
	_, canCheckOneTransactionFirst := (strictReaderQueryFuncs{batcher: &pgx.Conn{}, revision: checkpoint}).checkFirstTxID()
	require.False(t, canCheckOneTransactionFirst, "replay of xid 102 does not prove xid 101 has replayed")
}

func TestWatchCheckpointDoesNotClaimOneTransactionProvesAnEarlierDelivery(t *testing.T) {
	// Transaction 101 starts first. 102 starts after it, commits first, and an
	// earlier poll delivers it, so the cursor sees 102 but 101's snapshot does
	// not. 102's commit record can still follow 101's in the WAL.
	cursor := postgresRevision{snapshot: pgSnapshot{xmin: 101, xmax: 103, xipList: []uint64{101}}}
	longTxn := postgresRevision{
		snapshot:     pgSnapshot{xmin: 101, xmax: 102, xipList: []uint64{101}}.markComplete(101),
		optionalTxID: NewXid8(101),
	}

	checkpoint := mergeWatchRevisions(cursor, []postgresRevision{longTxn})
	require.True(t, checkpoint.snapshot.txVisible(101))
	require.True(t, checkpoint.snapshot.txVisible(102))
	_, canCheckOneTransactionFirst := (strictReaderQueryFuncs{batcher: &pgx.Conn{}, revision: checkpoint}).checkFirstTxID()
	require.False(t, canCheckOneTransactionFirst, "replay of xid 101 does not prove xid 102 has replayed")
}

func TestWatchCheckpointKeepsTheTransactionIDWhenItsSnapshotSeesEverything(t *testing.T) {
	// 101 starts after the cursor's last delivery, 100, committed, so its own
	// snapshot already sees everything the cursor does.
	cursor := postgresRevision{snapshot: pgSnapshot{xmin: 101, xmax: 101}}
	nextTxn := postgresRevision{
		snapshot:     pgSnapshot{xmin: 101, xmax: 102, xipList: []uint64{101}}.markComplete(101),
		optionalTxID: NewXid8(101),
	}

	checkpoint := mergeWatchRevisions(cursor, []postgresRevision{nextTxn})
	txID, canCheckOneTransactionFirst := (strictReaderQueryFuncs{batcher: &pgx.Conn{}, revision: checkpoint}).checkFirstTxID()
	require.True(t, canCheckOneTransactionFirst)
	require.Equal(t, uint64(101), txID)
}
