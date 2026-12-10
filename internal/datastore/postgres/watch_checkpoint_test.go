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
