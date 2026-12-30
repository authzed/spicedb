//go:build datastore && pgbouncer

package postgres

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/postgres/schema"
	"github.com/authzed/spicedb/internal/datastore/postgres/version"
	testdatastore "github.com/authzed/spicedb/internal/testserver/datastore"
	"github.com/authzed/spicedb/pkg/datastore"
)

func pgbouncerTestVersion() string {
	ver := os.Getenv("POSTGRES_TEST_VERSION")
	if ver != "" {
		return ver
	}

	return version.LatestTestedPostgresVersion
}

var pgbouncerConfig = postgresTestConfig{"", pgbouncerTestVersion(), true}

func TestPostgresWithPgBouncerDatastore(t *testing.T) {
	testPostgresDatastore(t, pgbouncerConfig)
}

func TestPostgresDatastoreWithPgBouncerWithoutCommitTimestamps(t *testing.T) {
	testPostgresDatastoreWithoutCommitTimestamps(t, pgbouncerConfig)
}

func TestRevisionHeartbeatWithTransactionPooling(t *testing.T) {
	// Force both clients to reuse the same backend. A session lock would
	// survive check-in and succeed again for the other client (#3592).
	b := testdatastore.RunPostgresWithPgBouncerForTesting(t, pgbouncerTestVersion(), map[string]string{
		"POOL_MODE":         "transaction",
		"DEFAULT_POOL_SIZE": "1",
	})
	t.Run("shared backend", createMultiDatastoreTest(b, func(t *testing.T, first, second datastore.Datastore) {
		defer second.Close()
		ctx := t.Context()
		read := first.(*pgDatastore).readPool
		var initial int
		const count = "SELECT count(*) FROM " + schema.TableTransaction
		require.NoError(t, read.QueryRow(ctx, count).Scan(&initial))
		require.Eventually(t, func() bool {
			var rows int
			return read.QueryRow(ctx, count).Scan(&rows) == nil && rows >= initial+2
		}, 10*time.Second, 50*time.Millisecond)

		// This query can only run once PgBouncer has returned the backend
		// to the pool. No heartbeat lock should follow it to the next client.
		var locked bool
		err := read.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()
			AND classid = 0 AND objid = $1 AND objsubid = 1
		)`, revisionHeartbeatLock).Scan(&locked)
		require.NoError(t, err)
		require.False(t, locked, "heartbeat lock leaked to the next transaction")

		// With quantization disabled, the minimum heartbeat interval is still
		// one second. Sequential ticks from both clients share that window.
		var duplicates bool
		err = read.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM relation_tuple_transaction
			GROUP BY date_trunc('second', timestamp) HAVING count(*) > 1
		)`).Scan(&duplicates)
		require.NoError(t, err)
		require.False(t, duplicates, "multiple heartbeats in the same interval")
	}, WithRevisionHeartbeat(true), RevisionQuantization(0), GCInterval(disableBackgroundGC)))
}
