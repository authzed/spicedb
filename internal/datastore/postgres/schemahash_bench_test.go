//go:build datastore && postgres

package postgres

import (
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	testdatastore "github.com/authzed/spicedb/internal/testserver/datastore"
	"github.com/authzed/spicedb/pkg/datastore"
)

// Original queries from the base revision.
const (
	baseSchemaHashForSelectedXID = `
	COALESCE(
		(SELECT hash FROM schema_revision
		 WHERE (selected.xid IS NOT NULL AND created_xid <= selected.xid AND deleted_xid > selected.xid)
		    OR (selected.xid IS NULL AND deleted_xid = '9223372036854775807'::xid8)
		 ORDER BY created_xid DESC LIMIT 1),
		''::bytea
	)`
	baseQuerySelectRevision = `
	WITH selected AS (SELECT (
		(SELECT %[1]s FROM %[2]s WHERE %[3]s >= TO_TIMESTAMP(FLOOR((EXTRACT(EPOCH FROM NOW() AT TIME ZONE 'utc') * 1000000000 - %[6]d)/ %[4]d) * %[4]d / 1000000000) AT TIME ZONE 'utc' ORDER BY %[3]s ASC LIMIT 1)
	) as xid)
	SELECT selected.xid,
	COALESCE((SELECT %[5]s FROM %[2]s WHERE %[1]s = selected.xid), (SELECT pg_current_snapshot())),
	%[4]d - CAST(EXTRACT(EPOCH FROM NOW() AT TIME ZONE 'utc') * 1000000000 as bigint) %% %[4]d,
	` + baseSchemaHashForSelectedXID + `
	FROM selected;`
	baseQueryCurrentSnapshotWithHash = `
	WITH selected AS (
		SELECT pg_current_xact_id_if_assigned() as xid, pg_current_snapshot() as snapshot
	)
	SELECT selected.snapshot, ` + baseSchemaHashForSelectedXID + `
	FROM selected;`
)

func BenchmarkRevisionSchemaHash(b *testing.B) {
	engine := testdatastore.RunPostgresForTesting(b, postgresConfig.pgVersion, false)
	for _, size := range []int{8, 4096} {
		b.Run(fmt.Sprintf("%dRevisions", size), func(b *testing.B) {
			ctx := b.Context()
			var conn *pgx.Conn
			engine.NewDatastore(b, func(_, uri string) datastore.Datastore {
				var err error
				conn, err = pgx.Connect(ctx, uri)
				require.NoError(b, err)
				return nil
			})
			defer conn.Close(ctx)
			// Create committed schema versions with real transaction IDs; save snapshots for two lookup ages.
			_, err := conn.Exec(ctx, `CREATE PROCEDURE seed_history(n int) LANGUAGE plpgsql AS $$
   BEGIN
    FOR i IN 1..n LOOP
     UPDATE schema_revision SET deleted_xid=pg_current_xact_id() WHERE name='current' AND deleted_xid='9223372036854775807'::xid8;
     INSERT INTO schema_revision(name,hash) VALUES ('current',int4send(i));
     IF i=n/2 OR i=n THEN
      INSERT INTO relation_tuple_transaction(xid,snapshot,timestamp) VALUES(pg_current_xact_id(),pg_current_snapshot(), CASE WHEN i=n THEN now()+interval '2 hours' ELSE now()-interval '1 hour' END);
     END IF;
     COMMIT;
    END LOOP;
   END $$`)
			require.NoError(b, err)
			_, err = conn.Exec(ctx, fmt.Sprintf("CALL seed_history(%d)", size))
			require.NoError(b, err)
			_, err = conn.Exec(ctx, "ANALYZE schema_revision; ANALYZE relation_tuple_transaction")
			require.NoError(b, err)
			for _, tc := range []struct{ name, head, opt string }{
				{"base", baseQueryCurrentSnapshotWithHash, baseQuerySelectRevision}, {"pr", queryCurrentSnapshotWithHash, querySelectRevision},
			} {
				for _, q := range []struct {
					name, sql string
					want      int
				}{
					{"head", tc.head, size},
					{"optimizedLatest", fmt.Sprintf(tc.opt, "xid", "relation_tuple_transaction", "timestamp", 1, "snapshot", 0), size},
					{"optimizedHistorical", fmt.Sprintf(tc.opt, "xid", "relation_tuple_transaction", "timestamp", 1, "snapshot", (2 * time.Hour).Nanoseconds()), size / 2},
				} {
					b.Run(q.name+"/"+tc.name, func(b *testing.B) {
						if testing.Verbose() {
							plan, err := conn.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+q.sql)
							require.NoError(b, err)
							for plan.Next() {
								var line string
								require.NoError(b, plan.Scan(&line))
								b.Log(line)
							}
							require.NoError(b, plan.Err())
						}
						rows, err := conn.Query(ctx, q.sql)
						require.NoError(b, err)
						require.True(b, rows.Next())
						hash := rows.RawValues()[len(rows.RawValues())-1]
						require.Equal(b, fmt.Sprintf("%08x", q.want), fmt.Sprintf("%x", hash))
						rows.Close()
						require.NoError(b, rows.Err())
						for b.Loop() {
							rows, err := conn.Query(ctx, q.sql)
							if err != nil {
								b.Fatal(err)
							}
							for rows.Next() {
							}
							if err := rows.Err(); err != nil {
								b.Fatal(err)
							}
						}
					})
				}
			}
		})
	}
}
