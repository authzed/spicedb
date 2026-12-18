//go:build datastore

package crdb

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/common"
	testdatastore "github.com/authzed/spicedb/internal/testserver/datastore"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/tuple"
)

// BenchmarkWriteRelationshipsDeleteDistinct measures one WriteRelationships call
// that deletes n relationships where every row has a different resource and a
// different subject. CockroachDB plans an OR of n exact-match clauses of this
// shape very slowly; a single tuple IN list plans in milliseconds.
func BenchmarkWriteRelationshipsDeleteDistinct(b *testing.B) {
	engine := testdatastore.RunCRDBForTesting(b, crdbTestVersion())
	ctx := b.Context()

	ds := engine.NewDatastore(b, func(_, uri string) datastore.Datastore {
		d, err := NewCRDBDatastore(
			ctx,
			uri,
			RevisionQuantization(0),
			OverlapStrategy(overlapStrategyPrefix),
			WithAcquireTimeout(30*time.Second),
		)
		require.NoError(b, err)
		b.Cleanup(func() { _ = d.Close() })
		return d
	})

	for _, n := range []int{100, 250, 500} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				rels := make([]tuple.Relationship, 0, n)
				for k := range n {
					rels = append(rels, tuple.Relationship{
						RelationshipReference: tuple.RelationshipReference{
							Resource: tuple.ObjectAndRelation{ObjectType: "benchdoc", ObjectID: fmt.Sprintf("doc-%d-%d-%d", n, i, k), Relation: "parent"},
							Subject:  tuple.ObjectAndRelation{ObjectType: "benchorg", ObjectID: fmt.Sprintf("org-%d-%d-%d", n, i, k), Relation: datastore.Ellipsis},
						},
					})
				}

				b.StopTimer()
				_, err := common.WriteRelationships(ctx, ds, tuple.UpdateOperationCreate, rels...)
				require.NoError(b, err)
				b.StartTimer()

				_, err = common.WriteRelationships(ctx, ds, tuple.UpdateOperationDelete, rels...)
				require.NoError(b, err)
			}
		})
	}
}
