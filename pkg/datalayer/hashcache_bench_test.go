package datalayer

import (
	"fmt"
	"strings"
	"testing"

	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/spiceerrors"
)

// setBeforeGuard reproduces Set from the base revision for comparison.
func (c *schemaHashCache) setBeforeGuard(schemaHash SchemaHash, schema *datastore.ReadOnlyStoredSchema) error {
	if schemaHash.IsBypassSentinel() {
		return nil
	}
	if schemaHash == "" {
		return spiceerrors.MustBugf("empty schema hash passed to cache.Set() - use NoSchemaHashInTransaction, NoSchemaHashForTesting, NoSchemaHashForWatch, or provide a real hash")
	}

	c.latest.Store(&latestSchemaEntry{
		hash:   schemaHash,
		schema: schema,
	})

	// Cost the entry by the schema's estimated byte size (schema blob plus the schema-derived
	// caches it will accrete), so the cache's max-cost budget is in bytes. Floor at 1 so an
	// (effectively empty) schema is still admitted with a non-zero weight.
	cost := schema.EstimatedSize()
	if cost < 1 {
		cost = 1
	}
	c.cache.Set(SchemaCacheKey(schemaHash), schema, cost)
	return nil
}

func BenchmarkSchemaHashCacheSet(b *testing.B) {
	for _, size := range []int{1024, 16 << 20} {
		hash := strings.Repeat("a", 64)
		schema := makeTestSchema(strings.Repeat("x", size), hash)
		key := SchemaHash(strings.Clone(hash))
		for _, tc := range []struct {
			name string
			set  func(*schemaHashCache, SchemaHash, *datastore.ReadOnlyStoredSchema) error
		}{
			{"base", (*schemaHashCache).setBeforeGuard}, {"pr", (*schemaHashCache).Set},
		} {
			b.Run(fmt.Sprintf("%dKiB/%s", size/1024, tc.name), func(b *testing.B) {
				cache := newSchemaHashCache(newTestSchemaCache())
				b.ReportAllocs()
				for b.Loop() {
					if err := tc.set(cache, key, schema); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
