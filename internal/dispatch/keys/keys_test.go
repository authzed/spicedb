package keys

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/testfixtures"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	ns "github.com/authzed/spicedb/pkg/namespace"
	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
)

func checkCacheKeyForTesting(t *testing.T, ctx context.Context, revision datastore.Revision, permission string) DispatchCacheKey {
	t.Helper()

	key, err := (&CanonicalKeyHandler{}).CheckCacheKey(ctx, &v1.DispatchCheckRequest{
		ResourceRelation: RR("document", permission),
		ResourceIds:      []string{"somedoc"},
		Subject:          ONR("user", "tom", "..."),
		ResultsSetting:   v1.DispatchCheckRequest_REQUIRE_ALL_RESULTS,
		Metadata: &v1.ResolverMeta{
			AtRevision:     revision.String(),
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	})
	require.NoError(t, err)
	return key
}

func TestCanonicalKeyHandlerSharesKeyForEquivalentPermissions(t *testing.T) {
	rawDS, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
	require.NoError(t, err)

	ds, revision := testfixtures.DatastoreFromSchemaAndTestRelationships(t, rawDS, `
		definition user {}

		definition document {
			relation viewer: user
			relation editor: user
			relation banned: user

			permission first = viewer + editor
			permission second = editor + viewer
			permission exclusion_of_union = viewer - (editor + banned)
			permission intersection_with_union = viewer & (editor + banned)
		}
	`, nil)

	ctx := datalayer.ContextWithHandle(t.Context())
	require.NoError(t, datalayer.SetInContext(ctx, datalayer.NewDataLayer(ds)))

	require.Equal(t,
		checkCacheKeyForTesting(t, ctx, revision, "first"),
		checkCacheKeyForTesting(t, ctx, revision, "second"),
	)
	require.NotEqual(t,
		checkCacheKeyForTesting(t, ctx, revision, "exclusion_of_union"),
		checkCacheKeyForTesting(t, ctx, revision, "intersection_with_union"),
	)
}

// TestCanonicalKeyHandlerSkipsKeysFromAffectedVersions ensures that a canonical cache key
// stored in a schema by a version that computed colliding keys is not used.
func TestCanonicalKeyHandlerSkipsKeysFromAffectedVersions(t *testing.T) {
	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
	require.NoError(t, err)

	// The definition is written as an affected version stored it: both permissions
	// carry the same key, despite having different meanings.
	const collidingKey = "%cd2cee6da41fb4cf"

	exclusionOfUnion := ns.MustRelation("exclusion_of_union", ns.Exclusion(
		ns.ComputedUserset("viewer"),
		ns.Rewrite(ns.Union(
			ns.ComputedUserset("editor"),
			ns.ComputedUserset("banned"),
		)),
	))
	exclusionOfUnion.CanonicalCacheKey = collidingKey

	intersectionWithUnion := ns.MustRelation("intersection_with_union", ns.Intersection(
		ns.ComputedUserset("viewer"),
		ns.Rewrite(ns.Union(
			ns.ComputedUserset("editor"),
			ns.ComputedUserset("banned"),
		)),
	))
	intersectionWithUnion.CanonicalCacheKey = collidingKey

	userType := ns.AllowedRelation("user", "...")
	revision, err := ds.ReadWriteTx(t.Context(), func(ctx context.Context, rwt datastore.ReadWriteTransaction) error {
		return rwt.LegacyWriteNamespaces(ctx,
			ns.Namespace("user"),
			ns.Namespace("document",
				ns.MustRelation("viewer", nil, userType),
				ns.MustRelation("editor", nil, userType),
				ns.MustRelation("banned", nil, userType),
				exclusionOfUnion,
				intersectionWithUnion,
			),
		)
	})
	require.NoError(t, err)

	ctx := datalayer.ContextWithHandle(t.Context())
	require.NoError(t, datalayer.SetInContext(ctx, datalayer.NewDataLayer(ds)))

	require.NotEqual(t,
		checkCacheKeyForTesting(t, ctx, revision, "exclusion_of_union"),
		checkCacheKeyForTesting(t, ctx, revision, "intersection_with_union"),
	)
}
