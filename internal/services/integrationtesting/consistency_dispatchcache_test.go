//go:build integration

package integrationtesting_test

import (
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/services/integrationtesting/consistencytestutil"
	"github.com/authzed/spicedb/internal/services/integrationtesting/testconfigs"
	"github.com/authzed/spicedb/internal/testserver"
	"github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/cmd/server"
	"github.com/authzed/spicedb/pkg/cmd/util"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/validationfile"
)

// TestConsistencyWithDispatchCache runs the assertions of every validation file against
// a server whose dispatch cache is enabled. The generic consistency suite runs its
// clusters with all caching turned off, so it cannot catch a cached result being
// served for the wrong permission, such as when two permissions with different
// meanings are assigned the same canonical cache key.
//
// All assertions for a file run against a single server and revision, so the result
// cached for one permission is visible to the checks of every other permission.
func TestConsistencyWithDispatchCache(t *testing.T) {
	consistencyTestFiles, err := testconfigs.List()
	require.NoError(t, err)

	for _, filePath := range consistencyTestFiles {
		t.Run(path.Base(filePath), func(t *testing.T) {
			t.Parallel()

			ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, testTimedelta, memdb.DisableGC)
			require.NoError(t, err)

			dl := datalayer.NewDataLayer(ds)
			populated, _, err := validationfile.PopulateFromFS(t.Context(), dl, types.Default.TypeSet, testconfigs.FS, filePath)
			require.NoError(t, err)

			assertionCount := 0
			for _, parsedFile := range populated.ParsedFiles {
				assertions := parsedFile.Assertions
				assertionCount += len(assertions.AssertTrue) + len(assertions.AssertCaveated) + len(assertions.AssertFalse)
			}
			if assertionCount == 0 {
				t.Skip("validation file defines no assertions")
			}

			dsCtx := datalayer.ContextWithHandle(t.Context())
			require.NoError(t, datalayer.SetInContext(dsCtx, dl))

			headRevision, _, err := dl.HeadRevision(t.Context())
			require.NoError(t, err)

			// Clearing the dispatcher makes the server build its own, which is the
			// one that is wrapped with the dispatch cache. With a single node nothing
			// is dispatched remotely, so the dispatch server is not needed.
			connections := testserver.TestClusterWithDispatch(t, 1, ds,
				server.WithDispatcher(nil),
				server.WithDispatchServer(util.GRPCServerConfig{Enabled: false}),
				server.WithDispatchCacheConfig(server.CacheConfig{
					Name:    "dispatch",
					Enabled: true,
					MaxCost: "8MiB",
				}),
				server.WithEnableExperimentalLookupResources(true),
				server.WithExperimentalLookupResourcesVersion("lr3"),
			)

			cad := consistencytestutil.ConsistencyClusterAndData{
				Conn:      connections[0],
				DataStore: ds,
				Ctx:       dsCtx,
				Populated: populated,
			}

			consistencytestutil.RunAssertions(t, consistencytestutil.ValidationContext{
				ClusterAndData:   cad,
				AccessibilitySet: consistencytestutil.BuildAccessibilitySet(t, dsCtx, populated, ds),
				ServiceTester:    consistencytestutil.NewServiceTester(cad.Conn),
				Revision:         headRevision,
			})
		})
	}
}
