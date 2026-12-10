//go:build steelthread

package steelthreadtesting

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/gosimple/slug"
	"github.com/stretchr/testify/require"
	yamlv3 "go.yaml.in/yaml/v3"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/proxy/indexcheck"
	"github.com/authzed/spicedb/internal/dispatch"
	"github.com/authzed/spicedb/internal/dispatch/caching"
	"github.com/authzed/spicedb/internal/dispatch/combined"
	"github.com/authzed/spicedb/internal/testserver"
	testdatastore "github.com/authzed/spicedb/internal/testserver/datastore"
	"github.com/authzed/spicedb/internal/testserver/datastore/config"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	dsconfig "github.com/authzed/spicedb/pkg/cmd/datastore"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/validationfile"
)

func TestMemdbSteelThreads(t *testing.T) {
	for _, tc := range steelThreadTestCases {
		t.Run(tc.name, func(t *testing.T) {
			emptyDS, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 5*time.Second, 2*time.Hour)
			require.NoError(t, err)

			runSteelThreadTest(t, tc, emptyDS)
		})
	}
}

func TestNonMemdbSteelThreads(t *testing.T) {
	if os.Getenv("REGENERATE_STEEL_RESULTS") == "true" {
		t.Skip("Skipping non-memdb steelthread tests in regenerate mode")
	}

	for _, engineID := range datastore.SortedEngineIDs() {
		t.Run(engineID, func(t *testing.T) {
			rde := testdatastore.RunDatastoreEngine(t, engineID)

			for _, tc := range steelThreadTestCases {
				t.Run(tc.name, func(t *testing.T) {
					ds := rde.NewDatastore(t, config.DatastoreConfigInitFunc(t,
						dsconfig.WithWatchBufferLength(0),
						dsconfig.WithGCWindow(time.Duration(90_000_000_000_000)),
						dsconfig.WithRevisionQuantization(10),
						dsconfig.WithMaxRetries(50),
						dsconfig.WithExperimentalColumnOptimization(true),
						dsconfig.WithWriteAcquisitionTimeout(5*time.Second)))

					ds = indexcheck.WrapWithIndexCheckingDatastoreProxyIfApplicable(ds)
					runSteelThreadTest(t, tc, ds)
				})
			}
		})
	}
}

// lookupResourcesOperations are the operations that also run against a server using the LR2
// LookupResources engine. Both engines share one caching dispatcher, as nodes of a cluster
// can for a brief window during a rollout that changes --experimental-lookup-resources-version,
// so a cache entry of one engine served to the other changes the results.
//
// TODO: once LR2 is removed, remove the LR2 server and its comparison, and run each test
// with its own local-only dispatcher again.
var lookupResourcesOperations = map[string]bool{
	"lookupResources":         true,
	"cursoredLookupResources": true,
}

// sharedDispatcher lets several test servers use one dispatcher. Each server closes its
// dispatcher when it stops, so Close does nothing here and the test closes the dispatcher once.
type sharedDispatcher struct {
	dispatch.Dispatcher
}

func (sharedDispatcher) Close() error { return nil }

func newSharedCachingDispatcher(t *testing.T) dispatch.Dispatcher {
	t.Helper()

	dispatcher, err := combined.NewDispatcher(combined.Cache(caching.DispatchTestCache(t)))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = dispatcher.Close()
	})

	return sharedDispatcher{dispatcher}
}

func runSteelThreadTest(t *testing.T, tc steelThreadTestCase, ds datastore.Datastore) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	dispatcher := newSharedCachingDispatcher(t)

	lr3Config := testserver.DefaultTestServerConfig
	lr3Config.Dispatcher = dispatcher

	var populatedRevision datastore.Revision
	clientConn, _, _ := testserver.NewTestServerWithConfigAndDatastore(t, false, lr3Config, ds, func(t testing.TB, ds datastore.Datastore) (datastore.Datastore, datastore.Revision) {
		// Load in the data.
		_, rev, err := validationfile.PopulateFromFiles(ctx, datalayer.NewDataLayer(ds), caveattypes.Default.TypeSet, []string{"testdata/" + tc.datafile})
		require.NoError(t, err)

		populatedRevision = rev
		return ds, rev
	})

	lr2Config := testserver.DefaultTestServerConfig
	lr2Config.EnableExperimentalLookupResources3 = false
	lr2Config.Dispatcher = dispatcher

	lr2ClientConn, _, _ := testserver.NewTestServerWithConfigAndDatastore(t, false, lr2Config, ds, func(t testing.TB, ds datastore.Datastore) (datastore.Datastore, datastore.Revision) {
		// The data is already loaded.
		return ds, populatedRevision
	})

	clients := stClients{
		PermissionsClient: v1.NewPermissionsServiceClient(clientConn),
		SchemaClient:      v1.NewSchemaServiceClient(clientConn),
	}
	lr2Clients := stClients{
		PermissionsClient: v1.NewPermissionsServiceClient(lr2ClientConn),
		SchemaClient:      v1.NewSchemaServiceClient(lr2ClientConn),
	}
	for _, operationInfo := range tc.operations {
		t.Run(operationInfo.name, func(t *testing.T) {
			handler, ok := operations[operationInfo.operationName]
			require.True(t, ok, "operation not found: %s", operationInfo.name)

			result, err := handler(operationInfo.arguments, clients)
			require.NoError(t, err)

			// Generate the actual results file.
			actual, err := yamlv3.Marshal(result)
			require.NoError(t, err)

			// Read in the expected results file.
			resultsFileName := fmt.Sprintf("steelresults/%s-%s-results.yaml", slug.Make(tc.name), slug.Make(operationInfo.name))
			if operationInfo.resultsFileName != "" {
				resultsFileName = "steelresults/" + operationInfo.resultsFileName
			}

			if os.Getenv("REGENERATE_STEEL_RESULTS") == "true" {
				err := os.WriteFile(resultsFileName, []byte("---\n"+string(actual)), 0o600)
				require.NoError(t, err)
				return
			}

			expected, err := os.ReadFile(resultsFileName)
			require.NoError(t, err)

			// Compare the actual and expected results.
			require.Equal(t, string(expected), "---\n"+string(actual))

			if !lookupResourcesOperations[operationInfo.operationName] {
				return
			}

			// The LR2 engine must return the same results, from the same dispatch cache.
			lr2Result, err := handler(operationInfo.arguments, lr2Clients)
			require.NoError(t, err)

			lr2Actual, err := yamlv3.Marshal(lr2Result)
			require.NoError(t, err)
			require.Equal(t, string(expected), "---\n"+string(lr2Actual), "LR2 results differ")
		})
	}
}
