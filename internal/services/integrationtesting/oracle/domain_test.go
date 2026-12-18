//go:build oracle

package oracle_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/services/integrationtesting/consistencytestutil"
	"github.com/authzed/spicedb/internal/services/integrationtesting/oracle"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/datalayer"
	dispatchv1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/validationfile"
)

const parametersComparedFile = `
schema: |+
  definition user {}

  caveat write_limit(limit uint, count uint) {
    count < limit
  }

  definition role {
    relation member: user
  }

  definition database {
    relation writer: role#member with write_limit
    permission write = writer
  }

relationships: |
  database:listings#writer@role:default#member[write_limit]
  role:default#member@user:bob
`

// TestParametersComparedWithEachOther covers a caveat that compares two open parameters
// with each other, with no literals anywhere. The worlds must still reach both outcomes:
// count < limit grants, and count >= limit does not.
func TestParametersComparedWithEachOther(t *testing.T) {
	clingo := requireClingo(t)

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, time.Second, memdb.DisableGC)
	require.NoError(t, err)
	dl := datalayer.NewDataLayer(ds)
	ctx := datalayer.ContextWithHandle(t.Context())
	require.NoError(t, datalayer.SetInContext(ctx, dl))

	populated, revision, err := validationfile.PopulateFromFilesContents(ctx, dl, caveattypes.Default.TypeSet,
		map[string][]byte{"file.yaml": []byte(parametersComparedFile)})
	require.NoError(t, err)

	result, err := oracle.Compute(ctx, clingo, populated, time.Now(), oracle.WithLogger(t))
	require.NoError(t, err)

	dispatcher := consistencytestutil.CreateDispatcherForTesting(t, false)
	resource := tuple.ONR("database", "listings", "write")
	subject := tuple.ONR("user", "bob", tuple.Ellipsis)

	fromCheck, err := check(ctx, dispatcher, revision, resource, subject, nil)
	require.NoError(t, err)
	require.Equal(t, dispatchv1.ResourceCheckResult_CAVEATED_MEMBER, fromCheck)
	require.Equal(t, oracle.Caveated, result.Membership(resource, subject))

	for index, world := range result.Worlds {
		require.Equal(t, checkInWorld(ctx, t, dispatcher, revision, resource, subject, world),
			result.HoldsIn(resource, subject, index), "world %v", world)
	}
}
