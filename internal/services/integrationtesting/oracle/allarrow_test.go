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
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/validationfile"
)

const allArrowSelfUsersetFile = `
schema: |+
  definition user {}

  definition folder {
    relation viewer: user
  }

  definition document {
    relation parent: folder
    permission view = parent.all(viewer)
  }

relationships: |
  document:doc#parent@folder:a
`

// TestAllArrowOverSelfUserset covers an .all() arrow whose subject is a userset that
// appears in no relationship, but that every left-hand object contains because every
// userset contains itself. The consistency tests only check subjects written in
// relationships, so they do not reach this case.
func TestAllArrowOverSelfUserset(t *testing.T) {
	clingo := oracle.ClingoFromEnv()
	if clingo == nil {
		t.Skip("clingo not found; install it or set SPICEDB_CLINGO")
	}

	ds, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, time.Second, memdb.DisableGC)
	require.NoError(t, err)
	dl := datalayer.NewDataLayer(ds)
	ctx := datalayer.ContextWithHandle(t.Context())
	require.NoError(t, datalayer.SetInContext(ctx, dl))

	populated, revision, err := validationfile.PopulateFromFilesContents(ctx, dl, caveattypes.Default.TypeSet,
		map[string][]byte{"file.yaml": []byte(allArrowSelfUsersetFile)})
	require.NoError(t, err)

	result, err := oracle.Compute(ctx, clingo, populated, time.Now(), oracle.WithLogger(t))
	require.NoError(t, err)

	dispatcher := consistencytestutil.CreateDispatcherForTesting(t, false)
	resource := tuple.ONR("document", "doc", "view")
	subject := tuple.ONR("folder", "a", "viewer")

	// Check is the reference: folder:a is doc's only parent, and folder:a#viewer contains
	// itself, so every parent grants the subject.
	require.True(t, checkInWorld(ctx, t, dispatcher, revision, resource, subject, nil),
		"check should grant %s to %s", tuple.StringONR(resource), tuple.StringONR(subject))
	require.Equal(t, oracle.Member, result.Membership(resource, subject))
}
