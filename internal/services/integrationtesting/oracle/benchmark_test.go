package oracle_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/services/integrationtesting/consistencytestutil"
	"github.com/authzed/spicedb/internal/services/integrationtesting/oracle"
	"github.com/authzed/spicedb/internal/services/integrationtesting/testconfigs"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/validationfile"
)

// BenchmarkExpectedAnswers compares the two ways of computing the expected answers for a
// validation file: the accessibility set, which runs SpiceDB's own check for every resource,
// permission and subject, and the oracle, which builds an answer set program and solves it
// with clingo. Loading the file into the datastore is not timed.
//
// Each iteration of the accessibility set creates a dispatcher that is only closed when the
// benchmark ends, so run with a fixed iteration count, e.g.:
//
//	SPICEDB_CLINGO=clingo go test ./internal/services/integrationtesting/oracle/ \
//		-run '^$' -bench BenchmarkExpectedAnswers -benchtime 5x -count 6
func BenchmarkExpectedAnswers(b *testing.B) {
	clingo := oracle.ClingoFromEnv()
	if clingo == nil {
		b.Skip("clingo not found; install it or set SPICEDB_CLINGO")
	}

	fileNames, err := testconfigs.List()
	require.NoError(b, err)

	for _, fileName := range fileNames {
		b.Run(fileName, func(b *testing.B) {
			contents, err := testconfigs.FS.ReadFile(fileName)
			require.NoError(b, err)

			ctx, ds, populated := populateForBenchmark(b, contents)

			// Skip files the oracle cannot answer, so both sides cover the same files.
			now := time.Now()
			_, err = oracle.Compute(ctx, clingo, populated, now)
			if _, ok := errors.AsType[oracle.UnsupportedError](err); ok {
				b.Skip(err)
			}
			if _, ok := errors.AsType[oracle.NoUniqueModelError](err); ok {
				b.Skip(err)
			}
			require.NoError(b, err)

			b.Run("accessibilityset", func(b *testing.B) {
				for b.Loop() {
					consistencytestutil.BuildAccessibilitySet(b, ctx, populated, ds)
				}
			})

			b.Run("oracle", func(b *testing.B) {
				for b.Loop() {
					_, err := oracle.Compute(ctx, clingo, populated, now)
					require.NoError(b, err)
				}
			})
		})
	}
}

func populateForBenchmark(b *testing.B, contents []byte) (context.Context, datastore.Datastore, *validationfile.PopulatedValidationFile) {
	ds, err := dsfortesting.NewMemDBDatastoreForTesting(b, 0, time.Second, memdb.DisableGC)
	require.NoError(b, err)
	dl := datalayer.NewDataLayer(ds)
	ctx := datalayer.ContextWithHandle(b.Context())
	require.NoError(b, datalayer.SetInContext(ctx, dl))

	populated, _, err := validationfile.PopulateFromFilesContents(ctx, dl, caveattypes.Default.TypeSet,
		map[string][]byte{"file.yaml": contents})
	require.NoError(b, err)
	return ctx, ds, populated
}
