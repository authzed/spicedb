//go:build oracle

package oracle

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSolveTellsResultsFromErrors requires solve to report a paradox or an ambiguity only
// when clingo proves one, and every other outcome, such as a program that does not parse,
// as an error.
func TestSolveTellsResultsFromErrors(t *testing.T) {
	clingo := ClingoFromEnv()
	if clingo == nil {
		t.Fatal("clingo not found: install it (e.g. from ppa:potassco/stable) or set SPICEDB_CLINGO")
	}
	const answer = `answer("0","doc","1","view","user","tom","...").`

	tcs := []struct {
		name    string
		program string
		models  int // the models of a NoUniqueModelError, or -1 for a unique model
		err     string
	}{
		{name: "unique", program: answer, models: -1},
		{name: "unsatisfiable", program: answer + " :- " + answer[:len(answer)-1] + ".", models: 0},
		{name: "ambiguous", program: answer[:len(answer)-1] + " :- not other. other :- not " + answer[:len(answer)-1] + ".", models: 2},
		{name: "does not parse", program: "bogus(", err: "parsing failed"},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			model, _, err := clingo.solve(t.Context(), tc.program)
			var noUnique NoUniqueModelError
			switch {
			case tc.err != "":
				require.Error(t, err)
				require.False(t, errors.As(err, &noUnique), "a solver error must not be reported as %v", err)
				require.ErrorContains(t, err, tc.err)
			case tc.models < 0:
				require.NoError(t, err)
				require.Len(t, model, 1)
			default:
				require.ErrorAs(t, err, &noUnique)
				require.Equal(t, tc.models, noUnique.Models)
			}
		})
	}

	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, err := clingo.solve(ctx, answer)
		require.ErrorIs(t, err, context.Canceled)
	})
}
