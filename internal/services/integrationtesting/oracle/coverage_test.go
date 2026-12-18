package oracle

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/schemadsl/compiler"
	"github.com/authzed/spicedb/pkg/schemadsl/input"
	"github.com/authzed/spicedb/pkg/tuple"
)

func TestCheckCoverage(t *testing.T) {
	tcs := []struct {
		name   string
		params string
		expr   string
		// context is written on the relationship; parameters it leaves out are open.
		context string
		// refused is the expression the error must quote, or "" if the caveat is covered.
		refused string
	}{
		{name: "int with literal", params: "x int", expr: "x < 42"},
		{name: "uint with literal", params: "x uint", expr: "x >= 42"},
		{name: "two parameters", params: "count uint, limit uint", expr: "count < limit"},
		{name: "double with literal", params: "d double", expr: "d >= 1.5"},
		{name: "string equality", params: "s string", expr: `s == "a"`},
		{name: "string membership", params: "s string", expr: `s in ["a", "b"]`},
		{name: "int membership", params: "x int", expr: "x in [1, 2]"},
		{name: "timestamp", params: "t timestamp", expr: `t < timestamp("2020-01-01T00:00:00Z")`},
		{name: "bool anywhere", params: "b bool, x int", expr: "b ? x > 1 : x < 0"},
		{name: "combined", params: "x int, s string", expr: `x > 1 && (s == "a" || x == 7)`},
		{
			name: "arithmetic on a set parameter", params: "x int, y int", expr: "x + 1 < 3 && y == 2",
			context: `{"x": 1}`, // only y is open
		},
		{
			name: "comprehension variable shadows a parameter", params: "x int, l list<int>",
			expr: "l.exists(x, x + 1 > 2) && x < 3", context: `{"l": [1]}`,
		},

		{name: "arithmetic", params: "count int, limit int", expr: "count + 5 < limit", refused: "count + 5"},
		{
			name: "compared with arithmetic on a set parameter", params: "x int, y int", expr: "x + 1 < y",
			context: `{"x": 1}`, refused: "x + 1 < y",
		},
		{name: "compared with a conditional", params: "b bool, x int", expr: "(b ? 1 : 2) == x", refused: "(b ? 1 : 2) == x"},
		{name: "string ordering", params: "s string", expr: `s < "m"`, refused: `s < "m"`},
		{name: "member function", params: "s string", expr: `s.startsWith("a")`, refused: `s.startsWith("a")`},
		{name: "conditional", params: "b bool, x int", expr: "(b ? x : 2) > 1", refused: "b ? x : 2"},
		{name: "membership in a non-literal list", params: "x int, y int", expr: "x in [y]", refused: "x in [y]"},
		{name: "parameter of another kind", params: "x int, s string", expr: "string(x) == s", refused: "string(x)"},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := compiler.Compile(compiler.InputSchema{
				Source: input.Source("schema"),
				SchemaString: fmt.Sprintf(`
caveat cav(%s) {
  %s
}

definition user {}

definition doc {
  relation viewer: user with cav
}`, tc.params, tc.expr),
			}, compiler.AllowUnprefixedObjectType())
			require.NoError(t, err)

			caveat := "[cav]"
			if tc.context != "" {
				caveat = "[cav:" + tc.context + "]"
			}
			rels := []tuple.Relationship{tuple.MustParse("doc:1#viewer@user:a" + caveat)}

			_, err = newCaveatEnv(compiled.CaveatDefinitions, rels)
			if tc.refused == "" {
				require.NoError(t, err)
				return
			}
			var unsupported UnsupportedError
			require.ErrorAs(t, err, &unsupported)
			require.Contains(t, unsupported.Reason, "`"+tc.refused+"`")
		})
	}
}
