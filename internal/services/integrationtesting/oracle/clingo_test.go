//go:build oracle

package oracle_test

import (
	"testing"

	"github.com/authzed/spicedb/internal/services/integrationtesting/oracle"
)

// requireClingo returns the clingo to solve with. The oracle tests only build with the
// oracle tag, which is an explicit request to run them, so a missing clingo fails the test
// rather than skipping it: in CI, a skip would hide a broken install.
func requireClingo(tb testing.TB) oracle.Clingo {
	tb.Helper()
	clingo := oracle.ClingoFromEnv()
	if clingo == nil {
		tb.Fatal("clingo not found: install it (e.g. from ppa:potassco/stable) or set SPICEDB_CLINGO")
	}
	return clingo
}
