//go:build oracle

package oracle_test

import (
	"testing"

	"github.com/authzed/spicedb/pkg/tuple"
)

// knownDifference is an answer on which the oracle and SpiceDB are known to disagree,
// because they model something differently and it is not yet decided which is right.
type knownDifference struct {
	// file is the validation file, as named in testconfigs.
	file string

	// relationship is the resource and subject, e.g. "resource:doc#view@user:tom".
	relationship string

	// reason explains the difference.
	reason string
}

// allArrowFailedCaveat is the difference in how .all() treats a left-hand relationship
// whose caveat fails. The oracle drops the relationship, as it does everywhere, and answers
// from the others. SpiceDB keeps it and ANDs its caveat into the result, so a failed caveat
// on any left-hand relationship fails the whole .all(). For example, with
//
//	permission read = owner.all(read)
//	document:a#owner@group:a[equals]
//	document:a#owner@group:b[equals:{"required":""}]
//
// in a world where actual is not "", the oracle answers from group:a alone, while SpiceDB
// still counts group:b, whose caveat fails.
const allArrowFailedCaveat = "the oracle drops a left-hand relationship of .all() whose " +
	"caveat fails, while SpiceDB keeps it and ANDs its caveat into the result"

var knownDifferences = []knownDifference{
	{
		file:         "caveatedintersectionarrow.yaml",
		relationship: "resource:negativeteam#view_by_all@user:tom",
		reason:       allArrowFailedCaveat,
	},
}

// knownGeneratedDifferences are the validation files whose schemas let generated data reach
// a known difference, keyed by file name. TestGeneratedDataAgreesWithOracle skips them,
// because generated data cannot be matched against a fixed relationship.
var knownGeneratedDifferences = map[string]string{
	"caveatedintersectionarrow.yaml":               allArrowFailedCaveat,
	"multibranchcaveatwithintersectionarrows.yaml": allArrowFailedCaveat,
}

// skipKnownDifference reports whether the answer for the resource and subject is a known
// difference, logging it if so. When agree is true, the answers being compared match, so
// the difference is gone and the entry should be removed: that is an error.
func skipKnownDifference(t *testing.T, fileName string, resource, subject tuple.ObjectAndRelation, agree bool) bool {
	t.Helper()
	relationship := tuple.MustString(tuple.Relationship{
		RelationshipReference: tuple.RelationshipReference{Resource: resource, Subject: subject},
	})
	for _, known := range knownDifferences {
		if known.file != fileName || known.relationship != relationship {
			continue
		}
		if agree {
			t.Errorf("known difference %s no longer differs; remove it from knownDifferences", relationship)
		} else {
			t.Logf("known difference: %s: %s", relationship, known.reason)
		}
		return true
	}
	return false
}
