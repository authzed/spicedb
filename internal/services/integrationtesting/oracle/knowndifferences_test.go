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

var knownDifferences = []knownDifference{
	{
		file:         "caveatedintersectionarrow.yaml",
		relationship: "resource:negativeteam#view_by_all@user:tom",
		reason: "the oracle drops a left-hand relationship of .all() whose caveat fails, " +
			"while SpiceDB keeps it and ANDs its caveat into the result, so a failed " +
			"caveat on any left-hand relationship fails the whole .all()",
	},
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
