package graph

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/internal/datastore/dsfortesting"
	"github.com/authzed/spicedb/internal/datastore/memdb"
	"github.com/authzed/spicedb/internal/dispatch"
	"github.com/authzed/spicedb/internal/dispatch/caching"
	"github.com/authzed/spicedb/internal/dispatch/keys"
	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/internal/testfixtures"
	"github.com/authzed/spicedb/pkg/datalayer"
	"github.com/authzed/spicedb/pkg/datastore"
	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/tuple"
)

// cyclicGroupFolderSchema and cyclicGroupFolderRels define test fixtures with
// cyclic group memberships (a <-> b, s <-> s) and cyclic folder parents
// (f <-> f, z -> x <-> y), shared across Check, LookupResources, and LookupSubjects tests.
const cyclicGroupFolderSchema = `definition user {}

definition group {
	relation member: user | group#member
}

definition folder {
	relation parent: folder
	relation viewer: user | group#member
	permission view = viewer + parent->view
}`

var cyclicGroupFolderRels = []tuple.Relationship{
	tuple.MustParse("group:a#member@group:b#member"),
	tuple.MustParse("group:b#member@group:a#member"),
	tuple.MustParse("group:a#member@user:tom"),
	tuple.MustParse("group:s#member@group:s#member"),
	tuple.MustParse("group:s#member@user:sam"),
	tuple.MustParse("folder:f#parent@folder:f"),
	tuple.MustParse("folder:f#viewer@user:tom"),
	tuple.MustParse("folder:x#parent@folder:y"),
	tuple.MustParse("folder:y#parent@folder:x"),
	tuple.MustParse("folder:x#viewer@user:tom"),
	tuple.MustParse("folder:z#parent@folder:x"),
}

type cyclicDispatcherOptions struct {
	checkConcurrency uint16
	cached           bool
}

// newCyclicDispatcher sets up a datastore and graph dispatcher for testing,
// optionally wrapping sub-dispatches in a caching layer.
func newCyclicDispatcher(t *testing.T, schema string, rels []string, opts cyclicDispatcherOptions) (*cyclicChecker, func(string) string) {
	t.Helper()

	rawDS, err := dsfortesting.NewMemDBDatastoreForTesting(t, 0, 0, memdb.DisableGC)
	require.NoError(t, err)

	parsed := make([]tuple.Relationship, 0, len(rels))
	for _, r := range rels {
		parsed = append(parsed, tuple.MustParse(r))
	}
	ds, revision := testfixtures.DatastoreFromSchemaAndTestRelationships(t, rawDS, schema, parsed)

	params := MustNewDefaultDispatcherParametersForTesting()
	if opts.checkConcurrency != 0 {
		params.ConcurrencyLimits.Check = opts.checkConcurrency
	}

	var d dispatch.Dispatcher
	if opts.cached {
		cachingDispatcher, err := caching.NewCachingDispatcher(caching.DispatchTestCache(t), dispatch.MetricsOptions{}, &keys.CanonicalKeyHandler{})
		require.NoError(t, err)
		graphDispatcher, err := NewDispatcher(cachingDispatcher, params)
		require.NoError(t, err)
		cachingDispatcher.SetDelegate(graphDispatcher)
		d = cachingDispatcher
	} else {
		d, err = NewLocalOnlyDispatcher(params)
		require.NoError(t, err)
	}
	t.Cleanup(func() { _ = d.Close() })

	c := &cyclicChecker{t: t, ds: ds, revision: revision, dispatcher: d}
	return c, c.check
}

type cyclicChecker struct {
	t          *testing.T
	ds         datastore.Datastore
	revision   datastore.Revision
	dispatcher dispatch.Dispatcher
}

// check runs `resource#permission@subject` and returns HAS, NO, CAVEATED or
// "ERROR: <message>".
func (c *cyclicChecker) check(rel string) string {
	c.t.Helper()

	resourceAndPermission, subject, ok := strings.Cut(rel, "@")
	require.True(c.t, ok, "malformed check %q", rel)
	resource := tuple.MustParseONR(resourceAndPermission)
	subjectONR := tuple.MustParseSubjectONR(subject)

	ctx := log.Logger.WithContext(datalayer.ContextWithHandle(c.t.Context()))
	require.NoError(c.t, datalayer.SetInContext(ctx, datalayer.NewDataLayer(c.ds)))

	resp, err := c.dispatcher.DispatchCheck(ctx, &v1.DispatchCheckRequest{
		ResourceRelation: RR(resource.ObjectType, resource.Relation).ToCoreRR(),
		ResourceIds:      []string{resource.ObjectID},
		Subject:          subjectONR.ToCoreONR(),
		Metadata: &v1.ResolverMeta{
			AtRevision:     c.revision.String(),
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
		ResultsSetting: v1.DispatchCheckRequest_ALLOW_SINGLE_RESULT,
	})
	if err != nil {
		return "ERROR: " + err.Error()
	}

	result, ok := resp.ResultsByResourceId[resource.ObjectID]
	if !ok {
		return "NO"
	}
	switch result.Membership {
	case v1.ResourceCheckResult_MEMBER:
		return "HAS"
	case v1.ResourceCheckResult_CAVEATED_MEMBER:
		return "CAVEATED"
	default:
		return "NO"
	}
}

// TestCheckIndependentOfOperandOrder verifies that operand order in union and
// intersection permissions does not affect Check results when cyclic branches
// are evaluated serially.
func TestCheckIndependentOfOperandOrder(t *testing.T) {
	const schema = `
definition user {}

definition folder {
	relation parent: folder
	relation viewer: user
	permission union_loop_first = parent->union_loop_first + viewer
	permission union_loop_last = viewer + parent->union_loop_last
	permission inter_loop_first = parent->inter_loop_first & viewer
	permission inter_loop_last = viewer & parent->inter_loop_last
}`
	rels := []string{
		"folder:a#parent@folder:a",
		"folder:a#viewer@user:yes",
	}

	for _, tc := range []struct {
		first, last, want string
	}{
		{"folder:a#union_loop_first@user:yes", "folder:a#union_loop_last@user:yes", "HAS"},
		{"folder:a#inter_loop_first@user:no", "folder:a#inter_loop_last@user:no", "NO"},
	} {
		t.Run(tc.first, func(t *testing.T) {
			_, check := newCyclicDispatcher(t, schema, rels, cyclicDispatcherOptions{checkConcurrency: 1})
			require.Equal(t, tc.want, check(tc.last), "operand written last")
			require.Equal(t, tc.want, check(tc.first), "operand written first")
		})
	}
}

// loopChainFixture creates a node chain of length L ending with user:tom,
// attached to res:rL alongside a self-referential parent loop.
func loopChainFixture(lengths ...int) (string, []string) {
	const schema = `
definition user {}

definition node {
	relation link: node
	relation mem: user
	permission deep = mem + link->deep
}

definition res {
	relation start: node
	relation parent: res
	relation direct: user
	permission loop = parent->loop
	permission direct_or_loop = direct + loop
	permission loop_or_direct = loop + direct
	permission deep_or_loop = start->deep + loop
	permission loop_or_deep = loop + start->deep
	permission deep_and_loop = start->deep & loop
	permission loop_and_deep = loop & start->deep
}`

	var rels []string
	for _, l := range lengths {
		for i := range l {
			rels = append(rels, fmt.Sprintf("node:c%d_%d#link@node:c%d_%d", l, i, l, i+1))
		}
		rels = append(rels,
			fmt.Sprintf("node:c%d_%d#mem@user:tom", l, l),
			fmt.Sprintf("res:r%d#start@node:c%d_0", l, l),
			fmt.Sprintf("res:r%d#parent@res:r%d", l, l),
			fmt.Sprintf("res:r%d#direct@user:tom", l),
		)
	}
	return schema, rels
}

// TestCheckIndependentOfRequestHistory verifies that cached results from
// earlier checks on cyclic permissions do not change the outcome of subsequent checks.
func TestCheckIndependentOfRequestHistory(t *testing.T) {
	schema, rels := loopChainFixture(1)

	_, check := newCyclicDispatcher(t, schema, rels, cyclicDispatcherOptions{checkConcurrency: 1, cached: true})

	first := check("res:r1#loop_or_direct@user:tom")
	second := check("res:r1#direct_or_loop@user:tom")
	third := check("res:r1#loop_or_direct@user:tom")

	require.Equal(t, "HAS", second)
	require.Equal(t, third, first, "the same Check gave a different answer after another request")
	require.Equal(t, "HAS", first)
}
