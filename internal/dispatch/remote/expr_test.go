package remote

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	authzedv1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/middleware/dispatchstrategy"
	"github.com/authzed/spicedb/pkg/dispatch/secondary"
	corev1 "github.com/authzed/spicedb/pkg/proto/core/v1"
	dispatchv1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
)

func TestParseDispatchExpression(t *testing.T) {
	tcs := []struct {
		name          string
		expr          string
		expectedError string
	}{
		{
			"empty",
			"",
			"mismatched input '<EOF>'",
		},
		{
			"returns string",
			"'somestring'",
			"a list[string] value",
		},
		{
			"invalid expression",
			"a.b.c!d",
			"mismatched input '!'",
		},
		{
			"valid expression",
			"['prewarm']",
			"",
		},
		{
			"valid big expression",
			"request.resource_relation.namespace == 'foo' ? ['prewarm'] : []",
			"",
		},
		{
			"hedged",
			"hedged(['prewarm'])",
			"",
		},
		{
			"hedged with empty list",
			"hedged([])",
			"",
		},
		{
			"hedged with maximum delay",
			"hedged(['prewarm'], duration('5ms'))",
			"",
		},
		{
			"prefer_secondary",
			"prefer_secondary(['prewarm'], duration('50ms'))",
			"",
		},
		{
			"strategies in both branches",
			"request.resource_relation.namespace == 'foo' ? prefer_secondary(['prewarm'], duration('50ms')) : hedged(['prewarm'], duration('2ms'))",
			"",
		},
		{
			"unknown strategy",
			"hedgd(['prewarm'])",
			"undeclared reference to 'hedgd'",
		},
		{
			"strategy in one branch only",
			"request.resource_relation.namespace == 'foo' ? hedged(['prewarm']) : ['prewarm']",
			"no matching overload",
		},
		{
			"hedged with a string",
			"hedged('prewarm')",
			"no matching overload",
		},
		{
			"hedged with a non-duration delay",
			"hedged(['prewarm'], 5)",
			"no matching overload",
		},
		{
			"prefer_secondary without deadline",
			"prefer_secondary(['prewarm'])",
			"no matching overload",
		},
		{
			"mismatched branches get a hint",
			"request.resource_relation.namespace == 'foo' ? hedged(['prewarm']) : ['prewarm']",
			"hint: both branches of a conditional must have the same type",
		},
		{
			"bare empty list gets a hint",
			"[]",
			"use prefer_primary() to dispatch to the primary only",
		},
		{
			"literal zero hedged delay",
			"hedged(['prewarm'], duration('0s'))",
			"hedged: maximum delay must be positive, got 0s",
		},
		{
			"literal negative hedged delay",
			"hedged(['prewarm'], duration('-1s'))",
			"hedged: maximum delay must be positive, got -1s",
		},
		{
			"literal zero deadline",
			"prefer_secondary(['prewarm'], duration('0s'))",
			"prefer_secondary: deadline must be positive, got 0s",
		},
		{
			"literal negative deadline inside a conditional",
			"request.resource_relation.namespace == 'foo' ? prefer_secondary(['prewarm'], duration('-1ms')) : hedged(['prewarm'])",
			"prefer_secondary: deadline must be positive, got -1ms",
		},
		{
			"malformed literal deadline",
			"prefer_secondary(['prewarm'], duration('5'))",
			"prefer_secondary: invalid deadline duration('5')",
		},
		{
			"prefer_primary",
			"prefer_primary()",
			"",
		},
		{
			"prefer_primary alongside prefer_secondary",
			"request.resource_relation.namespace == 'foo' ? prefer_secondary(['prewarm'], duration('50ms')) : prefer_primary()",
			"",
		},
		{
			"prefer_primary takes no secondaries",
			"prefer_primary(['prewarm'])",
			"no matching overload",
		},
		{
			"computed durations are only checked at evaluation",
			"prefer_secondary(['prewarm'], duration('1s') - duration('1s'))",
			"",
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseDispatchExpression("somemethod", tc.expr)
			if tc.expectedError != "" {
				require.ErrorContains(t, err, tc.expectedError)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

type rar struct {
	request        *dispatchv1.DispatchCheckRequest
	expectedResult []string
	expectedError  string
}

func TestRunCheckDispatchExpr(t *testing.T) {
	tcs := []struct {
		name                string
		expr                string
		requestAndResponses []rar
	}{
		{
			"static",
			"['prewarm']",
			[]rar{
				{
					nil,
					[]string{"prewarm"},
					"",
				},
			},
		},
		{
			"basic",
			"request.resource_relation.namespace == 'somenamespace' ? ['prewarm'] : ['other']",
			[]rar{
				{
					&dispatchv1.DispatchCheckRequest{
						ResourceRelation: &corev1.RelationReference{
							Namespace: "somenamespace",
							Relation:  "somerelation",
						},
					},
					[]string{"prewarm"},
					"",
				},
				{
					&dispatchv1.DispatchCheckRequest{
						ResourceRelation: &corev1.RelationReference{
							Namespace: "anothernamespace",
							Relation:  "somerelation",
						},
					},
					[]string{"other"},
					"",
				},
			},
		},
		{
			"basic other branch",
			"request.resource_relation.namespace == 'somethingelse' ? ['prewarm'] : ['other']",
			[]rar{
				{
					&dispatchv1.DispatchCheckRequest{
						ResourceRelation: &corev1.RelationReference{
							Namespace: "somenamespace",
							Relation:  "somerelation",
						},
					},
					[]string{"other"},
					"",
				},
			},
		},
		{
			"invalid field",
			"request.resource_relation.invalidfield == 'somethingelse' ? ['prewarm'] : ['other']",
			[]rar{
				{
					&dispatchv1.DispatchCheckRequest{
						ResourceRelation: &corev1.RelationReference{
							Namespace: "somenamespace",
							Relation:  "somerelation",
						},
					},
					nil,
					"no such field 'invalidfield'",
				},
			},
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParseDispatchExpression("check", tc.expr)
			require.NoError(t, err)

			for _, rar := range tc.requestAndResponses {
				resp, err := runDispatchExpr(parsed, rar.request)
				if rar.expectedError != "" {
					require.ErrorContains(t, err, rar.expectedError)
				} else {
					require.Equal(t, rar.expectedResult, resp.secondaries)
					require.Equal(t, hedgedStrategy{}, resp.strategy)
				}

				// Run again and ensure the same result.
				resp, err = runDispatchExpr(parsed, rar.request)
				if rar.expectedError != "" {
					require.ErrorContains(t, err, rar.expectedError)
				} else {
					require.Equal(t, rar.expectedResult, resp.secondaries)
					require.Equal(t, hedgedStrategy{}, resp.strategy)
				}
			}
		})
	}
}

func TestRunDispatchExprStrategies(t *testing.T) {
	checkRequest := func(namespace string) *dispatchv1.DispatchCheckRequest {
		return &dispatchv1.DispatchCheckRequest{
			ResourceRelation: &corev1.RelationReference{Namespace: namespace, Relation: "view"},
		}
	}

	for _, tc := range []struct {
		name          string
		expr          string
		request       *dispatchv1.DispatchCheckRequest
		expected      dispatchPlan
		expectedError string
	}{
		{
			name:     "plain list is hedged",
			expr:     "['tiger']",
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: hedgedStrategy{}},
		},
		{
			name:     "hedged",
			expr:     "hedged(['tiger'])",
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: hedgedStrategy{}},
		},
		{
			name:     "hedged with empty list",
			expr:     "hedged([])",
			expected: dispatchPlan{secondaries: []string{}, strategy: hedgedStrategy{}},
		},
		{
			name:     "hedged with maximum delay",
			expr:     "hedged(['tiger'], duration('5ms'))",
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: hedgedStrategy{maxDelay: 5 * time.Millisecond}},
		},
		{
			// Literal durations are checked at parse time; computed ones only here.
			name:          "hedged with computed zero delay",
			expr:          "hedged(['tiger'], duration('1s') - duration('1s'))",
			expectedError: "hedged: maximum delay must be positive, got 0s",
		},
		{
			name:          "hedged with computed negative delay",
			expr:          "hedged(['tiger'], duration('0s') - duration('1s'))",
			expectedError: "hedged: maximum delay must be positive, got -1s",
		},
		{
			name:          "hedged with a non-string element",
			expr:          "hedged(dyn(['tiger', 1]))",
			expectedError: "expected a list of strings",
		},
		{
			name:     "prefer_secondary",
			expr:     "prefer_secondary(['tiger', 'lion'], duration('50ms'))",
			expected: dispatchPlan{secondaries: []string{"tiger", "lion"}, strategy: preferSecondaryStrategy{deadline: 50 * time.Millisecond}},
		},
		{
			name:     "prefer_primary is hedged([])",
			expr:     "prefer_primary()",
			expected: dispatchPlan{secondaries: []string{}, strategy: hedgedStrategy{}},
		},
		{
			name:          "prefer_secondary with computed zero deadline",
			expr:          "prefer_secondary(['tiger'], duration('1s') - duration('1s'))",
			expectedError: "prefer_secondary: deadline must be positive, got 0s",
		},
		{
			name:          "prefer_secondary with computed negative deadline",
			expr:          "prefer_secondary(['tiger'], duration('0s') - duration('1s'))",
			expectedError: "prefer_secondary: deadline must be positive, got -1s",
		},
		{
			name:     "strategy chosen by request, first branch",
			expr:     "request.resource_relation.namespace == 'document' ? prefer_secondary(['tiger'], duration('50ms')) : hedged(['tiger'])",
			request:  checkRequest("document"),
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: preferSecondaryStrategy{deadline: 50 * time.Millisecond}},
		},
		{
			name:     "strategy chosen by request, second branch",
			expr:     "request.resource_relation.namespace == 'document' ? prefer_secondary(['tiger'], duration('50ms')) : hedged(['tiger'])",
			request:  checkRequest("folder"),
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: hedgedStrategy{}},
		},
		{
			// A realistic expression must stay under the expression cost limit.
			name: "realistic expression within cost limit",
			expr: "request.resource_relation.namespace == 'document' && request.resource_relation.relation in ['view', 'edit'] " +
				"? prefer_secondary(['tiger'], duration('50ms')) " +
				": (request.resource_relation.namespace == 'folder' ? hedged(['tiger'], duration('2ms')) : hedged([]))",
			request:  checkRequest("document"),
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: preferSecondaryStrategy{deadline: 50 * time.Millisecond}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParseDispatchExpression("check", tc.expr)
			require.NoError(t, err)

			plan, err := runDispatchExpr(parsed, tc.request)
			if tc.expectedError != "" {
				require.ErrorContains(t, err, tc.expectedError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, plan)
		})
	}
}

func BenchmarkRunDispatchExpression(b *testing.B) {
	req := &dispatchv1.DispatchCheckRequest{
		ResourceRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
	}

	for _, expr := range []string{
		"['tiger']",
		"hedged(['tiger'])",
		"prefer_secondary(['tiger'], duration('50ms'))",
	} {
		b.Run(expr, func(b *testing.B) {
			parsed, err := ParseDispatchExpression("check", expr)
			require.NoError(b, err)

			b.ResetTimer()
			for b.Loop() {
				_, _ = runDispatchExpr(parsed, req)
			}
		})
	}
}

func TestPreferPrimaryEqualsHedgedEmpty(t *testing.T) {
	plans := make([]dispatchPlan, 0, 2)
	for _, expr := range []string{"prefer_primary()", "hedged([])"} {
		parsed, err := ParseDispatchExpression("check", expr)
		require.NoError(t, err)
		plan, err := runDispatchExpr(parsed, &dispatchv1.DispatchCheckRequest{})
		require.NoError(t, err)
		plans = append(plans, plan)
	}
	require.Equal(t, plans[1], plans[0])
}

func TestStrategyOverrides(t *testing.T) {
	lookupResourcesOnly := secondary.Function{Name: "lr_only", Methods: []string{"lookupresources"}, Strategy: basePolicyStrategy{}}
	overrides, err := NewStrategyOverrides([]string{"tiger", "other"}, lookupResourcesOnly)
	require.NoError(t, err)

	for _, tc := range []struct {
		name          string
		expr          string
		kinds         []string
		expected      dispatchPlan
		expectedError string
	}{
		{
			name:     "plain list is hedged",
			expr:     "['tiger']",
			kinds:    []string{"check"},
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: hedgedStrategy{}, override: true},
		},
		{
			name:     "prefer_secondary",
			expr:     "prefer_secondary(['tiger', 'other'], duration('50ms'))",
			kinds:    []string{"lookupresources", "check"},
			expected: dispatchPlan{secondaries: []string{"tiger", "other"}, strategy: preferSecondaryStrategy{deadline: 50 * time.Millisecond}, override: true},
		},
		{
			name:     "prefer_primary",
			expr:     "prefer_primary()",
			kinds:    []string{"lookupsubjects"},
			expected: dispatchPlan{secondaries: []string{}, strategy: hedgedStrategy{}, override: true},
		},
		{
			name:          "request is not available",
			expr:          "request.resource_relation.namespace == 'doc' ? ['tiger'] : []",
			kinds:         []string{"check"},
			expectedError: "undeclared reference to 'request'",
		},
		{
			name:          "unknown secondary",
			expr:          "hedged(['nope'])",
			kinds:         []string{"check"},
			expectedError: "unknown secondary dispatcher `nope`",
		},
		{
			// Validation evaluates the override, so it catches errors compilation cannot.
			name:          "computed non-positive duration",
			expr:          "prefer_secondary(['tiger'], duration('1s') - duration('1s'))",
			kinds:         []string{"check"},
			expectedError: "must be positive",
		},
		{
			name:          "kind without secondaries",
			expr:          "['tiger']",
			kinds:         []string{"expand"},
			expectedError: "does not support secondary dispatchers",
		},
		{
			name:     "external strategy for its kind",
			expr:     "lr_only(['tiger'])",
			kinds:    []string{"lookupresources"},
			expected: dispatchPlan{secondaries: []string{"tiger"}, strategy: externalStrategy{function: "lr_only", strategy: basePolicyStrategy{}}, override: true},
		},
		{
			name:          "external strategy for a kind the request also dispatches",
			expr:          "lr_only(['tiger'])",
			kinds:         []string{"lookupresources", "check"},
			expectedError: "lr_only: not supported in `check` expressions",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := overrides.Validate(tc.expr, tc.kinds...)
			if tc.expectedError != "" {
				require.ErrorContains(t, err, tc.expectedError)
				return
			}
			require.NoError(t, err)

			for _, kind := range tc.kinds {
				plan, err := overrides.plan(kind, tc.expr)
				require.NoError(t, err)
				require.Equal(t, tc.expected, plan)
			}
		})
	}
}

func TestStrategyOverridesCacheEvicts(t *testing.T) {
	overrides, err := NewStrategyOverrides([]string{"tiger"})
	require.NoError(t, err)

	var newest overrideKey
	for i := range maxCachedOverrides + 1 {
		newest = overrideKey{requestKind: "check", expr: fmt.Sprintf("hedged(['tiger'], duration('%dms'))", i+1)}
		plan, err := overrides.plan(newest.requestKind, newest.expr)
		require.NoError(t, err)
		require.Equal(t, hedgedStrategy{maxDelay: time.Duration(i+1) * time.Millisecond}, plan.strategy)
	}

	// Clients choose the overrides, so a full cache must make room for new ones rather than
	// keep the first ones it saw for good.
	require.Len(t, overrides.plans, maxCachedOverrides)
	_, cached := overrides.plans[newest]
	require.True(t, cached, "the newest override was not cached")
}

func TestStrategyOverridesRejectLongExpressions(t *testing.T) {
	overrides, err := NewStrategyOverrides([]string{"tiger"})
	require.NoError(t, err)

	const expr = "['tiger']"
	padded := func(length int) string { return expr + strings.Repeat(" ", length-len(expr)) }

	require.NoError(t, overrides.Validate(padded(maxOverrideLength), "check"))
	require.ErrorContains(t, overrides.Validate(padded(maxOverrideLength+1), "check"), "longer than")
}

func TestOverrideRequestKindsSupportSecondaries(t *testing.T) {
	for _, method := range []string{
		authzedv1.PermissionsService_CheckPermission_FullMethodName,
		authzedv1.PermissionsService_CheckBulkPermissions_FullMethodName,
		authzedv1.ExperimentalService_BulkCheckPermission_FullMethodName,
		authzedv1.PermissionsService_LookupResources_FullMethodName,
		authzedv1.PermissionsService_LookupSubjects_FullMethodName,
	} {
		kinds, ok := dispatchstrategy.RequestKinds(method)
		require.True(t, ok, method)
		for _, kind := range kinds {
			require.Contains(t, supportsSecondaries, kind, method)
		}
	}
}
