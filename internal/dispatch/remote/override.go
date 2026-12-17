package remote

import (
	"fmt"
	"slices"
	"sync"

	"github.com/authzed/cel-go/cel"

	"github.com/authzed/spicedb/internal/middleware/dispatchstrategy"
	"github.com/authzed/spicedb/pkg/dispatch/secondary"
)

// maxCachedOverrides bounds the plans StrategyOverrides keeps. Overrides come from clients, so
// the number of distinct ones is not bounded by the configuration: a full cache evicts a plan
// at random to make room for a new one, so that the first overrides seen cannot fill it for good.
const maxCachedOverrides = 1024

// maxOverrideLength bounds, in bytes, the overrides StrategyOverrides accepts. Together with
// maxCachedOverrides it bounds the memory of the cache; it also bounds the header every dispatch
// of the request carries.
const maxOverrideLength = 4096

// StrategyOverrides resolves the strategy overrides requests carry: secondary dispatch
// expressions that replace the configured ones for a request and every dispatch it causes (see
// package dispatchstrategy).
//
// An override is a dispatch expression that cannot reference `request`, so it evaluates to the
// same plan for every dispatch of a request kind. That plan is computed once, when the override
// is validated, and kept: dispatches only look it up.
type StrategyOverrides struct {
	env         *cel.Env
	strategies  []strategyDescriptor
	secondaries []string

	mu    sync.RWMutex
	plans map[overrideKey]dispatchPlan // GUARDED_BY(mu)
}

type overrideKey struct {
	requestKind string
	expr        string
}

var _ dispatchstrategy.Validator = (*StrategyOverrides)(nil)

// NewStrategyOverrides returns the overrides of a dispatcher with the given secondaries.
// functions adds strategy functions registered by a program that embeds SpiceDB to the built-in
// ones, as for ParseDispatchExpression.
func NewStrategyOverrides(secondaries []string, functions ...secondary.Function) (*StrategyOverrides, error) {
	env, strategies, err := newDispatchEnv(functions)
	if err != nil {
		return nil, err
	}

	return &StrategyOverrides{
		env:         env,
		strategies:  strategies,
		secondaries: secondaries,
		plans:       make(map[overrideKey]dispatchPlan),
	}, nil
}

// Validate implements dispatchstrategy.Validator: expr must parse and evaluate as the dispatch
// expression of every one of the request kinds, and name only configured secondaries.
func (o *StrategyOverrides) Validate(expr string, requestKinds ...string) error {
	for _, kind := range requestKinds {
		if _, err := o.plan(kind, expr); err != nil {
			return err
		}
	}
	return nil
}

// plan returns the plan of the override expr for dispatches of a request kind.
func (o *StrategyOverrides) plan(requestKind, expr string) (dispatchPlan, error) {
	if len(expr) > maxOverrideLength {
		return dispatchPlan{}, fmt.Errorf("the override is longer than %d bytes", maxOverrideLength)
	}

	key := overrideKey{requestKind: requestKind, expr: expr}

	o.mu.RLock()
	plan, ok := o.plans[key]
	o.mu.RUnlock()
	if ok {
		return plan, nil
	}

	// Failures are not cached: the API rejects overrides that fail on the node that serves the
	// request, so only nodes configured differently from it fail on overrides they are forwarded.
	plan, err := o.resolve(requestKind, expr)
	if err != nil {
		return dispatchPlan{}, err
	}

	o.mu.Lock()
	if _, ok := o.plans[key]; !ok && len(o.plans) >= maxCachedOverrides {
		// Map iteration starts at a random entry.
		for evicted := range o.plans {
			delete(o.plans, evicted)
			break
		}
	}
	o.plans[key] = plan
	o.mu.Unlock()
	return plan, nil
}

func (o *StrategyOverrides) resolve(requestKind, expr string) (dispatchPlan, error) {
	if !slices.Contains(supportsSecondaries, requestKind) {
		return dispatchPlan{}, fmt.Errorf("request kind `%s` does not support secondary dispatchers", requestKind)
	}

	prg, err := compileDispatchExpression(o.env, o.strategies, requestKind, expr)
	if err != nil {
		return dispatchPlan{}, err
	}

	plan, err := evalDispatchProgram(prg, cel.NoVars())
	if err != nil {
		return dispatchPlan{}, err
	}

	for _, name := range plan.secondaries {
		if !slices.Contains(o.secondaries, name) {
			return dispatchPlan{}, fmt.Errorf("unknown secondary dispatcher `%s`", name)
		}
	}

	plan.override = true
	return plan, nil
}
