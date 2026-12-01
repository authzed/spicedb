# Remote dispatch and secondary strategies

`clusterDispatcher` sends dispatches to peer SpiceDB nodes. A request can also go to
**secondary dispatchers**: named upstreams, chosen per request by a CEL expression
(`--experimental-dispatch-secondary-upstream-exprs`). The expression also chooses the
**strategy** used to race the secondaries against the primary.

## Expressions

An expression evaluates to a list of secondary names, or to a strategy function call:

```cel
['tiger']                                      // a plain list: hedged
hedged(['tiger'])                              // the same, explicitly
hedged(['tiger'], duration('5ms'))             // hedged, with this query's delay capped at 5ms
prefer_secondary(['tiger'], duration('50ms'))  // the primary waits for failure or the deadline
prefer_primary()                               // primary only: the same as hedged([])

// CEL requires both branches of a conditional to have the same type: once one branch calls a
// strategy function, the other must too.
request.resource_relation.namespace == 'document'
  ? prefer_secondary(['tiger'], duration('50ms'))
  : prefer_primary()
```

Unknown functions, wrong argument types, and literal durations of zero or less (or malformed)
are rejected when the expression is parsed, at startup. A duration computed from the request is
checked when the expression is evaluated: if it is invalid, the request goes to the primary
only, a warning is logged, and `remote_dispatch_expr_eval_errors_total` is incremented. A cursor
produced by a secondary locks its continuations to that secondary, and the expression is not
evaluated for them.

## Strategies

| | `hedged(list[, maxDelay])` | `prefer_secondary(list, deadline)` |
|---|---|---|
| Secondaries start | immediately | immediately |
| Primary starts after | `min(p90 of secondary first-result latency, cap)` | `deadline` |
| Primary released early when | **any** secondary fails | **all** secondaries have failed |
| Winner | first result | first result |
| Optimizes for | latency | primary offload |

For `hedged`, `cap` is `maxDelay` if given, otherwise the largest
`--experimental-dispatch-secondary-maximum-primary-hedging-delays` value among the selected
secondaries. Until 10 samples exist, the primary waits a fixed starting delay of 1ms, whatever
the cap. For relations a secondary reported as unsupported, it doesn't wait at all.

`prefer_primary()` takes no arguments and sends the request to the primary only, exactly like
`hedged([])`. There is no race, so it has no options and is not counted in
`remote_dispatch_secondary_strategy_total`.

The duration means different things in each function. In `hedged` it is an upper **cap** on an
adaptive delay, so the primary usually starts much earlier. In `prefer_secondary` it is a fixed
**deadline**. When the deadline passes, the secondaries keep running and race the primary.

With either strategy, a request fails only once every participant has failed: a failed primary
waits for the secondaries, which may answer. One exception, for Check only: when the primary
fails because of the request itself (invalid argument, failed precondition such as an unknown
definition, out of range, or the maximum dispatch depth exceeded), the secondaries would fail
the same way, so the error is returned at once (`isRequestError` in [race.go](race.go)).

## Design

A race is split into mechanism and policy:

- **Engine** (`runRace` and `runUnaryRace`, [race.go](race.go)): goroutines, contexts, streams,
  buffering, choosing a single winner, publishing, cursor tagging and cancellation. Every
  request type uses it; Check goes through a one-message adapter (`unaryReceiver`).
- **Policy** (`racePolicy`, [strategy.go](strategy.go)): the decisions at each point of a
  participant's lifecycle: when it may start, when it may claim the win (`readyToClaim`, which
  may block until the participant's context is done), and which error to return when nobody
  won. It is created per request by a `secondaryStrategy`, the value a CEL strategy function
  returns. `basePolicy` holds the defaults; strategies embed it and override only what they
  change. A policy that needs the results themselves also implements `resultObserver`; the
  engine checks for it once per race, so the others pay nothing per result.

What races learn lives in `raceStats` ([stats.go](stats.go)): the secondaries' first-result
latency digest and the relations they reported as unsupported. The engine records into it for
every strategy, so all traffic trains the statistics `hedged` reads. Successes are recorded in a
goroutine of their own, off the dispatch's critical path.

A race ends in one of two ways:

- **Streaming** (`runRace`, for LookupResources and LookupSubjects): the winner keeps
  streaming after it wins. Each participant has its own context, the losers are canceled as
  soon as there is a winner, and the race returns once every participant has exited, so none
  outlives the stream.
- **Unary** (`runUnaryRace`, for Check): the winner holds its whole result when it wins. The
  participants share the caller's context, the race returns as soon as the winner has exited,
  and the losers stop when the caller cancels that context, exiting in the background.

Check with secondaries is on the hot path; `BenchmarkSecondaryDispatching` guards it. Compare
runs at a fixed `-benchtime`, because the latency digest's cost grows with the iteration count.
Three details matter, each commented where it is implemented:

- participant goroutines keep a shallow stack (the stack rule above `traceDispatcher`);
- the winner signals the caller as its very last action (`runAndReport`);
- per-request-kind metric children are resolved once ([metrics.go](metrics.go)).

## Adding a strategy

1. Create `strategy_<name>.go` with a `secondaryStrategy` value type, a policy embedding
   `basePolicy`, and a `strategyDescriptor` declaring its CEL function.
2. Add the descriptor to `registeredStrategies` in [expr.go](expr.go).
3. Test the policy by calling its methods directly, with `testing/synctest` for anything
   time-based, and add a case per request kind to
   [strategy_integration_test.go](strategy_integration_test.go).

## External strategies

Programs that embed SpiceDB add strategies without changing this package, through the public
[`pkg/dispatch/secondary`](../../../pkg/dispatch/secondary) package:

1. Implement `secondary.Strategy`, whose `NewPolicy` returns a `secondary.Policy` per race.
   Embed `secondary.BasePolicy` to keep the default decisions, and implement
   `secondary.ResultObserver` only if the policy needs the participants' results: policies that
   don't are never given them.
2. Declare a `secondary.Function`: its CEL name, the request kinds it supports (`Methods`, nil for
   all), and the `Strategy`. Expressions call it as `name(['secondary', ...])`.
3. Add it to `server.Config.DispatchSecondaryStrategies` before the server starts.

Registration is checked at startup: a function without a `Strategy`, a name that is not callable
from CEL (not an identifier, or a reserved word), a name that already names a function (a
built-in strategy, a CEL function such as `duration`, or another registered one), and a call from
a request kind not in `Methods` all fail startup. External strategies run on the same engine as the
built-in ones, through an adapter ([strategy_external.go](strategy_external.go)) that the
built-in strategies don't go through. Their races are counted in
`remote_dispatch_secondary_strategy_total` under the function's name.

## Strategy overrides

With `--experimental-dispatch-secondary-allow-strategy-override`, an API request can replace the
configured expressions with its own, for itself and every dispatch it causes, by setting the
`io.spicedb.dispatchstrategy` header (`requestmeta.WithDispatchStrategy` in authzed-go, or zed's
`--dispatch-strategy`):

```cel
prefer_secondary(['tiger'], duration('50ms'))
```

An override is an expression like the configured ones, except that it cannot reference
`request`: it is the same for every dispatch of a request, so it evaluates to one plan per
request kind, computed once and cached ([override.go](override.go)).

The API validates the override before running the request
([`internal/middleware/dispatchstrategy`](../../middleware/dispatchstrategy)). It must
parse and evaluate for every request kind the API method dispatches (LookupResources dispatches
`lookupresources` and `check`), name only configured secondaries, and be at most 4096 bytes long.
Otherwise, or when overrides are disabled, or when the method dispatches nothing that supports
secondaries or is served by the query plan engine (`--experimental-query-plan`), which dispatches to
the primary only, the request fails with `InvalidArgument`. The override then travels with the
request as gRPC metadata: dispatch clients forward it to the nodes they dispatch to, and
`branchContext` keeps it in the contexts it detaches. Every node that dispatches applies it, so the
whole request uses it. A node with overrides disabled neither applies nor forwards it, so that its
dispatches do not pay for looking it up. A node that cannot resolve an override it receives, such as
one configured with different secondaries, uses its configured expression and counts the failure in
`remote_dispatch_expr_eval_errors_total`.

An override changes only how a dispatch is raced, so:

- a dispatch answered from the dispatch cache never reaches the race. Concurrent identical
  dispatches are merged only if they carry the same override, so one request never runs with
  another's;
- a continuation locked to the secondary that produced its cursor ignores the override;
- with `prefer_secondary`, each node the primary handles waits again for its own secondaries, so
  a deep request may wait up to the deadline once per level. Keep override deadlines short;
- races record secondary latencies and errors per request kind, whatever their strategy, and
  `hedged` derives its delay from them. Traffic an override sends to secondaries therefore also
  changes the hedging delay of configured strategies.

## Metrics

All are prefixed with `spicedb_dispatch_`:

- `remote_dispatch_handler_total{request_kind, handler_name}`: which participant won.
- `remote_dispatch_secondary_strategy_total{rpc, strategy, source}`: dispatches that had
  secondaries, by strategy (`hedged`, `prefer_secondary`, or `cursor_locked` for continuations
  pinned to a secondary), and by source: `override` if the strategy came from the request's
  strategy override, `config` otherwise.
- `remote_dispatch_prefer_secondary_primary_release_total{rpc, reason}`: why a
  `prefer_secondary` primary started (`deadline` or `secondaries_failed`).
- `remote_dispatch_primary_total{cancelled, rpc}`: whether a scheduled primary ran.
- `remote_dispatch_expr_eval_errors_total{rpc}`: dispatches whose expression failed to evaluate
  and went to the primary only, and dispatches whose strategy override this node could not
  resolve and that used the configured expression instead.
- `remote_dispatch_hedge_wait_duration_seconds` and `..._hedge_actual_wait_duration_seconds`:
  computed and actual primary wait, `hedged` only.

For example:

- share of dispatches answered by each participant:
  `sum by (handler_name) (rate(spicedb_dispatch_remote_dispatch_handler_total[5m]))`
- how often `prefer_secondary`'s deadline fires:
  `rate(spicedb_dispatch_remote_dispatch_prefer_secondary_primary_release_total{reason="deadline"}[5m])
  / rate(spicedb_dispatch_remote_dispatch_secondary_strategy_total{strategy="prefer_secondary"}[5m])`
