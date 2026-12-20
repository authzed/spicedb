package singleflight

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"resenje.org/singleflight"

	"github.com/authzed/spicedb/internal/dispatch"
	"github.com/authzed/spicedb/internal/dispatch/keys"
	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/internal/middleware/dispatchstrategy"
	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
)

var (
	singleFlightCount       = promauto.NewCounterVec(singleFlightCountConfig, []string{"method", "shared"})
	singleFlightCountConfig = prometheus.CounterOpts{
		Namespace: "spicedb",
		Subsystem: "dispatch",
		Name:      "single_flight_total",
		Help:      "total number of dispatch requests that were single flighted",
	}
)

func New(delegate dispatch.Dispatcher, handler keys.Handler, opts ...Option) dispatch.Dispatcher {
	d := &Dispatcher{
		delegate:   delegate,
		keyHandler: handler,
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// Option configures a Dispatcher.
type Option func(*Dispatcher)

// WithStrategyOverrides makes dispatches share a flight only if they carry the same strategy
// override (see package dispatchstrategy). Without it, dispatches share a flight whatever their
// override, and no dispatch pays for looking it up: use it only where overrides are enabled.
func WithStrategyOverrides() Option {
	return func(d *Dispatcher) { d.strategyOverrides = true }
}

type Dispatcher struct {
	delegate          dispatch.Dispatcher
	keyHandler        keys.Handler
	strategyOverrides bool

	checkGroup     singleflight.Group[string, *v1.DispatchCheckResponse]
	expandGroup    singleflight.Group[string, *v1.DispatchExpandResponse]
	planCheckGroup singleflight.Group[string, []*v1.DispatchQueryPlanResponse]
}

func (d *Dispatcher) DispatchCheck(ctx context.Context, req *v1.DispatchCheckRequest) (*v1.DispatchCheckResponse, error) {
	key, err := d.keyHandler.CheckDispatchKey(ctx, req)
	if err != nil {
		return &v1.DispatchCheckResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}},
			status.Error(codes.Internal, "unexpected DispatchCheck error")
	}

	keyString := hex.EncodeToString(key)

	// this is in place so that upgrading to a SpiceDB version with traversal bloom does not cause dispatch failures
	// if this is observed frequently it suggests a callsite is missing setting the bloom filter.
	// Since there is no bloom filter, there is no guarantee recursion won't happen, so it's safer not to singleflight
	if len(req.Metadata.TraversalBloom) == 0 {
		tb, err := v1.NewTraversalBloomFilter(50)
		if err != nil {
			return &v1.DispatchCheckResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}}, status.Error(codes.Internal, fmt.Errorf("unable to create traversal bloom filter: %w", err).Error())
		}

		singleFlightCount.WithLabelValues("DispatchCheck", "missing").Inc()
		req.Metadata.TraversalBloom = tb
		return d.delegate.DispatchCheck(ctx, req)
	}

	// Check if the key has already been part of a dispatch. If so, this represents a
	// likely recursive call, so we dispatch it to the delegate to avoid the singleflight from blocking it.
	// If the bloom filter presents a false positive, a dispatch will happen, which is a small inefficiency
	// traded-off to prevent a recursive-call deadlock
	possiblyLoop, err := req.Metadata.RecordTraversal(keyString)
	if err != nil {
		return &v1.DispatchCheckResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}}, err
	} else if possiblyLoop {
		log.Debug().Object("DispatchCheckRequest", req).Str("key", keyString).Msg("potential DispatchCheckRequest loop detected")
		singleFlightCount.WithLabelValues("DispatchCheck", "loop").Inc()
		return d.delegate.DispatchCheck(ctx, req)
	}

	// Debug-enabled checks must not share a flight with non-debug checks: the
	// dispatch key does not depend on req.Debug, so an identical concurrent
	// request with a different debug level would otherwise collapse into the
	// same flight. A non-debug leader would deny a tracing follower its trace,
	// and a debug leader would leak its trace to a non-debug follower (the
	// latter has panicked CheckBulkPermissions, see #3159). Dispatch directly
	// so the response carries exactly the debug info this caller asked for.
	if req.Debug != v1.DispatchCheckRequest_NO_DEBUG {
		singleFlightCount.WithLabelValues("DispatchCheck", "debug").Inc()
		return d.delegate.DispatchCheck(ctx, req)
	}

	sharedResp, isShared, err := d.checkGroup.Do(ctx, d.flightKey(ctx, keyString), func(innerCtx context.Context) (*v1.DispatchCheckResponse, error) {
		return d.delegate.DispatchCheck(innerCtx, req)
	})

	if sharedResp == nil {
		sharedResp = &v1.DispatchCheckResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}}
	}

	singleFlightCount.WithLabelValues("DispatchCheck", strconv.FormatBool(isShared)).Inc()
	return sharedResp.CloneVT(), err
}

func (d *Dispatcher) DispatchExpand(ctx context.Context, req *v1.DispatchExpandRequest) (*v1.DispatchExpandResponse, error) {
	key, err := d.keyHandler.ExpandDispatchKey(ctx, req)
	if err != nil {
		return &v1.DispatchExpandResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}},
			status.Error(codes.Internal, "unexpected DispatchExpand error")
	}

	keyString := hex.EncodeToString(key)

	// this is in place so that upgrading to a SpiceDB version with traversal bloom does not cause dispatch failures
	// if this is observed frequently it suggests a callsite is missing setting the bloom filter
	// Since there is no bloom filter, there is no guarantee recursion won't happen, so it's safer not to singleflight
	if len(req.Metadata.TraversalBloom) == 0 {
		tb, err := v1.NewTraversalBloomFilter(50)
		if err != nil {
			return &v1.DispatchExpandResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}}, status.Error(codes.Internal, fmt.Errorf("unable to create traversal bloom filter: %w", err).Error())
		}

		singleFlightCount.WithLabelValues("DispatchExpand", "missing").Inc()
		req.Metadata.TraversalBloom = tb
		return d.delegate.DispatchExpand(ctx, req)
	}

	possiblyLoop, err := req.Metadata.RecordTraversal(keyString)
	if err != nil {
		return &v1.DispatchExpandResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}}, err
	} else if possiblyLoop {
		log.Debug().Object("DispatchExpand", req).Str("key", keyString).Msg("potential DispatchExpand loop detected")
		singleFlightCount.WithLabelValues("DispatchExpand", "loop").Inc()
		return d.delegate.DispatchExpand(ctx, req)
	}

	sharedResp, isShared, err := d.expandGroup.Do(ctx, d.flightKey(ctx, keyString), func(innerCtx context.Context) (*v1.DispatchExpandResponse, error) {
		return d.delegate.DispatchExpand(innerCtx, req)
	})

	if sharedResp == nil {
		sharedResp = &v1.DispatchExpandResponse{Metadata: &v1.ResponseMeta{DispatchCount: 1}}
	}

	singleFlightCount.WithLabelValues("DispatchExpand", strconv.FormatBool(isShared)).Inc()
	return sharedResp.CloneVT(), err
}

func (d *Dispatcher) DispatchLookupResources2(req *v1.DispatchLookupResources2Request, stream dispatch.LookupResources2Stream) error {
	return d.delegate.DispatchLookupResources2(req, stream)
}

func (d *Dispatcher) DispatchLookupResources3(req *v1.DispatchLookupResources3Request, stream dispatch.LookupResources3Stream) error {
	return d.delegate.DispatchLookupResources3(req, stream)
}

func (d *Dispatcher) DispatchLookupSubjects(req *v1.DispatchLookupSubjectsRequest, stream dispatch.LookupSubjectsStream) error {
	return d.delegate.DispatchLookupSubjects(req, stream)
}

// LookupPlanCheck is a passthrough — singleflight provides no cache of its
// own; it just deduplicates concurrent identical Plan-Check dispatches. The
// delegate (typically a caching.Dispatcher) is the actual cache holder.
func (d *Dispatcher) LookupPlanCheck(ctx context.Context, lookup dispatch.PlanCheckLookup) (*v1.ResultPath, bool, error) {
	return d.delegate.LookupPlanCheck(ctx, lookup)
}

func (d *Dispatcher) DispatchQueryPlan(req *v1.DispatchQueryPlanRequest, stream dispatch.PlanStream) error {
	// Only PLAN_OPERATION_CHECK is request/response-shaped (single ResultPath
	// per call) and therefore safe to deduplicate via singleflight. The lookup
	// variants produce streamed multi-result outputs that don't fit the
	// single-value singleflight model. Recursion safety is provided by the
	// receiver-side DispatchExecutor, which refuses to dispatch any alias
	// whose key is already in PlanContext.in_progress_keys, so a plan-check
	// can never recurse to itself with the same dispatch key.
	if req.Operation != v1.PlanOperation_PLAN_OPERATION_CHECK {
		singleFlightCount.WithLabelValues("DispatchQueryPlan", "passthrough").Inc()
		return d.delegate.DispatchQueryPlan(req, stream)
	}

	key, err := d.keyHandler.PlanCheckDispatchKey(stream.Context(), req)
	if err != nil {
		return status.Error(codes.Internal, "unexpected DispatchQueryPlan key error")
	}
	keyString := hex.EncodeToString(key)

	sharedResults, isShared, err := d.planCheckGroup.Do(stream.Context(), d.flightKey(stream.Context(), keyString), func(innerCtx context.Context) ([]*v1.DispatchQueryPlanResponse, error) {
		collecting := dispatch.NewCollectingDispatchStream[*v1.DispatchQueryPlanResponse](innerCtx)
		if err := d.delegate.DispatchQueryPlan(req, collecting); err != nil {
			return nil, err
		}
		return collecting.Results(), nil
	})

	singleFlightCount.WithLabelValues("DispatchQueryPlan", strconv.FormatBool(isShared)).Inc()

	if err != nil {
		return err
	}
	for _, resp := range sharedResults {
		if err := stream.Publish(resp.CloneVT()); err != nil {
			return err
		}
	}
	return nil
}

// flightKey returns the key of the flight a dispatch with the given dispatch key joins. A
// flight runs with the context of its first caller, and the dispatches it makes take the
// request's strategy override from that context (see package dispatchstrategy), so with
// strategy overrides, dispatches share a flight only if they carry the same override.
func (d *Dispatcher) flightKey(ctx context.Context, keyString string) string {
	if !d.strategyOverrides {
		return keyString
	}
	override, ok := dispatchstrategy.FromContext(ctx)
	if !ok {
		return keyString
	}
	// keyString is hex, so the separator cannot be part of it.
	return keyString + "/" + override
}

func (d *Dispatcher) Close() error                    { return d.delegate.Close() }
func (d *Dispatcher) ReadyState() dispatch.ReadyState { return d.delegate.ReadyState() }
