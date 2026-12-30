package combined

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/authzed/grpcutil"

	"github.com/authzed/spicedb/internal/dispatch"
	"github.com/authzed/spicedb/internal/dispatch/caching"
	"github.com/authzed/spicedb/internal/dispatch/graph"
	"github.com/authzed/spicedb/internal/dispatch/keys"
	"github.com/authzed/spicedb/internal/dispatch/remote"
	"github.com/authzed/spicedb/internal/dispatch/singleflight"
	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/pkg/cache"
	caveattypes "github.com/authzed/spicedb/pkg/caveats/types"
	"github.com/authzed/spicedb/pkg/dispatch/secondary"
	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/query"
	"github.com/authzed/spicedb/pkg/query/signals"
	"github.com/authzed/spicedb/pkg/x509util"
)

// Option is a function-style option for configuring a combined Dispatcher.
type Option func(*optionState)

type optionState struct {
	metrics                                      dispatch.MetricsOptions
	upstreamAddr                                 string
	upstreamCAPath                               string
	grpcPresharedKeys                            []string
	grpcDialOpts                                 []grpc.DialOption
	cache                                        cache.Cache[keys.DispatchCacheKey, any]
	concurrencyLimits                            graph.ConcurrencyLimits
	remoteDispatchTimeout                        time.Duration
	secondaryUpstreamAddrs                       map[string]string
	secondaryUpstreamExprs                       map[string]string
	secondaryUpstreamMaximumPrimaryHedgingDelays map[string]string
	secondaryStrategies                          []secondary.Function
	dispatchChunkSize                            uint16
	startingPrimaryHedgingDelay                  time.Duration
	caveatTypeSet                                *caveattypes.TypeSet
	relationshipChunkCacheConfig                 *cache.Config
	relationshipChunkCache                       cache.Cache[cache.StringKey, any]
	querySignals                                 *signals.Owner
	queryPlanMetadata                            *query.QueryPlanMetadata
}

// QuerySignals shares the bounded signal owner with the permissions service.
func QuerySignals(owner *signals.Owner) Option {
	return func(state *optionState) { state.querySignals = owner }
}

// QueryPlanMetadata preserves the legacy advisor configuration option.
func QueryPlanMetadata(m *query.QueryPlanMetadata) Option {
	return func(state *optionState) {
		state.queryPlanMetadata = m
	}
}

// Metrics sets the prometheus metrics
func Metrics(reg dispatch.MetricsOptions) Option {
	return func(state *optionState) {
		state.metrics = reg
	}
}

// UpstreamAddr sets the optional cluster dispatching upstream address.
func UpstreamAddr(addr string) Option {
	return func(state *optionState) {
		state.upstreamAddr = addr
	}
}

// UpstreamCAPath sets the optional cluster dispatching upstream certificate
// authority.
func UpstreamCAPath(path string) Option {
	return func(state *optionState) {
		state.upstreamCAPath = path
	}
}

// SecondaryUpstreamAddrs sets a named map of upstream addresses for secondary
// dispatching.
func SecondaryUpstreamAddrs(addrs map[string]string) Option {
	return func(state *optionState) {
		state.secondaryUpstreamAddrs = addrs
	}
}

// SecondaryUpstreamExprs sets a named map from dispatch type to the associated
// CEL expression to run to determine which secondary dispatch addresses (if any)
// to use for that incoming request.
func SecondaryUpstreamExprs(addrs map[string]string) Option {
	return func(state *optionState) {
		state.secondaryUpstreamExprs = addrs
	}
}

// SecondaryStrategies adds strategy functions, registered by a program that embeds SpiceDB, to
// those the secondary dispatch expressions may call.
func SecondaryStrategies(functions []secondary.Function) Option {
	return func(state *optionState) {
		state.secondaryStrategies = functions
	}
}

// SecondaryMaximumPrimaryHedgingDelays sets a named map from dispatch type to the
// maximum primary hedging delay to use for that dispatch type. This is used to
// determine how long to delay a primary dispatch when invoking the secondary dispatch.
// The default is 5ms.
func SecondaryMaximumPrimaryHedgingDelays(delays map[string]string) Option {
	return func(state *optionState) {
		state.secondaryUpstreamMaximumPrimaryHedgingDelays = delays
	}
}

// GrpcPresharedKeys sets the preshared keys used to authenticate for optional
// cluster dispatching.
func GrpcPresharedKeys(keys ...string) Option {
	return func(state *optionState) {
		state.grpcPresharedKeys = keys
	}
}

// GrpcDialOpts sets the default DialOptions used for gRPC clients
// connecting to the optional cluster dispatching.
func GrpcDialOpts(opts ...grpc.DialOption) Option {
	return func(state *optionState) {
		state.grpcDialOpts = opts
	}
}

// Cache sets the cache for the dispatcher.
func Cache(c cache.Cache[keys.DispatchCacheKey, any]) Option {
	return func(state *optionState) {
		state.cache = c
	}
}

// ConcurrencyLimits sets the max number of goroutines per operation
func ConcurrencyLimits(limits graph.ConcurrencyLimits) Option {
	return func(state *optionState) {
		state.concurrencyLimits = limits
	}
}

// DispatchChunkSize sets the maximum number of items to be dispatched in a single dispatch request
func DispatchChunkSize(dispatchChunkSize uint16) Option {
	return func(state *optionState) {
		state.dispatchChunkSize = dispatchChunkSize
	}
}

// RelationshipChunkCacheConfig sets the cache config for LR3 relationship chunks.
func RelationshipChunkCacheConfig(config *cache.Config) Option {
	return func(state *optionState) {
		state.relationshipChunkCacheConfig = config
	}
}

// RelationshipChunkCache sets the cache for LR3 relationship chunks.
func RelationshipChunkCache(cache cache.Cache[cache.StringKey, any]) Option {
	return func(state *optionState) {
		state.relationshipChunkCache = cache
	}
}

// RemoteDispatchTimeout sets the maximum timeout for a remote dispatch.
// Defaults to 60s (as defined in the remote dispatcher).
func RemoteDispatchTimeout(remoteDispatchTimeout time.Duration) Option {
	return func(state *optionState) {
		state.remoteDispatchTimeout = remoteDispatchTimeout
	}
}

// StartingPrimaryHedgingDelay sets the starting delay for primary hedging for a remote
// dispatch.
// Defaults to 0, which uses the default defined in the remote dispatcher.
func StartingPrimaryHedgingDelay(startingPrimaryHedgingDelay time.Duration) Option {
	return func(state *optionState) {
		state.startingPrimaryHedgingDelay = startingPrimaryHedgingDelay
	}
}

// CaveatTypeSet sets the type set to use for caveats. If not specified, the default
// type set is used.
func CaveatTypeSet(caveatTypeSet *caveattypes.TypeSet) Option {
	return func(state *optionState) {
		state.caveatTypeSet = caveatTypeSet
	}
}

// newOptions applies the provided Options and returns the resulting state.
func newOptions(options ...Option) optionState {
	var opts optionState

	for _, fn := range options {
		fn(&opts)
	}

	return opts
}

// NewDispatcher initializes a Dispatcher that caches and redispatches
// optionally to the provided upstream.
func NewDispatcher(options ...Option) (dispatch.Dispatcher, error) {
	opts := newOptions(options...)
	log.Debug().Str("upstream", opts.upstreamAddr).Msg("configured combined dispatcher")

	if opts.metrics.PrometheusSubsystem == "" {
		opts.metrics.PrometheusSubsystem = "dispatch_client"
	}

	cachingRedispatch, err := caching.NewCachingDispatcher(opts.cache, opts.metrics, &keys.CanonicalKeyHandler{})
	if err != nil {
		return nil, err
	}

	var redispatch dispatch.Dispatcher

	if opts.upstreamAddr == "" {
		chunkSize := opts.dispatchChunkSize
		if chunkSize == 0 {
			chunkSize = 100
			log.Warn().Msgf("CombinedDispatcher: dispatchChunkSize not set, defaulting to %d", chunkSize)
		}

		// Use provided cache or create one from config
		var relationshipChunkCache cache.Cache[cache.StringKey, any]
		if opts.relationshipChunkCache != nil {
			relationshipChunkCache = opts.relationshipChunkCache
		} else {
			// Default RelationshipChunkCacheConfig if not provided
			relationshipChunkCacheConfig := opts.relationshipChunkCacheConfig
			if relationshipChunkCacheConfig == nil {
				relationshipChunkCacheConfig = &cache.Config{
					MaxCost:    1 << 20, // 1MB
					DefaultTTL: 30 * time.Second,
				}
			}

			// Create cache from config
			var err error
			relationshipChunkCache, err = cache.NewStandardCache[cache.StringKey, any](relationshipChunkCacheConfig)
			if err != nil {
				return nil, fmt.Errorf("failed to create relationship chunk cache: %w", err)
			}
		}

		params := graph.DispatcherParameters{
			ConcurrencyLimits:      opts.concurrencyLimits,
			TypeSet:                caveattypes.TypeSetOrDefault(opts.caveatTypeSet),
			DispatchChunkSize:      chunkSize,
			RelationshipChunkCache: relationshipChunkCache,
			QuerySignals:           opts.querySignals,
			QueryPlanMetadata:      opts.queryPlanMetadata,
		}
		redispatch, err = graph.NewDispatcher(cachingRedispatch, params)
		if err != nil {
			return nil, fmt.Errorf("failed to create dispatcher: %w", err)
		}

		redispatch = singleflight.New(redispatch, &keys.CanonicalKeyHandler{})
	} else {
		// If an upstream is specified, create a cluster dispatcher.
		// Older dispatch peers read only the first authorization value. gRPC sends call credentials before outgoing metadata.
		var firstKey string
		if len(opts.grpcPresharedKeys) > 0 {
			firstKey = opts.grpcPresharedKeys[0]
		}
		if len(opts.grpcPresharedKeys) > 1 {
			pairs := make([]string, 0, 2*(len(opts.grpcPresharedKeys)-1))
			for _, key := range opts.grpcPresharedKeys[1:] {
				pairs = append(pairs, "authorization", "Bearer "+key)
			}
			opts.grpcDialOpts = append(opts.grpcDialOpts,
				grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
					return invoke(metadata.AppendToOutgoingContext(ctx, pairs...), method, req, reply, cc, callOpts...)
				}),
				grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, stream grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
					return stream(metadata.AppendToOutgoingContext(ctx, pairs...), desc, cc, method, callOpts...)
				}),
			)
		}

		if opts.upstreamCAPath != "" {
			// Read at handshake time so that rotating the CA on disk does not
			// require restarting every node in the dispatch cluster.
			caPool, err := x509util.NewCAPool(opts.upstreamCAPath)
			if err != nil {
				return nil, err
			}
			creds := x509util.NewReloadingTLSCreds(caPool, &tls.Config{MinVersion: tls.VersionTLS12})
			opts.grpcDialOpts = append(opts.grpcDialOpts, grpc.WithTransportCredentials(creds))
			opts.grpcDialOpts = append(opts.grpcDialOpts, grpcutil.WithBearerToken(firstKey))
		} else {
			opts.grpcDialOpts = append(opts.grpcDialOpts, grpcutil.WithInsecureBearerToken(firstKey))
			opts.grpcDialOpts = append(opts.grpcDialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		}

		// TODO(jschorr): this makes streaming RPCs a bit slower, so for now, we disable it. Perhaps long-term
		// we can enable it only for non-streaming rpcs.
		// opts.grpcDialOpts = append(opts.grpcDialOpts, grpc.WithDefaultCallOptions(grpc.UseCompressor("s2")))

		conn, err := grpc.NewClient(opts.upstreamAddr, opts.grpcDialOpts...)
		if err != nil {
			return nil, err
		}

		secondaryClients := make(map[string]remote.SecondaryDispatch, len(opts.secondaryUpstreamAddrs))

		for name, addr := range opts.secondaryUpstreamAddrs {
			secondaryConn, err := grpc.NewClient(addr, opts.grpcDialOpts...)
			if err != nil {
				return nil, err
			}

			maximumHedgingDelay := 5 * time.Millisecond

			if maximumHedgingDelayStr, ok := opts.secondaryUpstreamMaximumPrimaryHedgingDelays[name]; ok {
				mgd, err := time.ParseDuration(maximumHedgingDelayStr)
				if err != nil {
					return nil, fmt.Errorf("error parsing maximum primary hedging delay for secondary dispatch `%s`: %w", name, err)
				}

				if mgd <= 0 {
					return nil, fmt.Errorf("maximum primary hedging delay for secondary dispatch `%s` must be greater than 0", name)
				}

				maximumHedgingDelay = mgd
			}

			secondaryClients[name] = remote.SecondaryDispatch{
				Name:                       name,
				Client:                     v1.NewDispatchServiceClient(secondaryConn),
				MaximumPrimaryHedgingDelay: maximumHedgingDelay,
			}
		}

		secondaryExprs := make(map[string]*remote.DispatchExpr, len(opts.secondaryUpstreamExprs))

		for name, exprString := range opts.secondaryUpstreamExprs {
			parsed, err := remote.ParseDispatchExpression(name, exprString, opts.secondaryStrategies...)
			if err != nil {
				return nil, fmt.Errorf("error parsing secondary dispatch expr `%s` for method `%s`: %w", exprString, name, err)
			}

			secondaryExprs[name] = parsed
		}

		re, err := remote.NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, remote.ClusterDispatcherConfig{
			KeyHandler:                  &keys.CanonicalKeyHandler{},
			DispatchOverallTimeout:      opts.remoteDispatchTimeout,
			SecondaryDispatch:           secondaryClients,
			SecondaryDispatchExprs:      secondaryExprs,
			StartingPrimaryHedgingDelay: opts.startingPrimaryHedgingDelay,
		})
		if err != nil {
			return nil, err
		}

		redispatch = singleflight.New(re, &keys.CanonicalKeyHandler{})
	}

	cachingRedispatch.SetDelegate(redispatch)

	return cachingRedispatch, nil
}
