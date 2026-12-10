package graph

import (
	"context"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

	"github.com/authzed/authzed-go/pkg/requestmeta"

	log "github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/pkg/datalayer"
)

// branchContext returns a context disconnected from the parent context, but populated with the datastore.
// Also returns a function for canceling the newly created context, without canceling the parent context.
func branchContext(ctx context.Context) (context.Context, func(cancelErr error)) {
	// Add tracing to the context.
	span := trace.SpanFromContext(ctx)
	detachedContext := trace.ContextWithSpan(context.Background(), span)

	// Add data layer to the context.
	dl := datalayer.FromContext(ctx)
	detachedContext = datalayer.ContextWithDataLayer(detachedContext, dl)

	// Add logging to the context.
	loggerFromContext := log.Ctx(ctx)
	if loggerFromContext != nil {
		detachedContext = loggerFromContext.WithContext(detachedContext)
	}

	detachedContext = withRequestHeaders(ctx, detachedContext)

	return context.WithCancelCause(detachedContext)
}

// requestHeaders are the headers of a request that the dispatches it causes must carry.
var requestHeaders = []string{
	string(requestmeta.RequestIDKey),
	string(requestmeta.RequestDispatchStrategyKey),
}

// withRequestHeaders copies the requestHeaders in the incoming metadata of source to that of
// target, and returns the updated target.
func withRequestHeaders(source, target context.Context) context.Context {
	sourceMD, _ := metadata.FromIncomingContext(source)

	var targetMD metadata.MD
	for _, key := range requestHeaders {
		values := sourceMD.Get(key)
		if len(values) == 0 {
			continue
		}
		if targetMD == nil {
			targetMD, _ = metadata.FromIncomingContext(target)
			if targetMD == nil {
				targetMD = metadata.New(nil)
			}
		}
		targetMD.Set(key, values[0])
	}
	if targetMD == nil {
		return target
	}
	return metadata.NewIncomingContext(target, targetMD)
}
