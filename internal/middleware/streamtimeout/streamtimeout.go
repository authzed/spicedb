package streamtimeout

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/authzed/spicedb/pkg/spiceerrors"
)

// Option configures MustStreamServerInterceptor.
type Option func(*options)

type options struct {
	exemptMethods map[string]struct{}
}

// WithExemptMethods exempts the given gRPC full method names from the streaming
// timeout entirely. Use only for methods that can legitimately go quiet for
// arbitrarily long without the stream being unhealthy, and whose handlers hold
// no per-stream resources while quiet. Prefer the default behavior, which
// bounds inactivity rather than total duration.
//
// Pass the generated <Service>_<Method>_FullMethodName constants rather than
// string literals: a literal missing the leading slash never matches, and the
// exemption silently becomes a no-op.
func WithExemptMethods(methods ...string) Option {
	return func(o *options) {
		if o.exemptMethods == nil {
			o.exemptMethods = make(map[string]struct{}, len(methods))
		}
		for _, m := range methods {
			o.exemptMethods[m] = struct{}{}
		}
	}
}

// MustStreamServerInterceptor returns a new stream server interceptor that cancels the context
// after a timeout if the stream has been inactive. Messages sent to the client and messages
// received from it both count as activity, so the timeout bounds inactivity rather than the
// total duration of the call.
//
// The timeout stops applying, for the rest of the call, once the client half-closes (RecvMsg
// returns io.EOF) or the stream fails in either direction. A handler is therefore not bounded
// while it finishes its work after the client is done sending, and later sends do not start
// the timer again. The timer is also stopped when the handler returns.
func MustStreamServerInterceptor(timeout time.Duration, opts ...Option) grpc.StreamServerInterceptor {
	if timeout <= 0 {
		panic("timeout must be >= 0 for streaming timeout interceptor")
	}
	o := options{}
	for _, opt := range opts {
		opt(&o)
	}

	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if _, exempt := o.exemptMethods[info.FullMethod]; exempt {
			return handler(srv, stream)
		}
		ctx := stream.Context()
		withCancel, internalCancelFn := context.WithCancelCause(ctx)
		wrapper := &activityWrapper{ServerStream: stream, ctx: withCancel, timeout: timeout}

		wrapper.mu.Lock()
		wrapper.timer = time.AfterFunc(timeout, func() {
			// The timer may have been stopped while this callback was starting.
			if wrapper.stop() {
				internalCancelFn(spiceerrors.WithCodeAndDetailsAsError(fmt.Errorf("operation took longer than allowed %v to complete", timeout), codes.DeadlineExceeded))
			}
		})
		wrapper.mu.Unlock()
		defer wrapper.stop()

		return handler(srv, wrapper)
	}
}

type activityWrapper struct {
	grpc.ServerStream

	ctx     context.Context
	timeout time.Duration

	// mu makes stopping final: SendMsg and RecvMsg may run concurrently, and
	// activity on one must not restart a timer that the other has stopped.
	mu      sync.Mutex
	timer   *time.Timer // GUARDED_BY(mu)
	stopped bool        // GUARDED_BY(mu)
}

// active restarts the timer, unless it has been stopped.
func (s *activityWrapper) active() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.stopped {
		s.timer.Reset(s.timeout)
	}
}

// stop stops the timer for the rest of the call, and reports whether this call
// is the one that stopped it.
func (s *activityWrapper) stop() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return false
	}
	s.stopped = true
	s.timer.Stop()
	return true
}

func (s *activityWrapper) Context() context.Context {
	return s.ctx
}

func (s *activityWrapper) SetTrailer(_ metadata.MD) {
	s.stop()
}

func (s *activityWrapper) SendMsg(m any) error {
	err := s.ServerStream.SendMsg(m)
	if err != nil {
		s.stop()
	} else {
		s.active()
	}
	return err
}

// RecvMsg counts a message received from the client as activity. Without this, a
// client-streaming method such as ImportBulkRelationships would be bounded by the
// total duration of the call rather than by inactivity, because its handler does
// not send anything until SendAndClose. Once the client half-closes, RecvMsg
// returns io.EOF and the timer stops, so committing the work is not bounded either.
func (s *activityWrapper) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if err != nil {
		s.stop()
	} else {
		s.active()
	}
	return err
}
