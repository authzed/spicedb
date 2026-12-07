package streamtimeout

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/testing/testpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testServer struct {
	testpb.UnimplementedTestServiceServer
}

func (t testServer) PingEmpty(_ context.Context, _ *testpb.PingEmptyRequest) (*testpb.PingEmptyResponse, error) {
	return &testpb.PingEmptyResponse{}, nil
}

func (t testServer) Ping(_ context.Context, _ *testpb.PingRequest) (*testpb.PingResponse, error) {
	return &testpb.PingResponse{Value: ""}, nil
}

func (t testServer) PingError(_ context.Context, _ *testpb.PingErrorRequest) (*testpb.PingErrorResponse, error) {
	return nil, fmt.Errorf("err")
}

func (t testServer) PingList(_ *testpb.PingListRequest, server testpb.TestService_PingListServer) error {
	var counter int32
	for {
		// Produce ping responses until the context is canceled.
		select {
		case <-server.Context().Done():
			return server.Context().Err()

		default:
			counter++
			err := server.Send(&testpb.PingListResponse{Counter: counter})
			if err != nil {
				return err
			}
			time.Sleep(time.Duration(counter*10) * time.Millisecond)
		}
	}
}

func (t testServer) PingStream(_ testpb.TestService_PingStreamServer) error {
	return fmt.Errorf("unused")
}

type testSuite struct {
	*testpb.InterceptorTestSuite
}

func TestStreamTimeoutMiddleware(t *testing.T) {
	s := &testSuite{
		InterceptorTestSuite: &testpb.InterceptorTestSuite{
			TestService: &testServer{},
			ServerOpts: []grpc.ServerOption{
				grpc.StreamInterceptor(MustStreamServerInterceptor(50 * time.Millisecond)),
			},
			ClientOpts: []grpc.DialOption{},
		},
	}
	suite.Run(t, s)
}

func (s *testSuite) TestStreamTimeout() {
	stream, err := s.Client.PingList(s.SimpleCtx(), &testpb.PingListRequest{Value: "something"})
	s.Require().NoError(err)

	var maxCounter int32

	for {
		// Ensure if we get an error, it is because the context was canceled.
		resp, err := stream.Recv()
		if err != nil {
			s.Require().ErrorContains(err, "context canceled")
			return
		}

		// Ensure that we produced a *maximum* of 6 responses (timeout is 50ms and each response
		// should take 10ms * counter). This ensures that we timed out (roughly) when expected.
		maxCounter = resp.Counter
		s.Require().LessOrEqual(maxCounter, int32(6), "stream was not properly canceled: %d", maxCounter)
	}
}

type exemptTestServer struct {
	testpb.UnimplementedTestServiceServer
}

func (t exemptTestServer) PingList(_ *testpb.PingListRequest, server testpb.TestService_PingListServer) error {
	// Sleep well past the 50ms timeout before sending anything. If the
	// interceptor exemption works, the handler receives the original stream
	// whose context is not bound to the timer, so Context().Err() stays nil.
	// If the exemption is broken, the interceptor wraps the stream with a
	// cancelable context that fires at 50ms — Context().Err() then returns
	// the DeadlineExceeded cause and this test fails (the smoking gun that
	// distinguishes the fix from a no-op).
	time.Sleep(150 * time.Millisecond)
	if err := server.Context().Err(); err != nil {
		return fmt.Errorf("expected uncanceled context on exempt method, got %w", err)
	}
	if err := server.Send(&testpb.PingListResponse{Counter: 1}); err != nil {
		return err
	}
	return nil
}

type exemptTestSuite struct {
	*testpb.InterceptorTestSuite
}

func TestStreamTimeoutExemptedMethods(t *testing.T) {
	s := &exemptTestSuite{
		InterceptorTestSuite: &testpb.InterceptorTestSuite{
			TestService: &exemptTestServer{},
			ServerOpts: []grpc.ServerOption{
				grpc.StreamInterceptor(MustStreamServerInterceptor(
					50*time.Millisecond,
					WithExemptMethods(testpb.TestService_PingList_FullMethodName),
				)),
			},
		},
	}
	suite.Run(t, s)
}

func (s *exemptTestSuite) TestExemptedMethodIsNotCanceled() {
	stream, err := s.Client.PingList(s.SimpleCtx(), &testpb.PingListRequest{Value: "exempt"})
	s.Require().NoError(err)

	resp, err := stream.Recv()
	s.Require().NoError(err, "exempt method must not be canceled by streamtimeout")
	s.Require().Equal(int32(1), resp.Counter)

	_, err = stream.Recv()
	s.Require().ErrorContains(err, "EOF")
}

// fakeServerStream is a grpc.ServerStream whose receives are scripted, so the
// interceptor can be driven without a network and therefore under synctest's
// fake clock.
type fakeServerStream struct {
	grpc.ServerStream

	ctx  context.Context
	recv func() error
}

func (f *fakeServerStream) Context() context.Context { return f.ctx }
func (f *fakeServerStream) RecvMsg(any) error        { return f.recv() }
func (f *fakeServerStream) SendMsg(any) error        { return nil }

// runInterceptor invokes the interceptor around handler for a non-exempt method.
func runInterceptor(t *testing.T, timeout time.Duration, recv func() error, handler func(stream grpc.ServerStream)) {
	t.Helper()

	interceptor := MustStreamServerInterceptor(timeout)
	err := interceptor(
		nil,
		&fakeServerStream{ctx: t.Context(), recv: recv},
		&grpc.StreamServerInfo{FullMethod: testpb.TestService_PingClientStream_FullMethodName},
		func(_ any, stream grpc.ServerStream) error {
			handler(stream)
			return nil
		},
	)
	require.NoError(t, err)
}

// TestReceivesResetTheTimeout mirrors the shape of ImportBulkRelationships: the
// handler consumes batches from the client and sends nothing until the end.
func TestReceivesResetTheTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		runInterceptor(t, timeout, func() error { return nil }, func(stream grpc.ServerStream) {
			// Receive batches spaced under the timeout but totaling well over it.
			// Each receive has to reset the timer, otherwise the call is canceled
			// partway through even though the client never stopped sending.
			for range 10 {
				time.Sleep(timeout - time.Millisecond)
				synctest.Wait()
				require.NoError(t, stream.Context().Err(), "canceled while the client is sending")
				require.NoError(t, stream.RecvMsg(nil))
			}
		})
	})
}

func TestIdleReceiverTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		runInterceptor(t, timeout, func() error { return nil }, func(stream grpc.ServerStream) {
			require.NoError(t, stream.RecvMsg(nil))

			// The client goes quiet: the timeout counts from the last receive.
			time.Sleep(timeout - time.Millisecond)
			synctest.Wait()
			require.NoError(t, stream.Context().Err())

			time.Sleep(time.Millisecond)
			synctest.Wait()
			require.ErrorIs(t, stream.Context().Err(), context.Canceled)
			require.Equal(t, codes.DeadlineExceeded, status.Code(context.Cause(stream.Context())))
		})
	})
}

func TestTimeoutStopsAfterClientHalfClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		runInterceptor(t, timeout, func() error { return io.EOF }, func(stream grpc.ServerStream) {
			require.ErrorIs(t, stream.RecvMsg(nil), io.EOF)

			// Nothing further will arrive to reset the timer, and committing the
			// received work must not be bounded by the timeout either.
			time.Sleep(10 * timeout)
			synctest.Wait()
			require.NoError(t, stream.Context().Err(), "canceled after client half-close")
		})
	})
}

func TestTimerStoppedWhenHandlerReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		var ctx context.Context
		runInterceptor(t, timeout, func() error { return nil }, func(stream grpc.ServerStream) {
			// The send leaves the timer pending when the handler returns.
			require.NoError(t, stream.SendMsg(nil))
			ctx = stream.Context()
		})

		time.Sleep(10 * timeout)
		synctest.Wait()
		require.NoError(t, ctx.Err(), "timer fired after the handler returned")
	})
}

func TestTimerStoppedWhenHandlerPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		var ctx context.Context
		require.Panics(t, func() {
			runInterceptor(t, timeout, func() error { return nil }, func(stream grpc.ServerStream) {
				require.NoError(t, stream.SendMsg(nil))
				ctx = stream.Context()
				panic("handler panic")
			})
		})

		time.Sleep(10 * timeout)
		synctest.Wait()
		require.NoError(t, ctx.Err(), "timer fired after the handler panicked")
	})
}

func TestSendAfterClientHalfCloseDoesNotRestartTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		runInterceptor(t, timeout, func() error { return io.EOF }, func(stream grpc.ServerStream) {
			require.ErrorIs(t, stream.RecvMsg(nil), io.EOF)
			require.NoError(t, stream.SendMsg(nil))

			time.Sleep(10 * timeout)
			synctest.Wait()
			require.NoError(t, stream.Context().Err(), "send restarted the timeout after client half-close")
		})
	})
}

// TestConcurrentSendsAndClientHalfClose checks that the outcome of a half-close
// does not depend on how it interleaves with sends from another goroutine.
func TestConcurrentSendsAndClientHalfClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		runInterceptor(t, timeout, func() error { return io.EOF }, func(stream grpc.ServerStream) {
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 100 {
						assert.NoError(t, stream.SendMsg(nil))
					}
				})
			}
			wg.Go(func() {
				assert.ErrorIs(t, stream.RecvMsg(nil), io.EOF)
			})
			wg.Wait()

			time.Sleep(10 * timeout)
			synctest.Wait()
			require.NoError(t, stream.Context().Err(), "concurrent send restarted the timeout after client half-close")
		})
	})
}

// TestConcurrentSendsAndReceivesTimeOutOnceIdle checks that concurrent activity in
// both directions leaves the timer running, counted from the last message.
func TestConcurrentSendsAndReceivesTimeOutOnceIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond

		runInterceptor(t, timeout, func() error { return nil }, func(stream grpc.ServerStream) {
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for range 100 {
						assert.NoError(t, stream.SendMsg(nil))
					}
				})
				wg.Go(func() {
					for range 100 {
						assert.NoError(t, stream.RecvMsg(nil))
					}
				})
			}
			wg.Wait()

			time.Sleep(timeout - time.Millisecond)
			synctest.Wait()
			require.NoError(t, stream.Context().Err())

			time.Sleep(time.Millisecond)
			synctest.Wait()
			require.ErrorIs(t, stream.Context().Err(), context.Canceled)
		})
	})
}

type mixedTestServer struct {
	testpb.UnimplementedTestServiceServer
}

func (t mixedTestServer) PingList(_ *testpb.PingListRequest, server testpb.TestService_PingListServer) error {
	time.Sleep(150 * time.Millisecond)
	if err := server.Context().Err(); err != nil {
		return fmt.Errorf("exempt method was canceled: %w", err)
	}
	return server.Send(&testpb.PingListResponse{Counter: 1})
}

// PingStream is quiet in both directions and is not exempt, so the timer must fire.
// It waits on the context rather than blocking in Recv, because canceling the
// interceptor's derived context does not unblock a receive already in flight.
func (t mixedTestServer) PingStream(server testpb.TestService_PingStreamServer) error {
	select {
	case <-server.Context().Done():
		return server.Context().Err()
	case <-time.After(time.Second):
		return fmt.Errorf("non-exempt method was not canceled by streamtimeout")
	}
}

type mixedTestSuite struct {
	*testpb.InterceptorTestSuite
}

// TestStreamTimeoutMixedExemptions guards against an exemption that applies too
// broadly: one interceptor exempts PingList while PingStream must still time out.
func TestStreamTimeoutMixedExemptions(t *testing.T) {
	s := &mixedTestSuite{
		InterceptorTestSuite: &testpb.InterceptorTestSuite{
			TestService: &mixedTestServer{},
			ServerOpts: []grpc.ServerOption{
				grpc.StreamInterceptor(MustStreamServerInterceptor(
					50*time.Millisecond,
					WithExemptMethods(testpb.TestService_PingList_FullMethodName),
				)),
			},
		},
	}
	suite.Run(t, s)
}

func (s *mixedTestSuite) TestExemptMethodSurvives() {
	stream, err := s.Client.PingList(s.SimpleCtx(), &testpb.PingListRequest{Value: "exempt"})
	s.Require().NoError(err)

	resp, err := stream.Recv()
	s.Require().NoError(err)
	s.Require().Equal(int32(1), resp.Counter)
}

func (s *mixedTestSuite) TestNonExemptMethodStillTimesOut() {
	stream, err := s.Client.PingStream(s.SimpleCtx())
	s.Require().NoError(err)

	_, err = stream.Recv()
	s.Require().Error(err, "non-exempt method must still be canceled by streamtimeout")
	s.Require().ErrorContains(err, "context canceled")
}
