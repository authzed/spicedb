package dispatchstrategy

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"
)

const override = "prefer_secondary(['tiger'], duration('50ms'))"

// recordingValidator records its calls and returns err.
type recordingValidator struct {
	expr  string
	kinds []string
	err   error
}

func (v *recordingValidator) Validate(expr string, kinds ...string) error {
	v.expr = expr
	v.kinds = kinds
	return v.err
}

func incoming(values ...string) context.Context {
	md := metadata.MD{}
	for _, value := range values {
		md.Append(metadataKey, value)
	}
	return metadata.NewIncomingContext(context.Background(), md)
}

// serverInterceptors runs a request through each server interceptor, with a handler that calls
// called, and returns the error of the request.
var serverInterceptors = map[string]func(ctx context.Context, method string, validator Validator, called func()) error{
	"unary": func(ctx context.Context, method string, validator Validator, called func()) error {
		_, err := UnaryServerInterceptor(validator)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
			called()
			return nil, nil
		})
		return err
	},
	"stream": func(ctx context.Context, method string, validator Validator, called func()) error {
		return StreamServerInterceptor(validator)(nil, serverStream{ctx: ctx}, &grpc.StreamServerInfo{FullMethod: method}, func(any, grpc.ServerStream) error {
			called()
			return nil
		})
	},
}

// serverStream is a grpc.ServerStream of which only Context is used.
type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context { return s.ctx }

func TestServerInterceptorValidation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		ctx           context.Context
		method        string
		validator     *recordingValidator
		expectedKinds []string
		expectedError string
	}{
		{
			name:      "no header",
			ctx:       context.Background(),
			method:    v1.PermissionsService_CheckPermission_FullMethodName,
			validator: nil,
		},
		{
			name:          "overrides disabled",
			ctx:           incoming(override),
			method:        v1.PermissionsService_CheckPermission_FullMethodName,
			validator:     nil,
			expectedError: "not enabled on this server",
		},
		{
			name:          "header set twice",
			ctx:           incoming(override, override),
			method:        v1.PermissionsService_CheckPermission_FullMethodName,
			validator:     &recordingValidator{},
			expectedError: "at most once",
		},
		{
			name:          "method without dispatches",
			ctx:           incoming(override),
			method:        v1.PermissionsService_WriteRelationships_FullMethodName,
			validator:     &recordingValidator{},
			expectedError: "not supported by /authzed.api.v1.PermissionsService/WriteRelationships",
		},
		{
			name:          "invalid override",
			ctx:           incoming(override),
			method:        v1.PermissionsService_CheckPermission_FullMethodName,
			validator:     &recordingValidator{err: errors.New("unknown secondary dispatcher `tiger`")},
			expectedKinds: []string{"check"},
			expectedError: "unknown secondary dispatcher `tiger`",
		},
		{
			name:          "check",
			ctx:           incoming(override),
			method:        v1.PermissionsService_CheckBulkPermissions_FullMethodName,
			validator:     &recordingValidator{},
			expectedKinds: []string{"check"},
		},
		{
			name:          "lookup resources also dispatches checks",
			ctx:           incoming(override),
			method:        v1.PermissionsService_LookupResources_FullMethodName,
			validator:     &recordingValidator{},
			expectedKinds: []string{"lookupresources", "check"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			for interceptor, intercept := range serverInterceptors {
				var validator Validator
				var recording *recordingValidator
				if tc.validator != nil {
					recording = &recordingValidator{err: tc.validator.err}
					validator = recording
				}

				called := false
				err := intercept(tc.ctx, tc.method, validator, func() { called = true })

				if tc.expectedError != "" {
					require.Equal(t, codes.InvalidArgument, status.Code(err), interceptor)
					require.ErrorContains(t, err, tc.expectedError, interceptor)
					require.False(t, called, interceptor)
				} else {
					require.NoError(t, err, interceptor)
					require.True(t, called, interceptor)
				}

				if tc.expectedKinds != nil {
					require.Equal(t, override, recording.expr, interceptor)
					require.Equal(t, tc.expectedKinds, recording.kinds, interceptor)
				}
			}
		})
	}
}

func TestClientInterceptorForwardsOverride(t *testing.T) {
	t.Parallel()

	var outgoing metadata.MD
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		outgoing, _ = metadata.FromOutgoingContext(ctx)
		return nil
	}

	require.NoError(t, UnaryClientInterceptor()(incoming(override), "/dispatch", nil, nil, nil, invoker))
	require.Equal(t, []string{override}, outgoing.Get(metadataKey))

	outgoing = nil
	require.NoError(t, UnaryClientInterceptor()(context.Background(), "/dispatch", nil, nil, nil, invoker))
	require.Empty(t, outgoing.Get(metadataKey))

	streamer := func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		outgoing, _ = metadata.FromOutgoingContext(ctx)
		return nil, nil
	}

	outgoing = nil
	_, err := StreamClientInterceptor()(incoming(override), &grpc.StreamDesc{}, nil, "/dispatch", streamer)
	require.NoError(t, err)
	require.Equal(t, []string{override}, outgoing.Get(metadataKey))

	outgoing = nil
	_, err = StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{}, nil, "/dispatch", streamer)
	require.NoError(t, err)
	require.Empty(t, outgoing.Get(metadataKey))
}
