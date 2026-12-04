package remote

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caio/go-tdigest/v4"
	"github.com/ccoveille/go-safecast/v2"
	"github.com/dustin/go-humanize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/authzed/spicedb/internal/dispatch"
	"github.com/authzed/spicedb/internal/dispatch/keys"
	"github.com/authzed/spicedb/internal/grpchelpers"
	"github.com/authzed/spicedb/pkg/datalayer"
	corev1 "github.com/authzed/spicedb/pkg/proto/core/v1"
	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
	"github.com/authzed/spicedb/pkg/spiceerrors"
	"github.com/authzed/spicedb/pkg/tuple"
)

type fakeDispatchSvc struct {
	v1.UnimplementedDispatchServiceServer

	resultCount uint32

	sleepTime     time.Duration
	dispatchCount uint32
	errorOnLR2    error
	errorOnLS     error
	errorOnCheck  error

	// omitMetadata makes the streaming dispatches send responses without metadata.
	omitMetadata bool

	// calls counts the dispatches this service received.
	calls atomic.Uint32
}

func (fds *fakeDispatchSvc) DispatchCheck(ctx context.Context, _ *v1.DispatchCheckRequest) (*v1.DispatchCheckResponse, error) {
	fds.calls.Add(1)

	// Stop sleeping once the caller cancels, so a dispatcher that lost a race does not keep
	// running in the background.
	select {
	case <-time.After(fds.sleepTime):
	case <-ctx.Done():
	}

	select {
	case <-ctx.Done():
		return &v1.DispatchCheckResponse{
			Metadata: &v1.ResponseMeta{
				DispatchCount: 0,
			},
		}, ctx.Err()

	default:
		// continue onward
	}

	if fds.errorOnCheck != nil {
		return &v1.DispatchCheckResponse{
			Metadata: &v1.ResponseMeta{
				DispatchCount: 0,
			},
		}, fds.errorOnCheck
	}

	return &v1.DispatchCheckResponse{
		Metadata: &v1.ResponseMeta{
			DispatchCount: fds.dispatchCount,
		},
	}, nil
}

func (fds *fakeDispatchSvc) DispatchLookupSubjects(req *v1.DispatchLookupSubjectsRequest, srv v1.DispatchService_DispatchLookupSubjectsServer) error {
	fds.calls.Add(1)
	if fds.errorOnLS != nil {
		return fds.errorOnLS
	}

	if fds.resultCount == 0 {
		fds.resultCount = 2
	}

	for i := range fds.resultCount {
		time.Sleep(fds.sleepTime)
		if err := srv.Send(&v1.DispatchLookupSubjectsResponse{
			FoundSubjectsByResourceId: map[string]*v1.FoundSubjects{
				req.ResourceIds[0]: {
					FoundSubjects: []*v1.FoundSubject{
						{
							SubjectId: fmt.Sprintf("%d", i),
						},
					},
				},
			},
			Metadata: fds.streamedMetadata(),
		}); err != nil {
			return err
		}
	}
	return nil
}

func (fds *fakeDispatchSvc) streamedMetadata() *v1.ResponseMeta {
	if fds.omitMetadata {
		return nil
	}
	return &v1.ResponseMeta{DispatchCount: fds.dispatchCount}
}

func (fds *fakeDispatchSvc) DispatchLookupResources2(_ *v1.DispatchLookupResources2Request, srv v1.DispatchService_DispatchLookupResources2Server) error {
	fds.calls.Add(1)
	if fds.errorOnLR2 != nil {
		return fds.errorOnLR2
	}

	if fds.resultCount == 0 {
		fds.resultCount = 2
	}

	for i := range fds.resultCount {
		time.Sleep(fds.sleepTime)
		if err := srv.Send(&v1.DispatchLookupResources2Response{
			Resource: &v1.PossibleResource{ResourceId: fmt.Sprintf("%d", i)},
			Metadata: fds.streamedMetadata(),
			AfterResponseCursor: &v1.Cursor{
				Sections:        nil,
				DispatchVersion: 1,
			},
		}); err != nil {
			return err
		}
	}
	return nil
}

func (fds *fakeDispatchSvc) DispatchLookupResources3(_ *v1.DispatchLookupResources3Request, srv v1.DispatchService_DispatchLookupResources3Server) error {
	fds.calls.Add(1)
	if fds.errorOnLR2 != nil {
		return fds.errorOnLR2
	}

	if fds.resultCount == 0 {
		fds.resultCount = 2
	}

	for i := range fds.resultCount {
		time.Sleep(fds.sleepTime)
		if err := srv.Send(&v1.DispatchLookupResources3Response{
			Items: []*v1.LR3Item{
				// LR3 responses carry no metadata, so the ID identifies the service.
				{ResourceId: fmt.Sprintf("%d-%d", fds.dispatchCount, i)},
			},
		}); err != nil {
			return err
		}
	}
	return nil
}

func TestDispatchTimeout(t *testing.T) {
	for _, tc := range []struct {
		timeout   time.Duration
		sleepTime time.Duration
	}{
		{
			10 * time.Millisecond,
			20 * time.Millisecond,
		},
		{
			100 * time.Millisecond,
			20 * time.Millisecond,
		},
	} {
		t.Run(fmt.Sprintf("%v", tc.timeout > tc.sleepTime), func(t *testing.T) {
			// Configure a fake dispatcher service and an associated buffconn-based
			// connection to it.
			listener := bufconn.Listen(humanize.MiByte)
			s := grpc.NewServer()

			fakeDispatch := &fakeDispatchSvc{sleepTime: tc.sleepTime}
			v1.RegisterDispatchServiceServer(s, fakeDispatch)

			go func() {
				// Ignore any errors
				_ = s.Serve(listener)
			}()

			conn, err := grpchelpers.NewBufferedClient(listener)
			require.NoError(t, err)

			t.Cleanup(func() {
				conn.Close()
				listener.Close()
				s.Stop()
			})

			// Configure a dispatcher with a very low timeout.
			dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
				KeyHandler:             &keys.DirectKeyHandler{},
				DispatchOverallTimeout: tc.timeout,
			})
			require.NoError(t, err)
			require.True(t, dispatcher.ReadyState().IsReady)

			// Invoke a dispatched "check" and ensure it times out, as the fake dispatch will wait
			// longer than the configured timeout.
			resp, err := dispatcher.DispatchCheck(t.Context(), &v1.DispatchCheckRequest{
				ResourceRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
				ResourceIds:      []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
			})
			if tc.sleepTime > tc.timeout {
				require.Error(t, err)
				require.True(t, strings.Contains(err.Error(), "context deadline exceeded") || strings.Contains(err.Error(), "CANCEL"))
			} else {
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.GreaterOrEqual(t, resp.Metadata.DispatchCount, uint32(1))
			}

			// Invoke a dispatched "LookupSubjects" and test as well.
			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](t.Context())
			err = dispatcher.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
				ResourceIds:      []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				SubjectRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
			}, stream)
			if tc.sleepTime > tc.timeout {
				require.Error(t, err)
				require.True(t, strings.Contains(err.Error(), "context deadline exceeded") || strings.Contains(err.Error(), "CANCEL"))
			} else {
				require.NoError(t, err)
				require.NotEmpty(t, stream.Results())
			}
		})
	}
}

func TestCheckSecondaryDispatch(t *testing.T) {
	for _, tc := range []struct {
		name             string
		expr             string
		request          *v1.DispatchCheckRequest
		primarySleepTime time.Duration
		expectedResult   uint32
	}{
		{
			"no multidispatch",
			"['invalid']",
			&v1.DispatchCheckRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
			},
			0 * time.Millisecond,
			1,
		},
		{
			"basic multidispatch",
			"['secondary']",
			&v1.DispatchCheckRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
			},
			1 * time.Second,
			2,
		},
		{
			"basic multidispatch, expr doesn't call secondary",
			"['notconfigured']",
			&v1.DispatchCheckRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
			},
			1 * time.Second,
			1,
		},
		{
			"expr matches request",
			"request.resource_relation.namespace == 'somenamespace' ? ['secondary'] : []",
			&v1.DispatchCheckRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
			},
			1 * time.Second,
			2,
		},
		{
			"expr does not match request",
			"request.resource_relation.namespace == 'somenamespace' ? ['secondary'] : []",
			&v1.DispatchCheckRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "someothernamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
				Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
			},
			1 * time.Second,
			1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 1, sleepTime: tc.primarySleepTime})
			secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 0 * time.Millisecond})

			parsed, err := ParseDispatchExpression("check", tc.expr)
			require.NoError(t, err)

			dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
				KeyHandler:             &keys.DirectKeyHandler{},
				DispatchOverallTimeout: 30 * time.Second,
				SecondaryDispatch: map[string]SecondaryDispatch{
					"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
				},
				SecondaryDispatchExprs: map[string]*DispatchExpr{
					"check": parsed,
				},
			})
			require.NoError(t, err)
			require.True(t, dispatcher.ReadyState().IsReady)

			resp, err := dispatcher.DispatchCheck(t.Context(), tc.request)
			require.NoError(t, err)
			require.Equal(t, tc.expectedResult, resp.Metadata.DispatchCount)
		})
	}
}

func TestLRSecondaryDispatch(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		expr                  string
		request               *v1.DispatchLookupResources2Request
		expectedDispatchCount uint32
		expectedError         bool
	}{
		{
			"no multidispatch",
			"['invalid']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			1,
			false,
		},
		{
			"valid multidispatch",
			"['secondary']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			2,
			false,
		},
		{
			"untagged cursor is locked to the primary",
			"['secondary']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				OptionalCursor: &v1.Cursor{
					Sections:        []string{"somethingelse"},
					DispatchVersion: 1,
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			1, // Produced by the primary, so no secondary can resume it.
			false,
		},
		{
			"cursored multidispatch to cursored secondary",
			"['secondary']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				OptionalCursor: &v1.Cursor{
					Sections:        []string{secondaryCursorPrefix + "tertiary"},
					DispatchVersion: 1,
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			3,
			false,
		},
		{
			"cursored multidispatch to cursored secondary that raises an error",
			"['secondary']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				OptionalCursor: &v1.Cursor{
					Sections:        []string{secondaryCursorPrefix + "error"},
					DispatchVersion: 1,
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			1,
			true, // since the secondary was in the cursor, if it errors, the operation fails.
		},
		{
			"cursored multidispatch to default secondary that raises an error",
			"['error']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			1,
			false,
		},
		{
			"cursored multidispatch to unknown secondary",
			"['error']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				OptionalCursor: &v1.Cursor{
					Sections:        []string{secondaryCursorPrefix + "unknown"},
					DispatchVersion: 1,
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			0,
			true,
		},
		{
			"cursored multidispatch to default secondary",
			"['secondary', 'tertiary']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				OptionalCursor: &v1.Cursor{
					Sections:        []string{secondaryCursorPrefix + "secondary"},
					DispatchVersion: 1,
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			2,
			false,
		},
		{
			"cursored multidispatch to non-default secondary",
			"['tertiary', 'secondary']",
			&v1.DispatchLookupResources2Request{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectIds: []string{"foo"},
				TerminalSubject: &corev1.ObjectAndRelation{
					Namespace: "foo",
					ObjectId:  "bar",
					Relation:  "...",
				},
				OptionalCursor: &v1.Cursor{
					Sections:        []string{secondaryCursorPrefix + "secondary"},
					DispatchVersion: 1,
				},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			2,
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// NOTE: we configure the primary to be slow, so that the secondaries are used when applicable.
			conn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 1, sleepTime: 100 * time.Millisecond})
			secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 0 * time.Millisecond})
			tertiaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 3, sleepTime: 0 * time.Millisecond})
			errorConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 4, sleepTime: 0 * time.Millisecond, errorOnLR2: fmt.Errorf("error")})

			parsed, err := ParseDispatchExpression("lookupresources", tc.expr)
			require.NoError(t, err)

			dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
				KeyHandler:             &keys.DirectKeyHandler{},
				DispatchOverallTimeout: 30 * time.Second,
				SecondaryDispatch: map[string]SecondaryDispatch{
					"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
					"tertiary":  {Name: "tertiary", Client: v1.NewDispatchServiceClient(tertiaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
					"error":     {Name: "error", Client: v1.NewDispatchServiceClient(errorConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
				},
				SecondaryDispatchExprs: map[string]*DispatchExpr{
					"lookupresources": parsed,
				},
			})
			require.NoError(t, err)
			require.True(t, dispatcher.ReadyState().IsReady)

			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupResources2Response](t.Context())
			err = dispatcher.DispatchLookupResources2(tc.request, stream)

			if tc.expectedError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Len(t, stream.Results(), 2)
				require.Equal(t, tc.expectedDispatchCount, stream.Results()[0].Metadata.DispatchCount)
			}
		})
	}
}

// TestLRDispatchFallbackToPrimary tests the case where the secondary dispatch returns
// an error, and the primary dispatch is used as a fallback, even though it is slower.
func TestLRDispatchFallbackToPrimary(t *testing.T) {
	results := uint32(10)
	conn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: results, dispatchCount: 1, sleepTime: 1 * time.Millisecond})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 0 * time.Millisecond, errorOnLR2: grpcstatus.Errorf(codes.NotFound, "not available")})

	parsed, err := ParseDispatchExpression("lookupresources", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"lookupresources": parsed,
		},
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupResources2Response](t.Context())
	err = dispatcher.DispatchLookupResources2(&v1.DispatchLookupResources2Request{
		ResourceRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		SubjectRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		SubjectIds: []string{"foo"},
		TerminalSubject: &corev1.ObjectAndRelation{
			Namespace: "foo",
			ObjectId:  "bar",
			Relation:  "...",
		},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	}, stream)
	require.NoError(t, err)

	require.Len(t, stream.Results(), int(results))
	require.Equal(t, uint32(1), stream.Results()[0].Metadata.DispatchCount)
	require.Equal(t, "0", stream.Results()[0].Resource.ResourceId)
}

func TestLSSecondaryDispatch(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		expr                  string
		request               *v1.DispatchLookupSubjectsRequest
		expectedDispatchCount uint32
		expectedError         bool
	}{
		{
			"no multidispatch",
			"['invalid']",
			&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			1,
			false,
		},
		{
			"valid multidispatch",
			"['secondary']",
			&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				SubjectRelation: &corev1.RelationReference{
					Namespace: "somenamespace",
					Relation:  "somerelation",
				},
				ResourceIds: []string{"foo"},
				Metadata: &v1.ResolverMeta{
					DepthRemaining: 50,
					SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
				},
			},
			2,
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// NOTE: we configure the primary to be slow, so that the secondaries are used when applicable.
			conn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 1, sleepTime: 100 * time.Millisecond})
			secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 0 * time.Millisecond})
			tertiaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 3, sleepTime: 0 * time.Millisecond})
			errorConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 4, sleepTime: 0 * time.Millisecond, errorOnLS: fmt.Errorf("error")})

			parsed, err := ParseDispatchExpression("lookupsubjects", tc.expr)
			require.NoError(t, err)

			dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
				KeyHandler:             &keys.DirectKeyHandler{},
				DispatchOverallTimeout: 30 * time.Second,
				SecondaryDispatch: map[string]SecondaryDispatch{
					"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
					"tertiary":  {Name: "tertiary", Client: v1.NewDispatchServiceClient(tertiaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
					"error":     {Name: "error", Client: v1.NewDispatchServiceClient(errorConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
				},
				SecondaryDispatchExprs: map[string]*DispatchExpr{
					"lookupsubjects": parsed,
				},
			})
			require.NoError(t, err)
			require.True(t, dispatcher.ReadyState().IsReady)

			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](t.Context())
			err = dispatcher.DispatchLookupSubjects(tc.request, stream)

			if tc.expectedError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Len(t, stream.Results(), 2)
				require.Equal(t, tc.expectedDispatchCount, stream.Results()[0].Metadata.DispatchCount)
			}
		})
	}
}

// TestLSDispatchFallbackToPrimary tests the case where the secondary dispatch returns
// an error, and the primary dispatch is used as a fallback, even though it is slower.
func TestLSDispatchFallbackToPrimary(t *testing.T) {
	results := uint32(10)
	conn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: results, dispatchCount: 1, sleepTime: 1 * time.Millisecond})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 0 * time.Millisecond, errorOnLS: grpcstatus.Errorf(codes.NotFound, "not available")})

	parsed, err := ParseDispatchExpression("lookupsubjects", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"lookupsubjects": parsed,
		},
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](t.Context())
	err = dispatcher.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
		ResourceRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		SubjectRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		ResourceIds: []string{"foo"},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	}, stream)
	require.NoError(t, err)

	require.Len(t, stream.Results(), int(results))
	require.Equal(t, uint32(1), stream.Results()[0].Metadata.DispatchCount)
	require.Equal(t, "0", stream.Results()[0].FoundSubjectsByResourceId["foo"].FoundSubjects[0].SubjectId)
}

func TestCheckUsesDelayByDefaultForPrimary(t *testing.T) {
	conn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 1, sleepTime: 3 * time.Millisecond})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 3 * time.Millisecond})

	parsed, err := ParseDispatchExpression("check", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 15 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"check": parsed,
		},
		// Long enough that the secondary wins even on a loaded CI runner; the primary stops
		// waiting as soon as the secondary's result ends the race.
		StartingPrimaryHedgingDelay: 5 * time.Second,
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	// Dispatch the check, which should (since it is the first request) apply the starting delay
	// to the primary, thus ensuring the secondary is used without any timeout for either.
	resp, err := dispatcher.DispatchCheck(t.Context(), &v1.DispatchCheckRequest{
		ResourceRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
		ResourceIds:      []string{"foo"},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
		Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
	})
	require.NoError(t, err)
	require.Equal(t, uint32(2), resp.Metadata.DispatchCount)

	// Ensure the digest for the check was updated.
	cast := dispatcher.(*clusterDispatcher)
	// The digest is updated off the dispatch's critical path, so wait for the sample.
	quantile := waitForDigestSamples(t, cast.stats.secondaryDigests["check"], 1, 0.99)
	require.GreaterOrEqual(t, quantile, float64(3))
}

func TestStreamingDispatchDelayByDefaultForPrimary(t *testing.T) {
	conn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: 10, dispatchCount: 1, sleepTime: 3 * time.Millisecond})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: 2, dispatchCount: 2, sleepTime: 3 * time.Millisecond})

	parsed, err := ParseDispatchExpression("lookupsubjects", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 15 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"lookupsubjects": parsed,
		},
		StartingPrimaryHedgingDelay: 10 * time.Second,
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	// Dispatch the lookupsubjects, which should (since it is the first request) add a delay of ~10ms to
	// the primary, thus ensuring the secondary is used without any timeout for either,.
	stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](t.Context())
	err = dispatcher.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
		ResourceRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		SubjectRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		ResourceIds: []string{"foo"},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	}, stream)
	require.NoError(t, err)

	require.Equal(t, uint32(2), stream.Results()[0].Metadata.DispatchCount)
	require.Len(t, stream.Results(), 2)

	// Ensure the digest for the lookupsubjects was updated.
	cast := dispatcher.(*clusterDispatcher)
	// The digest is updated off the dispatch's critical path, so wait for the sample.
	quantile := waitForDigestSamples(t, cast.stats.secondaryDigests["lookupsubjects"], 1, 0.99)
	require.GreaterOrEqual(t, quantile, float64(3))
}

func TestGetPrimaryWaitTime(t *testing.T) {
	conn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: 10, dispatchCount: 1, sleepTime: 3 * time.Millisecond})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: 2, dispatchCount: 2, sleepTime: 3 * time.Millisecond})

	parsed, err := ParseDispatchExpression("check", "['secondary']")
	require.NoError(t, err)

	d, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"check": parsed,
		},
	})
	require.NoError(t, err)
	require.True(t, d.ReadyState().IsReady)

	dispatcher := d.(*clusterDispatcher)

	// Add a bunch of times to the secondary.
	for range 100 {
		dispatcher.stats.secondaryDigests["check"].addResultTime(t.Context(), 2*time.Millisecond)
	}

	// Ensure the primary wait time is ~=2ms.
	require.GreaterOrEqual(t, dispatcher.stats.hedgingDelay("check", tuple.RR("document", "viewer"), tuple.RR("user", "..."), 10*time.Millisecond), 2*time.Millisecond)

	// Mark document#viewer as unsupported.
	dispatcher.stats.unsupported.updateForError(testResourceRelationError{fmt.Errorf("foo"), "document", "viewer"})

	// Ensure the primary wait time for document#viewer is now 0ms.
	require.Equal(t, 0*time.Millisecond, dispatcher.stats.hedgingDelay("check", tuple.RR("document", "viewer"), tuple.RR("user", "..."), 10*time.Millisecond))

	// Ensure the primary wait time for document#editor is still ~=2ms.
	require.GreaterOrEqual(t, dispatcher.stats.hedgingDelay("check", tuple.RR("document", "editor"), tuple.RR("user", "..."), 10*time.Millisecond), 2*time.Millisecond)

	// Mark document#viewer as supported again.
	dispatcher.stats.unsupported.updateForSuccess(tuple.RR("document", "viewer"), tuple.RR("user", "..."))

	// Ensure the primary wait time for document#viewer is now ~=2ms.
	require.GreaterOrEqual(t, dispatcher.stats.hedgingDelay("check", tuple.RR("document", "viewer"), tuple.RR("user", "..."), 10*time.Millisecond), 2*time.Millisecond)
}

func TestCheckUsesMaximumDelayByDefaultForPrimary(t *testing.T) {
	conn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 1, sleepTime: 0 * time.Millisecond})
	// The primary starts immediately, so only the secondary's sleep keeps it from winning. Make
	// it long enough that a slow primary on a loaded CI runner still wins; the secondary stops
	// sleeping as soon as the race is over.
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 5 * time.Second})

	parsed, err := ParseDispatchExpression("check", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 0 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"check": parsed,
		},
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	// Dispatch the check, which should (since it is the first request) add a delay of ~5ms (except the max is 0ms),
	// thus ensuring the primary is used.
	resp, err := dispatcher.DispatchCheck(t.Context(), &v1.DispatchCheckRequest{
		ResourceRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
		ResourceIds:      []string{"foo"},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
		Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
	})
	require.NoError(t, err)
	require.Equal(t, uint32(1), resp.Metadata.DispatchCount)
}

// waitForDigestSamples waits until dal holds count samples, which raceStats records
// asynchronously, and returns the digest's quantile q.
func waitForDigestSamples(t *testing.T, dal *digestAndLock, count uint64, q float64) float64 {
	t.Helper()

	var quantile float64
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		dal.lock.RLock()
		defer dal.lock.RUnlock()
		assert.Equal(c, count, dal.digest.Count())
		quantile = dal.digest.Quantile(q)
	}, 5*time.Second, time.Millisecond)
	return quantile
}

func connectionForDispatching(t *testing.T, svc v1.DispatchServiceServer) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(humanize.MiByte)
	s := grpc.NewServer()

	v1.RegisterDispatchServiceServer(s, svc)

	go func() {
		// Ignore any errors
		_ = s.Serve(listener)
	}()

	conn, err := grpchelpers.NewBufferedClient(listener)
	require.NoError(t, err)

	t.Cleanup(func() {
		conn.Close()
		listener.Close()
		s.Stop()
	})

	return conn
}

func TestSupportedResourceSubjectTracker(t *testing.T) {
	tracker := newSupportedResourceSubjectTracker()

	// Ensure nothing is unsupported.
	require.False(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))

	// Add a random error, which should change nothing.
	tracker.updateForError(fmt.Errorf("some random error"))

	require.False(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))

	// Add an unsupported resource, which should be marked as such.
	unsupportedResourceError := testResourceRelationError{fmt.Errorf("foo"), "document", "viewer"}
	tracker.updateForError(unsupportedResourceError)

	require.True(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))

	// Mark the resource as supported, which should remove the error.
	tracker.updateForSuccess(tuple.RR("document", "viewer"), tuple.RR("user", "..."))

	require.False(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))

	// Mark a subject as unsupported, which should be marked as such.
	unsupportedSubjectError := testSubjectRelationError{fmt.Errorf("foo"), "user", "..."}
	tracker.updateForError(unsupportedSubjectError)

	require.True(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))

	// Mark another resource as unsupported, which should be marked as such.
	unsupportedResourceError2 := testResourceRelationError{fmt.Errorf("foo"), "document", "editor"}
	tracker.updateForError(unsupportedResourceError2)

	require.True(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))
	require.True(t, tracker.isUnsupported(tuple.RR("document", "editor"), tuple.RR("user", "...")))
	require.True(t, tracker.isUnsupported(tuple.RR("document", "editor"), tuple.RR("user2", "...")))
	require.False(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user2", "...")))

	// Mark the subject as supported, which should remove the error.
	tracker.updateForSuccess(tuple.RR("document", "viewer"), tuple.RR("user", "..."))

	require.False(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))
	require.True(t, tracker.isUnsupported(tuple.RR("document", "editor"), tuple.RR("user", "...")))
	require.True(t, tracker.isUnsupported(tuple.RR("document", "editor"), tuple.RR("user2", "...")))
	require.False(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user2", "...")))
}

func TestSupportedResourceSubjectTrackerParallelUpdates(t *testing.T) {
	tracker := newSupportedResourceSubjectTracker()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()

		for range 100 {
			tracker.updateForError(testResourceRelationError{fmt.Errorf("foo"), "document", "viewer"})
		}
	}()

	go func() {
		defer wg.Done()

		for range 100 {
			tracker.updateForSuccess(tuple.RR("document", "editor"), tuple.RR("user", "..."))
		}
	}()

	wg.Wait()

	require.True(t, tracker.isUnsupported(tuple.RR("document", "viewer"), tuple.RR("user", "...")))
	require.False(t, tracker.isUnsupported(tuple.RR("document", "editor"), tuple.RR("user", "...")))
}

func TestCheckToUnsupportedRemovesHedgingDelay(t *testing.T) {
	conn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 1, sleepTime: 1 * time.Millisecond})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{dispatchCount: 2, sleepTime: 0 * time.Millisecond, errorOnCheck: testResourceRelationError{
		fmt.Errorf("foo"), "sometype", "somerel",
	}})

	parsed, err := ParseDispatchExpression("check", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"check": parsed,
		},
		// Far longer than the bound asserted below, so a slow CI runner cannot be mistaken for the
		// delay. The first dispatch does not wait it out: the secondary's error starts the primary.
		StartingPrimaryHedgingDelay: 5 * time.Second,
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	// Dispatch the check, which should (since it is the first request) apply the starting delay to
	// the primary, but fall back to the primary on the secondary's error.
	resp, err := dispatcher.DispatchCheck(t.Context(), &v1.DispatchCheckRequest{
		ResourceRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
		ResourceIds:      []string{"foo"},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
		Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
	})
	require.NoError(t, err)
	require.Equal(t, uint32(1), resp.Metadata.DispatchCount)

	// Ensure the resource relation was marked as unsupported.
	cast := dispatcher.(*clusterDispatcher)
	require.True(t, cast.stats.unsupported.isUnsupported(tuple.RR("sometype", "somerel"), tuple.RR("foo", "bar")))
	require.False(t, cast.stats.unsupported.isUnsupported(tuple.RR("someothertype", "somerel"), tuple.RR("foo", "bar")))

	// Dispatch again, which should hit the primary without any delay.
	startTime := time.Now()
	resp, err = dispatcher.DispatchCheck(t.Context(), &v1.DispatchCheckRequest{
		ResourceRelation: &corev1.RelationReference{Namespace: "sometype", Relation: "somerel"},
		ResourceIds:      []string{"foo"},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
		Subject: &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
	})
	endTime := time.Now()
	require.NoError(t, err)
	require.Equal(t, uint32(1), resp.Metadata.DispatchCount)
	require.Less(t, endTime.Sub(startTime), 1*time.Second)
}

type testResourceRelationError struct {
	error

	definitionName string
	relationName   string
}

func (err testResourceRelationError) GRPCStatus() *grpcstatus.Status {
	return spiceerrors.WithCodeAndDetails(
		err,
		codes.FailedPrecondition,
		&errdetails.ErrorInfo{
			Reason: "UNSUPPORTED_RESOURCE_RELATION",
			Domain: "somedomain",
			Metadata: map[string]string{
				"definition_name": err.definitionName,
				"relation_name":   err.relationName,
			},
		},
	)
}

type testSubjectRelationError struct {
	error

	definitionName string
	relationName   string
}

func (err testSubjectRelationError) GRPCStatus() *grpcstatus.Status {
	return spiceerrors.WithCodeAndDetails(
		err,
		codes.FailedPrecondition,
		&errdetails.ErrorInfo{
			Reason: "UNSUPPORTED_SUBJECT_RELATION",
			Domain: "somedomain",
			Metadata: map[string]string{
				"definition_name": err.definitionName,
				"relation_name":   err.relationName,
			},
		},
	)
}

func TestDALCount(t *testing.T) {
	digest, err := tdigest.New(tdigest.Compression(1000))
	require.NoError(t, err)
	dal := &digestAndLock{
		digest: digest,
		lock:   sync.RWMutex{},
	}

	for i := range minimumDigestCount - 1 {
		uintValue, err := safecast.Convert[uint64](i + 1)
		require.NoError(t, err)

		dal.addResultTime(t.Context(), 3*time.Millisecond)
		require.Equal(t, uintValue, dal.digest.Count())
		require.Equal(t, dal.startingPrimaryHedgingDelay, dal.getWaitTime(10*time.Millisecond))
	}

	// Add the next result, which pushes it over the minimum count and now uses the quantile.
	dal.addResultTime(t.Context(), 3*time.Millisecond)
	require.Equal(t, uint64(minimumDigestCount), dal.digest.Count())
	require.Equal(t, 3*time.Millisecond, dal.getWaitTime(10*time.Millisecond))
}

func TestPrimaryDispatcherErrorReturned(t *testing.T) {
	primaryError := fmt.Errorf("primary dispatcher error")
	secondaryError := fmt.Errorf("secondary dispatcher error")

	// Create fake dispatchers where both primary and secondary fail, but primary fails first
	conn := connectionForDispatching(t, &fakeDispatchSvc{
		dispatchCount: 1,
		sleepTime:     1 * time.Millisecond, // Primary fails quickly
		errorOnLR2:    primaryError,
	})
	secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{
		dispatchCount: 2,
		sleepTime:     10 * time.Millisecond, // Secondary fails slower
		errorOnLR2:    secondaryError,
	})

	parsed, err := ParseDispatchExpression("lookupresources", "['secondary']")
	require.NoError(t, err)

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{
		KeyHandler:             &keys.DirectKeyHandler{},
		DispatchOverallTimeout: 30 * time.Second,
		SecondaryDispatch: map[string]SecondaryDispatch{
			"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 0}, // No delay so primary runs immediately
		},
		SecondaryDispatchExprs: map[string]*DispatchExpr{
			"lookupresources": parsed,
		},
	})
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady)

	stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupResources2Response](t.Context())
	err = dispatcher.DispatchLookupResources2(&v1.DispatchLookupResources2Request{
		ResourceRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		SubjectRelation: &corev1.RelationReference{
			Namespace: "somenamespace",
			Relation:  "somerelation",
		},
		SubjectIds: []string{"foo"},
		TerminalSubject: &corev1.ObjectAndRelation{
			Namespace: "foo",
			ObjectId:  "bar",
			Relation:  "...",
		},
		Metadata: &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		},
	}, stream)

	// Should get the primary dispatcher error when no dispatcher returns results
	require.Error(t, err)
	require.Contains(t, err.Error(), "primary dispatcher error")
	require.NotContains(t, err.Error(), "secondary dispatcher error")
}

func TestReadyStateConnecting(t *testing.T) {
	// localhost:0 is a target address that will never successfully connect — port 0 means "no
	//	specific port." The connection will stay stuck in Connecting state because there's nothing
	//	listening there
	conn, err := grpc.NewClient("localhost:0",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	conn.Connect() // moves state to Connecting

	dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, ClusterDispatcherConfig{KeyHandler: &keys.DirectKeyHandler{}})
	t.Cleanup(func() { dispatcher.Close() })
	require.NoError(t, err)
	require.True(t, dispatcher.ReadyState().IsReady, "expected dispatcher to be ready but was not")
}

// TestStreamedResponsesWithoutMetadata checks that streamed responses a peer sends without
// metadata reach the caller with empty metadata, both from the primary alone and from a race
// with a secondary.
func TestStreamedResponsesWithoutMetadata(t *testing.T) {
	const results = 3

	newDispatcher := func(t *testing.T, exprKey string, withSecondary bool) *clusterDispatcher {
		t.Helper()
		conn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: results, sleepTime: 1 * time.Millisecond, omitMetadata: true})
		config := ClusterDispatcherConfig{
			KeyHandler:             &keys.DirectKeyHandler{},
			DispatchOverallTimeout: 30 * time.Second,
		}
		if withSecondary {
			secondaryConn := connectionForDispatching(t, &fakeDispatchSvc{resultCount: results, omitMetadata: true})
			parsed, err := ParseDispatchExpression(exprKey, "['secondary']")
			require.NoError(t, err)
			config.SecondaryDispatch = map[string]SecondaryDispatch{
				"secondary": {Name: "secondary", Client: v1.NewDispatchServiceClient(secondaryConn), MaximumPrimaryHedgingDelay: 5 * time.Millisecond},
			}
			config.SecondaryDispatchExprs = map[string]*DispatchExpr{exprKey: parsed}
		}

		dispatcher, err := NewClusterDispatcher(v1.NewDispatchServiceClient(conn), conn, config)
		require.NoError(t, err)
		return dispatcher.(*clusterDispatcher)
	}

	resolverMeta := func() *v1.ResolverMeta {
		return &v1.ResolverMeta{
			DepthRemaining: 50,
			SchemaHash:     []byte(datalayer.NoSchemaHashForTesting),
		}
	}
	rr := &corev1.RelationReference{Namespace: "somenamespace", Relation: "somerelation"}

	for _, withSecondary := range []bool{false, true} {
		t.Run(fmt.Sprintf("lookup resources, secondary=%v", withSecondary), func(t *testing.T) {
			dispatcher := newDispatcher(t, "lookupresources", withSecondary)
			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupResources2Response](t.Context())
			err := dispatcher.DispatchLookupResources2(&v1.DispatchLookupResources2Request{
				ResourceRelation: rr,
				SubjectRelation:  rr,
				SubjectIds:       []string{"foo"},
				TerminalSubject:  &corev1.ObjectAndRelation{Namespace: "foo", ObjectId: "bar", Relation: "..."},
				Metadata:         resolverMeta(),
			}, stream)
			require.NoError(t, err)

			require.Len(t, stream.Results(), results)
			for _, result := range stream.Results() {
				require.NotNil(t, result.Metadata)
			}
		})

		t.Run(fmt.Sprintf("lookup subjects, secondary=%v", withSecondary), func(t *testing.T) {
			dispatcher := newDispatcher(t, "lookupsubjects", withSecondary)
			stream := dispatch.NewCollectingDispatchStream[*v1.DispatchLookupSubjectsResponse](t.Context())
			err := dispatcher.DispatchLookupSubjects(&v1.DispatchLookupSubjectsRequest{
				ResourceRelation: rr,
				SubjectRelation:  rr,
				ResourceIds:      []string{"foo"},
				Metadata:         resolverMeta(),
			}, stream)
			require.NoError(t, err)

			require.Len(t, stream.Results(), results)
			for _, result := range stream.Results() {
				require.NotNil(t, result.Metadata)
			}
		})
	}
}
