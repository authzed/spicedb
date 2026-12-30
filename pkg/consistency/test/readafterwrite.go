package test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	v1 "github.com/authzed/authzed-go/proto/authzed/api/v1"

	"github.com/authzed/spicedb/internal/testserver"
	"github.com/authzed/spicedb/pkg/datastore"
)

const (
	readAfterWriteDuration   = 5 * time.Second
	readAfterWriteWriters    = 8
	readAfterWriteBackground = 32
)

// fullyConsistentReadAfterWrite checks that a fully_consistent request sees a
// write that was acknowledged before the request. It runs against one SpiceDB
// server with the default datastore proxies, on an empty datastore.
//
// Background callers send fully_consistent checks without a stop. Thus the
// server always has a head revision call in progress. Each writer uses its own
// relationships, and it does these steps in a loop:
//  1. Write a relationship. Then check it with fully_consistent. The check
//     must find the permission.
//  2. Delete the relationship. Then check it with fully_consistent. The check
//     must not find the permission.
func fullyConsistentReadAfterWrite(t *testing.T, ds datastore.Datastore) {
	conn := testserver.TestClusterWithDispatch(t, 1, ds)[0]

	_, err := v1.NewSchemaServiceClient(conn).WriteSchema(t.Context(), &v1.WriteSchemaRequest{
		Schema: `definition user {}
definition document {
	relation viewer: user
	permission view = viewer
}`,
	})
	require.NoError(t, err)

	// The writers stop at end. The requests do not use end as a deadline,
	// because then a request in progress at end fails.
	end := time.Now().Add(readAfterWriteDuration)
	running := func() bool { return time.Now().Before(end) && !t.Failed() }

	ctx, cancelBackground := context.WithCancel(t.Context())
	var background sync.WaitGroup
	for i := range readAfterWriteBackground {
		background.Go(func() {
			check := checkRequest(fmt.Sprintf("background%d", i), "user0")
			for ctx.Err() == nil {
				_, _ = v1.NewPermissionsServiceClient(conn).CheckPermission(ctx, check)
			}
		})
	}

	var rounds, missedWrites, missedDeletes atomic.Uint64
	var writers sync.WaitGroup
	for i := range readAfterWriteWriters {
		writers.Go(func() {
			for n := 0; running(); n++ {
				doc, user := fmt.Sprintf("writer%d_%d", i, n), fmt.Sprintf("user%d_%d", i, n)

				if !writeRelationship(t, conn, v1.RelationshipUpdate_OPERATION_TOUCH, doc, user) {
					return
				}
				has, ok := checkFullyConsistent(t, conn, doc, user)
				if !ok {
					return
				}
				if !has {
					missedWrites.Add(1)
				}

				if !writeRelationship(t, conn, v1.RelationshipUpdate_OPERATION_DELETE, doc, user) {
					return
				}
				has, ok = checkFullyConsistent(t, conn, doc, user)
				if !ok {
					return
				}
				if has {
					missedDeletes.Add(1)
				}
				rounds.Add(1)
			}
		})
	}
	writers.Wait()
	cancelBackground()
	background.Wait()

	t.Logf("%d rounds: %d checks after a write did not see it, %d checks after a delete did not see it",
		rounds.Load(), missedWrites.Load(), missedDeletes.Load())
	require.NotZero(t, rounds.Load())
	require.Zero(t, missedWrites.Load(), "fully_consistent checks after an acknowledged write")
	require.Zero(t, missedDeletes.Load(), "fully_consistent checks after an acknowledged delete")
}

func checkRequest(doc, user string) *v1.CheckPermissionRequest {
	return &v1.CheckPermissionRequest{
		Consistency: &v1.Consistency{Requirement: &v1.Consistency_FullyConsistent{FullyConsistent: true}},
		Resource:    &v1.ObjectReference{ObjectType: "document", ObjectId: doc},
		Permission:  "view",
		Subject:     &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: user}},
	}
}

// writeRelationship returns false if the write failed. A failed write fails
// the test.
func writeRelationship(t *testing.T, conn *grpc.ClientConn, op v1.RelationshipUpdate_Operation, doc, user string) bool {
	_, err := v1.NewPermissionsServiceClient(conn).WriteRelationships(t.Context(), &v1.WriteRelationshipsRequest{
		Updates: []*v1.RelationshipUpdate{{
			Operation: op,
			Relationship: &v1.Relationship{
				Resource: &v1.ObjectReference{ObjectType: "document", ObjectId: doc},
				Relation: "viewer",
				Subject:  &v1.SubjectReference{Object: &v1.ObjectReference{ObjectType: "user", ObjectId: user}},
			},
		}},
	})
	if err != nil {
		t.Errorf("write relationship: %v", err)
		return false
	}
	return true
}

// checkFullyConsistent returns whether the user has the permission. The second
// result is false if the check failed. A failed check fails the test.
func checkFullyConsistent(t *testing.T, conn *grpc.ClientConn, doc, user string) (bool, bool) {
	resp, err := v1.NewPermissionsServiceClient(conn).CheckPermission(t.Context(), checkRequest(doc, user))
	if err != nil {
		t.Errorf("check permission: %v", err)
		return false, false
	}
	return resp.Permissionship == v1.CheckPermissionResponse_PERMISSIONSHIP_HAS_PERMISSION, true
}
