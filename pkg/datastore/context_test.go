package datastore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// ctxErrDatastore returns the error of the context that it gets.
type ctxErrDatastore struct {
	Datastore
}

func (ctxErrDatastore) HeadRevision(ctx context.Context) (RevisionWithSchemaHash, error) {
	return RevisionWithSchemaHash{Revision: NoRevision}, ctx.Err()
}

func TestSeparatingContextProxyPassesHeadRevisionContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := NewSeparatingContextDatastoreProxy(ctxErrDatastore{}).HeadRevision(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
