package dispatch

import (
	"testing"

	"github.com/stretchr/testify/require"

	v1 "github.com/authzed/spicedb/pkg/proto/dispatch/v1"
)

func TestAddResponseMetadata(t *testing.T) {
	existing := &v1.ResponseMeta{DispatchCount: 1, CachedDispatchCount: 2, DepthRequired: 3}

	AddResponseMetadata(existing, &v1.ResponseMeta{DispatchCount: 4, CachedDispatchCount: 5, DepthRequired: 2})
	require.Equal(t, &v1.ResponseMeta{DispatchCount: 5, CachedDispatchCount: 7, DepthRequired: 3}, existing)

	// Nil incoming metadata leaves the existing metadata unchanged.
	AddResponseMetadata(existing, nil)
	require.Equal(t, &v1.ResponseMeta{DispatchCount: 5, CachedDispatchCount: 7, DepthRequired: 3}, existing)
}
