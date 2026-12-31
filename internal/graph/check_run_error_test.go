package graph

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunReturnsChunkError(t *testing.T) {
	dispatchErr := errors.New("dispatch failed")
	for _, limit := range []uint16{1, 2, 10} {
		t.Run(fmt.Sprintf("limit/%d", limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			children := make([]int, 100)
			for i := range children {
				children[i] = i
			}
			results, err := run(ctx, currentRequestContext{}, children,
				func(ctx context.Context, crc currentRequestContext, child int) CheckResult {
					if child == 0 {
						return noMembers()
					}
					return checkResultError(dispatchErr, emptyMetadata)
				}, limit)

			require.ErrorIs(t, err, dispatchErr)
			require.NotEmpty(t, results)
			require.ErrorIs(t, results[len(results)-1].Err, dispatchErr)
		})
	}
}

func TestRunReturnsAllSuccessfulChunks(t *testing.T) {
	results, err := run(t.Context(), currentRequestContext{}, make([]int, 10),
		func(ctx context.Context, crc currentRequestContext, child int) CheckResult {
			return noMembers()
		}, 2)
	require.NoError(t, err)
	require.Len(t, results, 10)
}
