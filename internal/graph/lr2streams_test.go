package graph

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/cursor"
)

func TestRunCheckerRejectsOutOfRangeCursorOffset(t *testing.T) {
	for _, offset := range []int{-1, 2} {
		t.Run(strconv.Itoa(offset), func(t *testing.T) {
			runner := &checkAndDispatchRunner{
				filteredSubjectIDs: []string{"one"},
				dispatchChunkSize:  1,
				lock:               &sync.Mutex{},
				ci:                 cursorInformation{limits: newLimitTracker(1)},
			}
			err := runner.runChecker(t.Context(), offset)
			require.ErrorAs(t, err, &cursor.InvalidCursorError{})
		})
	}
}

func TestRunCheckerAcceptsOffsetAtEnd(t *testing.T) {
	runner := &checkAndDispatchRunner{
		filteredSubjectIDs: []string{"one"},
		dispatchChunkSize:  1,
		lock:               &sync.Mutex{},
		ci:                 cursorInformation{limits: newLimitTracker(1)},
	}
	require.NoError(t, runner.runChecker(t.Context(), 1))
}
