package revisions

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/datastore"
)

func TestQuantizationGridDisabled(t *testing.T) {
	require.Nil(t, NewQuantizationGrid(TimestampRevision(0), 0))
}

func TestQuantizeRoundsOntoGrid(t *testing.T) {
	const quantization = 5 * time.Second
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // deterministic test input

	for _, zero := range []WithTimestampRevision{TimestampRevision(0), HLCRevision{}} {
		grid := NewQuantizationGrid(zero, quantization)
		for range 1000 {
			now := zero.ConstructForTimestamp(rng.Int64N(1 << 62))
			delay := time.Duration(rng.Int64N(int64(time.Minute)))

			quantized, validFor := Quantize(now, delay, quantization)
			k, ok := grid.Window(quantized)
			require.True(t, ok)
			require.True(t, grid.Boundary(k).Equal(quantized))
			require.Equal(t, now.TimestampNanoSec()-delay.Nanoseconds()+validFor.Nanoseconds(), grid.Boundary(k+1).(WithTimestampRevision).TimestampNanoSec())
		}
	}
}

func TestQuantizationGridWindow(t *testing.T) {
	const quantization = 10 * time.Nanosecond

	hlc := func(s string) datastore.Revision {
		rev, err := HLCRevisionFromString(s)
		require.NoError(t, err)
		return rev
	}

	tcs := []struct {
		name string
		zero WithTimestampRevision
		rev  datastore.Revision
		want int64
	}{
		{"timestamp on boundary", TimestampRevision(0), TimestampRevision(100), 10},
		{"timestamp after boundary", TimestampRevision(0), TimestampRevision(101), 11},
		{"timestamp before boundary", TimestampRevision(0), TimestampRevision(99), 10},
		{"timestamp zero", TimestampRevision(0), TimestampRevision(0), 0},
		{"timestamp before zero", TimestampRevision(0), TimestampRevision(-1), 0},
		{"hlc on boundary", HLCRevision{}, hlc("100"), 10},
		{"hlc logical clock past boundary", HLCRevision{}, hlc("100.0000000001"), 11},
		{"hlc before boundary", HLCRevision{}, hlc("99.0000000005"), 10},
		{"hlc after boundary", HLCRevision{}, hlc("101"), 11},
	}
	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			grid := NewQuantizationGrid(tc.zero, quantization)
			k, ok := grid.Window(tc.rev)
			require.True(t, ok)
			require.Equal(t, tc.want, k)
			require.True(t, grid.Boundary(k-1).LessThan(tc.rev))
			require.False(t, tc.rev.GreaterThan(grid.Boundary(k)))
		})
	}
}

func TestQuantizationGridWindowRejectsOverflowingBoundaries(t *testing.T) {
	const quantization = 10 * time.Nanosecond
	lastBoundary := int64(math.MaxInt64 / quantization * quantization)

	hlc := func(s string) datastore.Revision {
		rev, err := HLCRevisionFromString(s)
		require.NoError(t, err)
		return rev
	}

	timestamps := NewQuantizationGrid(TimestampRevision(0), quantization)
	k, ok := timestamps.Window(TimestampRevision(lastBoundary))
	require.True(t, ok)
	require.True(t, timestamps.Boundary(k).Equal(TimestampRevision(lastBoundary)))

	_, ok = timestamps.Window(TimestampRevision(lastBoundary + 1))
	require.False(t, ok)
	_, ok = timestamps.Window(TimestampRevision(math.MaxInt64))
	require.False(t, ok)
	_, ok = timestamps.Window(TimestampRevision(math.MinInt64))
	require.False(t, ok)

	hlcs := NewQuantizationGrid(HLCRevision{}, quantization)
	_, ok = hlcs.Window(hlc(fmt.Sprintf("%d", lastBoundary)))
	require.True(t, ok)
	_, ok = hlcs.Window(hlc(fmt.Sprintf("%d.0000000001", lastBoundary)))
	require.False(t, ok)

	// With a 1ns interval every timestamp is a boundary, so k itself sits at the int64 limits.
	_, ok = NewQuantizationGrid(TimestampRevision(0), time.Nanosecond).Window(TimestampRevision(math.MinInt64))
	require.False(t, ok)
	_, ok = NewQuantizationGrid(HLCRevision{}, time.Nanosecond).Window(hlc(fmt.Sprintf("%d.0000000001", int64(math.MaxInt64))))
	require.False(t, ok)
}

func TestQuantizationGridWindowRejectsForeignRevisions(t *testing.T) {
	grid := NewQuantizationGrid(HLCRevision{}, time.Second)
	_, ok := grid.Window(TimestampRevision(1))
	require.False(t, ok)
	_, ok = grid.Window(datastore.NoRevision)
	require.False(t, ok)
}
