package revisions

import (
	"fmt"
	"reflect"
	"time"

	"github.com/authzed/spicedb/pkg/datastore"
)

// Quantize rounds a timestamp-based "now" revision down to a quantization
// boundary, after subtracting the follower-read delay, and reports how long the
// result remains valid: until the next boundary. A zero quantization returns
// the delayed now unchanged with no validity.
//
// This is the in-Go quantization used by datastores whose revision is a clock
// reading (CockroachDB, Spanner, memdb). Datastores that quantize in SQL
// (Postgres, MySQL) compute validFor in their query and do not use this helper.
func Quantize(now WithTimestampRevision, followerReadDelay, quantization time.Duration) (WithTimestampRevision, time.Duration) {
	delayedNow := now.TimestampNanoSec() - followerReadDelay.Nanoseconds()
	if quantization.Nanoseconds() <= 0 {
		return now.ConstructForTimestamp(delayedNow), 0
	}

	grid := quantizationGrid{zero: now, interval: quantization.Nanoseconds()}
	k := floorDiv(delayedNow, grid.interval)
	return grid.boundary(k), time.Duration((k+1)*grid.interval - delayedNow)
}

// NewQuantizationGrid returns the grid of revisions Quantize rounds to for the
// given quantization, as revisions of zero's type, or nil if quantization is
// disabled.
func NewQuantizationGrid(zero WithTimestampRevision, quantization time.Duration) datastore.RevisionQuantizationGrid {
	if quantization.Nanoseconds() <= 0 {
		return nil
	}
	return quantizationGrid{zero: zero, interval: quantization.Nanoseconds()}
}

type quantizationGrid struct {
	zero     WithTimestampRevision
	interval int64
}

func (g quantizationGrid) Boundary(k int64) datastore.Revision {
	return g.boundary(k)
}

func (g quantizationGrid) boundary(k int64) WithTimestampRevision {
	return g.zero.ConstructForTimestamp(k * g.interval)
}

func (g quantizationGrid) Window(rev datastore.Revision) (int64, error) {
	timestamped, ok := rev.(WithTimestampRevision)
	if !ok || reflect.TypeOf(rev) != reflect.TypeOf(g.zero) {
		return 0, fmt.Errorf("expected a revision of type %T, got %T", g.zero, rev)
	}

	ts := timestamped.TimestampNanoSec()
	k := floorDiv(ts, g.interval)
	if ts%g.interval != 0 {
		return k + 1, nil
	}

	// Only a revision on a grid point can fall after its boundary, e.g. an HLC
	// revision with a non-zero logical clock.
	if rev.GreaterThan(g.boundary(k)) {
		return k + 1, nil
	}
	return k, nil
}

func floorDiv(n, d int64) int64 {
	q := n / d
	if n%d < 0 {
		q--
	}
	return q
}

// CheckGCWindow verifies that the given revision is within the datastore's
// software GC window relative to the current time: not so old that it has
// (likely) been garbage collected, and not from the future.
func CheckGCWindow(now, rev WithTimestampRevision, gcWindow time.Duration) error {
	nowNanos := now.TimestampNanoSec()
	revisionNanos := rev.TimestampNanoSec()

	isStale := revisionNanos < (nowNanos - gcWindow.Nanoseconds())
	if isStale {
		return datastore.NewInvalidRevisionErr(rev, datastore.RevisionStale)
	}

	isUnknown := revisionNanos > nowNanos
	if isUnknown {
		return datastore.NewInvalidRevisionErr(rev, datastore.CouldNotDetermineRevision)
	}

	return nil
}
