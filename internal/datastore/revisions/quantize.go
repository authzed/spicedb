package revisions

import (
	"math"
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
	interval := quantization.Nanoseconds()
	if interval <= 0 {
		return now.ConstructForTimestamp(delayedNow), 0
	}

	k := floorDiv(delayedNow, interval)
	return now.ConstructForTimestamp(k * interval), time.Duration((k+1)*interval - delayedNow)
}

// NewQuantization returns the revisions Quantize rounds to, as revisions of type R.
// It returns nil if quantization is disabled.
func NewQuantization[R WithTimestampRevision](zero R, quantization time.Duration) datastore.RevisionQuantization {
	if quantization.Nanoseconds() <= 0 {
		return nil
	}
	return timestampQuantization[R]{zero: zero, interval: quantization.Nanoseconds()}
}

type timestampQuantization[R WithTimestampRevision] struct {
	zero     R
	interval int64
}

// Boundary computes the same revision Quantize returns for window k.
func (q timestampQuantization[R]) Boundary(k int64) datastore.Revision {
	return q.zero.ConstructForTimestamp(k * q.interval)
}

func (q timestampQuantization[R]) Window(rev datastore.Revision) (int64, bool) {
	r, ok := rev.(R)
	if !ok {
		return 0, false
	}

	ts := r.TimestampNanoSec()
	k := floorDiv(ts, q.interval)
	// A revision whose timestamp is exactly on a boundary can still sort after it:
	// an HLC revision with a non-zero logical clock does.
	if ts%q.interval != 0 || rev.GreaterThan(q.Boundary(k)) {
		k++
	}

	// Boundary(k-1) and Boundary(k) must not overflow. The second check also
	// catches k++ wrapping to MinInt64.
	if k > math.MaxInt64/q.interval || k <= math.MinInt64/q.interval {
		return 0, false
	}
	return k, true
}

// floorDiv returns n/d rounded down, for d > 0. Go's / rounds toward zero, which
// for a negative timestamp would pick the boundary above it instead of below.
// The standard library has no integer floor division, and math.Floor loses
// precision on nanosecond timestamps.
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
