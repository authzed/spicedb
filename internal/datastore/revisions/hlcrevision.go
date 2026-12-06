package revisions

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/ccoveille/go-safecast/v2"
	"github.com/shopspring/decimal"
	"google.golang.org/grpc/codes"

	"github.com/authzed/spicedb/pkg/datastore"
	"github.com/authzed/spicedb/pkg/spiceerrors"
)

var zeroHLC = HLCRevision{}

// NOTE: This *must* match the length defined in CRDB or the implementation below will break.
const logicalClockLength = 10

// logicalClockOffset is the fixed bias added to a parsed logical clock before it is stored in
// HLCRevision.logicalclock, and subtracted back by String() and InexactFloat64(). It is added to
// EVERY logical clock, so it cancels out of all comparisons and of the String() round trip for
// valid revisions.
//
// Its value is load-bearing and MUST NOT change: it is baked into durable HLC sort keys as their
// last four bytes (0x48 0x76 0xe8 0x00, pinned by TestHLCSortKeyEncodingIsStable) and into every
// ZedToken already emitted. Changing it would reinterpret stored sort keys and tokens.
//
// History: this was written as uint32(math.Pow10(logicalClockLength + 1)), i.e. uint32(1e11). 1e11
// does NOT fit a uint32 (max 4294967295), so Go truncated it at build time to 1e11 mod 2^32 =
// 1215752192. The HLCRevision doc comment intends an 11-digit sentinel, but an 11-digit sentinel
// cannot fit a uint32 at ALL. The value is now written out explicitly so the real stored offset is
// visible and no longer depends on silent overflow; widening the stored clock to fit the full
// sentinel is the uint64 follow-up noted in parseHLCRevisionString, NOT this change.
const logicalClockOffset uint32 = 1215752192

// maxLogicalClock is the largest logical clock a revision string may carry. parseHLCRevisionString
// stores logicalClockOffset + logicalClock in a uint32, so any larger logical clock would overflow
// that uint32; such values are rejected as invalid input rather than wrapped or treated as a bug.
const maxLogicalClock = uint64(math.MaxUint32) - uint64(logicalClockOffset)

// hlcSortKeyLength is the width of an HLC sort key: 8 bytes of wall time, then 4 of logical clock.
const hlcSortKeyLength = 12

// HLCRevision is a revision that is a hybrid logical clock, stored as two integers.
// The first integer is the timestamp in nanoseconds, and the second integer is the
// logical clock defined as 11 digits, with the first digit being ignored to ensure
// precision of the given logical clock.
type HLCRevision struct {
	time         int64
	logicalclock uint32
}

// invalidRevisionStringErr is the error returned when a revision string cannot be parsed. Such a
// string reaches parseHLCRevisionString ONLY from a client: a ZedToken or cursor decodes through
// zedtoken.DecodeRevision / cursor decoding -> RevisionFromString -> here. ZedTokens and cursors are
// FULLY opaque — clients MUST NOT build or modify them in any way whatsoever — so a value that fails
// to parse means the client tampered with or corrupted an opaque token. That fault is the client's,
// so the error is well-typed as InvalidArgument.
//
// Returning this well-typed error is a NICE-TO-HAVE for clients, NOT a security feature: opacity is
// the client's contract to keep and nothing here protects SpiceDB. It MUST be a status error and
// NOT a bare fmt.Errorf: the cursor decode path (pkg/cursor) wraps the result with %w and attaches
// no gRPC code, so a bare error surfaces to the client as a 500 (Unknown) instead of a 400.
func invalidRevisionStringErr(revisionStr string) error {
	return spiceerrors.WithCodeAndDetailsAsError(
		fmt.Errorf("invalid revision string: %q", revisionStr),
		codes.InvalidArgument,
	)
}

// parseHLCRevisionString parses a string into a hybrid logical clock revision.
func parseHLCRevisionString(revisionStr string) (datastore.Revision, error) {
	pieces := strings.Split(revisionStr, ".")
	if len(pieces) == 1 {
		// If there is no decimal point, assume the revision is a timestamp.
		timestamp, err := strconv.ParseInt(pieces[0], 10, 64)
		if err != nil {
			return datastore.NoRevision, invalidRevisionStringErr(revisionStr)
		}
		return HLCRevision{timestamp, logicalClockOffset}, nil
	}

	if len(pieces) != 2 {
		return datastore.NoRevision, invalidRevisionStringErr(revisionStr)
	}

	timestamp, err := strconv.ParseInt(pieces[0], 10, 64)
	if err != nil {
		return datastore.NoRevision, invalidRevisionStringErr(revisionStr)
	}

	// A fraction wider than the CRDB contract (logicalClockLength digits) can only come from a
	// tampered or corrupted opaque token, so it is malformed client INPUT, not a SpiceDB bug. See
	// invalidRevisionStringErr for why the error is InvalidArgument and a nice-to-have, not a guard.
	//
	// This site previously returned MustBugf. That MustBugf was INTENTIONAL — it was there to catch
	// a SpiceDB bug that emits a malformed revision — but it mis-classified client token tampering as
	// a SpiceDB bug: in production it captured a full stack trace (leaked to the client) and under
	// tests it panicked. Genuine invariant violations still use MustBugf (see the safecast below).
	if len(pieces[1]) > logicalClockLength {
		return datastore.NoRevision, invalidRevisionStringErr(revisionStr)
	}

	paddedLogicalClockStr := pieces[1] + strings.Repeat("0", logicalClockLength-len(pieces[1]))
	logicalclock, err := strconv.ParseUint(paddedLogicalClockStr, 10, 64)
	if err != nil {
		return datastore.NoRevision, invalidRevisionStringErr(revisionStr)
	}

	// Reject logical clocks that do not fit the stored representation. The parser adds
	// logicalClockOffset and keeps the sum in a uint32 (HLCRevision.logicalclock), so any logical
	// clock above maxLogicalClock would overflow that uint32. Before this guard two ranges broke:
	//   - (maxLogicalClock, MaxUint32]      wrapped silently at the offset add below and round-tripped
	//                                        through String() to garbage, e.g.
	//                                        "1234567890.4000000000" -> "1234567890.-294967296".
	//   - (MaxUint32, 10^logicalClockLength) hit a MustBugf (BUG: + stack in prod, panic in tests),
	//                                        e.g. "1234567890.5" (fixed-point fraction 5000000000).
	// Both are malformed CLIENT input, so both now return the clean "invalid revision string" error
	// -> InvalidArgument, with no stack trace and no panic.
	//
	// Known limitation: the CRDB contract allows a logicalClockLength-digit fraction (up to
	// 9999999999), which does NOT fit a uint32 even without the offset. Real CRDB logical clocks are
	// small per-nanosecond counters that sit far inside maxLogicalClock, so no valid revision is
	// rejected. Accepting the full range needs HLCRevision.logicalclock widened to uint64, which
	// changes the durable sort-key width (hlcSortKeyLength) and the pinned bytes in
	// TestHLCSortKeyEncodingIsStable — a deliberate follow-up, NOT this change.
	if logicalclock > maxLogicalClock {
		return datastore.NoRevision, invalidRevisionStringErr(revisionStr)
	}

	// Safe by the guard above: logicalclock <= maxLogicalClock < MaxUint32, so the cast cannot fail
	// and uintLogicalClock + logicalClockOffset cannot overflow a uint32. A failure HERE would be a
	// genuine invariant violation, so MustBugf (not an input error) is correct at this site.
	uintLogicalClock, err := safecast.Convert[uint32](logicalclock)
	if err != nil {
		return datastore.NoRevision, spiceerrors.MustBugf("could not cast logicalclock to uint32: %v", err)
	}

	return HLCRevision{timestamp, uintLogicalClock + logicalClockOffset}, nil
}

// HLCRevisionFromString parses a string into a hybrid logical clock revision.
func HLCRevisionFromString(revisionStr string) (HLCRevision, error) {
	rev, err := parseHLCRevisionString(revisionStr)
	if err != nil {
		return zeroHLC, err
	}

	return rev.(HLCRevision), nil
}

// NewForHLC creates a new revision for the given hybrid logical clock.
func NewForHLC(decimal decimal.Decimal) (HLCRevision, error) {
	rev, err := HLCRevisionFromString(decimal.String())
	if err != nil {
		return zeroHLC, fmt.Errorf("invalid HLC decimal: %v (%s) => %w", decimal, decimal.String(), err)
	}

	return rev, nil
}

// NewHLCForTime creates a new revision for the given time.
func NewHLCForTime(time time.Time) HLCRevision {
	return HLCRevision{time.UnixNano(), logicalClockOffset}
}

func (hlc HLCRevision) ByteSortable() bool {
	return true
}

// AppendSortKey implements datastore.SortKeyRevision. Keys are hlcSortKeyLength bytes.
func (hlc HLCRevision) AppendSortKey(dst []byte) []byte {
	// Wall time then logical clock: the same two fields, in the same order, that LessThan and
	// GreaterThan compare, so the two orders cannot disagree. The logical clock goes in as stored,
	// logicalClockOffset included, and as the uint32 it is - again, exactly what LessThan reads.
	dst = appendOrderedInt64(dst, hlc.time)
	return binary.BigEndian.AppendUint32(dst, hlc.logicalclock)
}

func (hlc HLCRevision) Equal(rhs datastore.Revision) bool {
	if rhs == datastore.NoRevision {
		rhs = zeroHLC
	}

	rhsHLC := rhs.(HLCRevision)
	return hlc.time == rhsHLC.time && hlc.logicalclock == rhsHLC.logicalclock
}

func (hlc HLCRevision) GreaterThan(rhs datastore.Revision) bool {
	if rhs == datastore.NoRevision {
		rhs = zeroHLC
	}

	rhsHLC := rhs.(HLCRevision)
	return hlc.time > rhsHLC.time || (hlc.time == rhsHLC.time && hlc.logicalclock > rhsHLC.logicalclock)
}

func (hlc HLCRevision) LessThan(rhs datastore.Revision) bool {
	if rhs == datastore.NoRevision {
		rhs = zeroHLC
	}

	rhsHLC := rhs.(HLCRevision)
	return hlc.time < rhsHLC.time || (hlc.time == rhsHLC.time && hlc.logicalclock < rhsHLC.logicalclock)
}

func (hlc HLCRevision) String() string {
	logicalClockString := strconv.FormatInt(int64(hlc.logicalclock)-int64(logicalClockOffset), 10)
	return strconv.FormatInt(hlc.time, 10) + "." + strings.Repeat("0", logicalClockLength-len(logicalClockString)) + logicalClockString
}

func (hlc HLCRevision) TimestampNanoSec() int64 {
	return hlc.time
}

func (hlc HLCRevision) InexactFloat64() float64 {
	return float64(hlc.time) + float64(hlc.logicalclock-logicalClockOffset)/math.Pow10(logicalClockLength)
}

func (hlc HLCRevision) ConstructForTimestamp(timestamp int64) WithTimestampRevision {
	return HLCRevision{timestamp, logicalClockOffset}
}

func (hlc HLCRevision) AsDecimal() (decimal.Decimal, error) {
	return decimal.NewFromString(hlc.String())
}

var (
	_ datastore.Revision        = HLCRevision{}
	_ datastore.SortKeyRevision = HLCRevision{}
	_ WithTimestampRevision     = HLCRevision{}
)

// HLCKeyFunc is used to convert a simple HLC for use in maps.
func HLCKeyFunc(r HLCRevision) HLCRevision {
	return r
}

// HLCKeyLessThanFunc is used to compare keys created by the HLCKeyFunc.
func HLCKeyLessThanFunc(lhs, rhs HLCRevision) bool {
	return lhs.time < rhs.time || (lhs.time == rhs.time && lhs.logicalclock < rhs.logicalclock)
}
