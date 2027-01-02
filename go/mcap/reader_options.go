package mcap

import (
	"fmt"
	"math"
)

type ReadOrder int

const (
	FileOrder           ReadOrder = 0
	LogTimeOrder        ReadOrder = 1
	ReverseLogTimeOrder ReadOrder = 2
)

type ReadOptions struct {
	// Deprecated: use StartNanos instead
	Start int64
	// Deprecated: use EndNanos instead
	End      int64
	Topics   []string
	UseIndex bool
	Order    ReadOrder

	MetadataCallback func(*Metadata) error

	// ValidateChunkCRCs makes the read fail at a chunk that does not match its CRC. See the
	// ValidatingChunkCRCs option.
	ValidateChunkCRCs bool

	// StartNanos is an inclusive lower bound on message log times. A bound set through
	// StartingAtNanos or StartingAfterNanos takes precedence over it.
	StartNanos uint64
	// EndNanos is an exclusive upper bound on message log times; zero means no upper bound. A
	// bound set through EndingAtNanos or EndingBeforeNanos takes precedence over it.
	EndNanos uint64

	// Bounds set through the StartingAt/StartingAfter/EndingAt/EndingBefore options.
	lower logTimeBound
	upper logTimeBound
}

// logTimeBoundKind says how a logTimeBound's value is to be compared, if at all.
type logTimeBoundKind uint8

const (
	logTimeBoundUnset logTimeBoundKind = iota
	logTimeBoundInclusive
	logTimeBoundExclusive
)

// logTimeBound is one side of a log time range, exactly as the caller provided it.
type logTimeBound struct {
	kind  logTimeBoundKind
	value uint64
}

// logTimeRange is a log time range as inclusive log times, resolved once so that the
// per-message check is two comparisons. The range is empty when first > last. The zero value
// admits only log time 0; construct values with ReadOptions.logTimeBounds.
//
// It is kept to two fields so the compiler holds it in registers when the predicates are
// inlined; a larger struct would be copied to the stack on every message.
type logTimeRange struct {
	first uint64
	last  uint64
}

// includesLogTime reports whether a message logged at logTime falls inside the range.
func (r logTimeRange) includesLogTime(logTime uint64) bool {
	return r.first <= logTime && logTime <= r.last
}

// overlapsLogTimes reports whether any log time in [first, last] falls inside the range.
func (r logTimeRange) overlapsLogTimes(first, last uint64) bool {
	return r.first <= r.last && r.first <= last && first <= r.last
}

// logTimeBounds is the log time range a read is limited to, with each bound kept as provided
// alongside the resolved logTimeRange the iterators use.
type logTimeBounds struct {
	lower logTimeBound
	upper logTimeBound
	// upperFromField is set when upper came from the EndNanos field rather than an option.
	upperFromField bool
	logTimeRange
}

// logTimeBounds returns the option-set bounds, falling back to StartNanos/EndNanos on a side
// without one. Call Finalize first.
func (ro *ReadOptions) logTimeBounds() logTimeBounds {
	bounds := logTimeBounds{lower: ro.lower, upper: ro.upper}
	if bounds.lower.kind == logTimeBoundUnset {
		bounds.lower = logTimeBound{kind: logTimeBoundInclusive, value: ro.StartNanos}
	}
	if bounds.upper.kind == logTimeBoundUnset && ro.EndNanos != 0 {
		bounds.upper = logTimeBound{kind: logTimeBoundExclusive, value: ro.EndNanos}
		bounds.upperFromField = true
	}
	bounds.first, bounds.last = 0, math.MaxUint64
	switch bounds.lower.kind {
	case logTimeBoundInclusive:
		bounds.first = bounds.lower.value
	case logTimeBoundExclusive:
		if bounds.lower.value == math.MaxUint64 {
			return bounds.empty()
		}
		bounds.first = bounds.lower.value + 1
	}
	switch bounds.upper.kind {
	case logTimeBoundInclusive:
		bounds.last = bounds.upper.value
	case logTimeBoundExclusive:
		if bounds.upper.value == 0 {
			return bounds.empty()
		}
		bounds.last = bounds.upper.value - 1
	}
	return bounds
}

func (b logTimeBounds) empty() logTimeBounds {
	b.first, b.last = 1, 0
	return b
}

// isCrossed reports whether the upper bound lies strictly below the lower bound. An empty
// range, such as StartingAtNanos(5) with EndingBeforeNanos(5), is not crossed. The bounds are
// compared as if one more timestamp existed past math.MaxUint64: a lower bound that admits
// nothing sits there, and so does an upper bound that rejects nothing.
func (b logTimeBounds) isCrossed() bool {
	var firstIncluded uint64
	lowerPastEnd := false
	switch b.lower.kind {
	case logTimeBoundInclusive:
		firstIncluded = b.lower.value
	case logTimeBoundExclusive:
		if b.lower.value == math.MaxUint64 {
			lowerPastEnd = true
		} else {
			firstIncluded = b.lower.value + 1
		}
	default:
		return false
	}
	var firstExcluded uint64
	upperPastEnd := false
	switch b.upper.kind {
	case logTimeBoundExclusive:
		// EndNanos at math.MaxUint64, the Messages() default, is the historical "no upper bound".
		if b.upperFromField && b.upper.value == math.MaxUint64 {
			upperPastEnd = true
		} else {
			firstExcluded = b.upper.value
		}
	case logTimeBoundInclusive:
		if b.upper.value == math.MaxUint64 {
			upperPastEnd = true
		} else {
			firstExcluded = b.upper.value + 1
		}
	default:
		upperPastEnd = true
	}
	if upperPastEnd {
		return false
	}
	return lowerPastEnd || firstIncluded > firstExcluded
}

func (ro *ReadOptions) Finalize() {
	if ro.StartNanos == 0 && ro.Start > 0 {
		ro.StartNanos = uint64(ro.Start)
	}
	if ro.EndNanos == 0 && ro.End > 0 {
		ro.EndNanos = uint64(ro.End)
	}
}

type ReadOpt func(*ReadOptions) error

// After limits messages yielded by the reader to those with log times after this timestamp.
//
// Deprecated: the int64 argument does not permit the full range of possible message timestamps,
// use AfterNanos instead.
func After(start int64) ReadOpt {
	return StartingAtNanos(uint64(max(start, 0)))
}

// Before limits messages yielded by the reader to those with log times before this timestamp.
//
// Deprecated: the int64 argument does not permit the full range of possible message timestamps,
// use BeforeNanos instead.
func Before(end int64) ReadOpt {
	if end <= 0 {
		return func(*ReadOptions) error { return nil }
	}
	return EndingBeforeNanos(uint64(end))
}

// StartingAtNanos limits messages yielded by the reader to those with log times at or after this
// timestamp (inclusive lower bound). A later start option overrides an earlier one.
func StartingAtNanos(start uint64) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.lower = logTimeBound{kind: logTimeBoundInclusive, value: start}
		return nil
	}
}

// StartingAfterNanos limits messages yielded by the reader to those with log times strictly after
// this timestamp (exclusive lower bound). Passing math.MaxUint64 yields nothing: a valid empty
// query on its own or with EndingAtNanos(math.MaxUint64), a crossed range with any other end
// option. A later start option overrides an earlier one.
func StartingAfterNanos(start uint64) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.lower = logTimeBound{kind: logTimeBoundExclusive, value: start}
		return nil
	}
}

// EndingAtNanos limits messages yielded by the reader to those with log times at or before this
// timestamp (inclusive upper bound). Passing math.MaxUint64 means no upper bound. A later end
// option overrides an earlier one.
func EndingAtNanos(end uint64) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.upper = logTimeBound{kind: logTimeBoundInclusive, value: end}
		return nil
	}
}

// EndingBeforeNanos limits messages yielded by the reader to those with log times strictly before
// this timestamp (exclusive upper bound). A later end option overrides an earlier one.
func EndingBeforeNanos(end uint64) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.upper = logTimeBound{kind: logTimeBoundExclusive, value: end}
		return nil
	}
}

// AfterNanos limits messages yielded by the reader to those with log times at or after this
// timestamp. Despite the name, the bound is inclusive.
//
// Deprecated: use StartingAtNanos, which has the same behavior.
func AfterNanos(start uint64) ReadOpt {
	return StartingAtNanos(start)
}

// BeforeNanos limits messages yielded by the reader to those with log times strictly before this
// timestamp (exclusive upper bound).
//
// Deprecated: use EndingBeforeNanos, which has the same behavior.
func BeforeNanos(end uint64) ReadOpt {
	return EndingBeforeNanos(end)
}

func WithTopics(topics []string) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.Topics = topics
		return nil
	}
}

func InOrder(order ReadOrder) ReadOpt {
	return func(ro *ReadOptions) error {
		if !ro.UseIndex && order != FileOrder {
			return fmt.Errorf("only file-order reads are supported when not using index")
		}
		ro.Order = order
		return nil
	}
}

func UsingIndex(useIndex bool) ReadOpt {
	return func(ro *ReadOptions) error {
		if ro.Order != FileOrder && !useIndex {
			return fmt.Errorf("only file-order reads are supported when not using index")
		}
		ro.UseIndex = useIndex
		return nil
	}
}

// ValidatingChunkCRCs sets whether the CRC of each chunk is checked before any messages are returned
// from it. The default is false. The read fails with ErrInvalidChunkCRC at a chunk that does not
// match its CRC. Chunks written without a CRC are not checked. Neither are chunks that are skipped
// because of the topics or the time range, which only happens when reading with the index, unless they
// are searched for channels or schemas that are missing from the summary section. Damage to a
// compressed chunk often makes decompression fail first, with a different error.
//
// When reading without the index, each chunk is decompressed in full before its first message is
// returned. If the file is cut off inside a chunk, no messages are returned from that chunk.
func ValidatingChunkCRCs(validate bool) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.ValidateChunkCRCs = validate
		return nil
	}
}

// WithMetadataCallback calls callback with each metadata record in the MCAP. When reading with the
// index, this happens before the first message is returned. Otherwise, including when the file has no
// chunk indexes, each record is reported when the read reaches it.
//
// With the index, if the statistics count more metadata than the summary indexes, or the summary has
// neither statistics nor a metadata index, the first read also visits the header of every record in
// the data section. This can be slow on a large file or a remote input, and a corrupt record there
// can make the read fail. If the summary has a metadata index but no statistics, only the indexed
// metadata is reported. To get all of it, use UsingIndex(false) and read to the end.
func WithMetadataCallback(callback func(*Metadata) error) ReadOpt {
	return func(ro *ReadOptions) error {
		ro.MetadataCallback = callback
		return nil
	}
}
