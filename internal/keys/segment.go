// Parallel scan segments: the 32-bit partition hash space cut into
// contiguous, balanced ranges.

package keys

import "fmt"

// MaxTotalSegments is the largest TotalSegments DynamoDB accepts.
const MaxTotalSegments = 1_000_000

const hashSpace = uint64(1) << 32

// SegmentBounds returns the hash interval [lo, hi) of segment out of total:
// lo = floor(segment * 2^32 / total). Widths differ by at most one and the
// last hi is 2^32.
func SegmentBounds(segment, total int) (lo, hi uint64, err error) {
	if total < 1 || total > MaxTotalSegments {
		return 0, 0, fmt.Errorf("keys: total segments %d out of [1, %d]", total, MaxTotalSegments)
	}
	if segment < 0 || segment >= total {
		return 0, 0, fmt.Errorf("keys: segment %d out of [0, %d)", segment, total)
	}
	t := uint64(total)
	return uint64(segment) * hashSpace / t, uint64(segment+1) * hashSpace / t, nil
}

// SegmentOf returns the segment (out of total, assumed valid) whose bounds
// contain hash h.
func SegmentOf(h uint32, total int) int {
	t := uint64(total)
	return int(((uint64(h)+1)*t+hashSpace-1)>>32) - 1
}

// SpaceSegmentRange returns the key range of one segment inside a hashed
// space (ItemSpace, LSISpace or GSISpace): keys whose 4 bytes after space are
// in the segment's hash interval.
func SpaceSegmentRange(space []byte, segment, total int) (begin, end []byte, err error) {
	lo, hi, err := SegmentBounds(segment, total)
	if err != nil {
		return nil, nil, err
	}
	begin = clip(AppendHash32(clone(space), uint32(lo)))
	if hi == hashSpace {
		end, err = Strinc(space)
		if err != nil {
			return nil, nil, err
		}
	} else {
		end = clip(AppendHash32(clone(space), uint32(hi)))
	}
	return begin, end, nil
}

// SegmentRange returns the key range of the table items of one parallel scan
// segment.
func SegmentRange(tablePrefix []byte, segment, total int) (begin, end []byte, err error) {
	return SpaceSegmentRange(ItemSpace(tablePrefix), segment, total)
}
