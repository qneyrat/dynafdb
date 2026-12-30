package types

import (
	"slices"
	"unicode/utf16"
)

// SizedHashOrder returns the keys of a map in the order the service visits
// the maps of a request when it runs its older checks (Error.Untyped): that
// of a java.util.HashMap sized for them, the smallest power of two that keeps
// a 0.75 load. keys are in the request's order, which decides within a
// bucket. A bucket Java turns into a tree (8 keys or more) is not modelled.
// Measured by the ExtendDB suite, tests/test_request_member_order.py and
// tests/test_query_value_shapes.py.
func SizedHashOrder(keys []string) []string {
	size := uint32(1)
	for 4*len(keys) > 3*int(size) {
		size *= 2
	}
	bucket := func(k string) uint32 {
		var h uint32 // String.hashCode, over UTF-16 code units
		for _, u := range utf16.Encode([]rune(k)) {
			h = 31*h + uint32(u)
		}
		return (h ^ h>>16) & (size - 1)
	}
	out := slices.Clone(keys)
	slices.SortStableFunc(out, func(a, b string) int { return int(bucket(a)) - int(bucket(b)) })
	return out
}
