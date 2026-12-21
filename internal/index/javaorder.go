package index

import "sort"

// DynamoDB Local keeps indexes and attribute name sets in java.util.HashMap
// and HashSet, and reports them in their iteration order. These helpers
// reproduce it (same model as package expr's: by bucket of the spread
// String.hashCode, then insertion order; treeified buckets not modelled).

// javaStringHash is java.lang.String.hashCode (over UTF-16 code units).
func javaStringHash(s string) int32 {
	var h int32
	for _, r := range s {
		if r >= 0x10000 {
			r -= 0x10000
			h = 31*h + int32(0xD800+(r>>10))
			h = 31*h + int32(0xDC00+(r&0x3FF))
			continue
		}
		h = 31*h + int32(r)
	}
	return h
}

func javaBucket(s string, mask uint32) uint32 {
	u := uint32(javaStringHash(s))
	return (u ^ (u >> 16)) & mask
}

// javaCapacity is the table size of a java.util.HashMap after n insertions.
func javaCapacity(n int) uint32 {
	c := uint32(16)
	for float64(n) > 0.75*float64(c) {
		c *= 2
	}
	return c
}

// javaOrder returns distinct keys, given in insertion order, in
// java.util.HashMap iteration order.
func javaOrder(keys []string) []string {
	mask := javaCapacity(len(keys)) - 1
	out := append([]string(nil), keys...)
	sort.SliceStable(out, func(i, j int) bool { return javaBucket(out[i], mask) < javaBucket(out[j], mask) })
	return out
}
