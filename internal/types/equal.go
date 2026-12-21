// Equality and deep copies of attribute values and items.

package types

import "bytes"

// Equal reports whether a and b are the same DynamoDB value. Sets compare
// without regard to order; numbers compare by their canonical text, which is
// numeric equality for values built by this package.
func Equal(a, b AV) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case KindS:
		return a.S == b.S
	case KindN:
		return a.N == b.N
	case KindB:
		return bytes.Equal(a.B, b.B)
	case KindSS:
		return sameSet(a.SS, b.SS)
	case KindNS:
		return sameSet(a.NS, b.NS)
	case KindBS:
		if len(a.BS) != len(b.BS) {
			return false
		}
		as := make([]string, len(a.BS))
		bs := make([]string, len(b.BS))
		for i := range a.BS {
			as[i], bs[i] = string(a.BS[i]), string(b.BS[i])
		}
		return sameSet(as, bs)
	case KindBOOL:
		return a.BOOL == b.BOOL
	case KindNULL:
		return true
	case KindL:
		if len(a.L) != len(b.L) {
			return false
		}
		for i := range a.L {
			if !Equal(a.L[i], b.L[i]) {
				return false
			}
		}
		return true
	case KindM:
		return equalMaps(a.M, b.M)
	}
	return true // two KindInvalid values
}

// EqualItems reports whether two items have the same attributes with Equal
// values.
func EqualItems(a, b Item) bool { return equalMaps(a, b) }

func equalMaps[M ~map[string]AV](a, b M) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !Equal(av, bv) {
			return false
		}
	}
	return true
}

// sameSet compares two sets given as slices, as multisets so that slices
// holding duplicates are still compared sensibly.
func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) <= 8 {
		used := make([]bool, len(b))
	outer:
		for _, x := range a {
			for j, y := range b {
				if !used[j] && x == y {
					used[j] = true
					continue outer
				}
			}
			return false
		}
		return true
	}
	count := make(map[string]int, len(a))
	for _, x := range a {
		count[x]++
	}
	for _, y := range b {
		if count[y] == 0 {
			return false
		}
		count[y]--
	}
	return true
}

// Clone returns a deep copy of a: no slice or map is shared with a.
func Clone(a AV) AV {
	c := AV{Kind: a.Kind, S: a.S, N: a.N, BOOL: a.BOOL}
	if a.B != nil {
		c.B = bytes.Clone(a.B)
	}
	if a.SS != nil {
		c.SS = append([]string(nil), a.SS...)
	}
	if a.NS != nil {
		c.NS = append([]string(nil), a.NS...)
	}
	if a.BS != nil {
		c.BS = make([][]byte, len(a.BS))
		for i, b := range a.BS {
			c.BS[i] = bytes.Clone(b)
		}
	}
	if a.L != nil {
		c.L = make([]AV, len(a.L))
		for i, e := range a.L {
			c.L[i] = Clone(e)
		}
	}
	if a.M != nil {
		c.M = make(map[string]AV, len(a.M))
		for k, e := range a.M {
			c.M[k] = Clone(e)
		}
	}
	return c
}

// CloneItem returns a deep copy of it (nil for nil).
func CloneItem(it Item) Item {
	if it == nil {
		return nil
	}
	c := make(Item, len(it))
	for k, v := range it {
		c[k] = Clone(v)
	}
	return c
}
