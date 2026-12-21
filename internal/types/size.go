// DynamoDB item size, as used for the 400 KB item limit and for capacity
// units. The rules, checked byte for byte against DynamoDB Local, are in
// doc.go.

package types

import "github.com/qneyrat/dynafdb/internal/number"

// MaxItemSize is the largest item DynamoDB accepts, in bytes (400 KB).
const MaxItemSize = 409600

// ItemSize returns the DynamoDB size of an item: the sum of AttrSize over its
// attributes.
func ItemSize(it Item) int {
	n := 0
	for name, v := range it {
		n += AttrSize(name, v)
	}
	return n
}

// AttrSize returns the size of one attribute: the UTF-8 length of its name
// plus ValueSize(v).
func AttrSize(name string, v AV) int {
	return len(name) + ValueSize(v)
}

// ValueSize returns the size of a value without its name.
func ValueSize(v AV) int {
	switch v.Kind {
	case KindS:
		return len(v.S)
	case KindN:
		return NumberSize(v.N)
	case KindB:
		return len(v.B)
	case KindSS:
		n := 0
		for _, s := range v.SS {
			n += len(s)
		}
		return n
	case KindNS:
		n := 0
		for _, s := range v.NS {
			n += NumberSize(s)
		}
		return n
	case KindBS:
		n := 0
		for _, b := range v.BS {
			n += len(b)
		}
		return n
	case KindBOOL, KindNULL:
		return 1
	case KindL:
		n := 3
		for _, e := range v.L {
			n += 1 + ValueSize(e)
		}
		return n
	case KindM:
		n := 3
		for k, e := range v.M {
			n += 1 + len(k) + ValueSize(e)
		}
		return n
	}
	return 0
}

// NumberSize returns the stored size of a number given as text (canonical
// form expected; other forms accepted by number.Parse also work, and text
// that does not parse is sized by its length).
//
// The digits are grouped in base-100 pairs aligned on the decimal point,
// all-zero pairs at either end are dropped; the size is one byte per pair
// plus one, plus one more for a negative number with fewer than 20 pairs.
// Zero is 1 byte.
func NumberSize(s string) int {
	neg := false
	if s != "" && s[0] == '-' {
		neg, s = true, s[1:]
	}
	// weight of the first character's digit: the integer part length - 1
	point := len(s)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			point = i
			break
		}
		if c < '0' || c > '9' {
			return numberSizeSlow(s, neg)
		}
	}
	hi, lo, found := 0, 0, false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			continue
		}
		if c < '0' || c > '9' {
			return numberSizeSlow(s, neg)
		}
		if c == '0' {
			continue
		}
		w := point - 1 - i // weight of digit at i (10^w)
		if i > point {
			w = point - i
		}
		if !found {
			hi, found = w, true
		}
		lo = w
	}
	if !found {
		return 1
	}
	pairs := floorDiv2(hi) - floorDiv2(lo) + 1
	size := 1 + pairs
	if neg && pairs < 20 {
		size++
	}
	return size
}

func numberSizeSlow(s string, neg bool) int {
	if neg {
		s = "-" + s
	}
	d, err := number.Parse(s)
	if err != nil {
		return len(s)
	}
	return NumberSize(d.Canonical()) // plain decimal: no recursion back here
}

func floorDiv2(x int) int {
	if x >= 0 {
		return x / 2
	}
	return -((-x + 1) / 2)
}
