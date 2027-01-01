// Encoding of AV and Item to DynamoDB wire JSON. Map keys and item
// attributes are written in sorted order so the output is deterministic.

package types

import (
	"encoding/base64"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/number"
)

var errInvalidAV = errors.New("types: cannot encode an AV of KindInvalid")

// MarshalJSON encodes a as {"S":"x"}, {"N":"1"}, {"B":"base64"}, ... A nil L,
// M or B is written as [], {} or "".
func (a AV) MarshalJSON() ([]byte, error) {
	return AppendJSON(nil, a)
}

// MarshalJSON encodes the item as a JSON object, attributes sorted by name.
// A nil Item is written as null.
func (it Item) MarshalJSON() ([]byte, error) {
	if it == nil {
		return []byte("null"), nil
	}
	return appendMap(nil, it)
}

// AppendJSON appends the wire JSON of a to dst.
func AppendJSON(dst []byte, a AV) ([]byte, error) {
	dst = append(dst, `{"`...)
	dst = append(dst, a.Kind.String()...)
	dst = append(dst, `":`...)
	var err error
	switch a.Kind {
	case KindS:
		dst = appendString(dst, a.S)
	case KindN:
		dst = appendString(dst, a.N)
	case KindB:
		dst = appendBase64(dst, a.B)
	case KindSS, KindNS:
		v := a.SS
		if a.Kind == KindNS {
			v = a.NS
		}
		if a.Kind == KindSS || a.textOrder {
			v = byteOrder(v)
		} else {
			v = numericOrder(v)
		}
		dst = append(dst, '[')
		for i, s := range v {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendString(dst, s)
		}
		dst = append(dst, ']')
	case KindBS:
		dst = append(dst, '[')
		for i, b := range a.BS {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendBase64(dst, b)
		}
		dst = append(dst, ']')
	case KindBOOL:
		if a.BOOL {
			dst = append(dst, "true"...)
		} else {
			dst = append(dst, "false"...)
		}
	case KindNULL:
		dst = append(dst, "true"...)
	case KindL:
		dst = append(dst, '[')
		for i, e := range a.L {
			if i > 0 {
				dst = append(dst, ',')
			}
			if dst, err = AppendJSON(dst, e); err != nil {
				return nil, err
			}
		}
		dst = append(dst, ']')
	case KindM:
		if dst, err = appendMap(dst, a.M); err != nil {
			return nil, err
		}
	default:
		return nil, errInvalidAV
	}
	return append(dst, '}'), nil
}

// numericOrder returns the members of a number set in ascending numeric
// order (exact decimal comparison), as DynamoDB lists them in the items it
// returns, but for those of TextOrder (measured on Amazon DynamoDB by the ExtendDB suite,
// tests/test_number_set_order.py; DynamoDB Local does the same). The set
// itself is not changed. A member that does not parse keeps its place
// relative to the others (stable sort, such members compare equal).
func numericOrder(ns []string) []string {
	if len(ns) < 2 {
		return ns
	}
	ds := make([]number.Decimal, len(ns))
	sorted := true
	for i, s := range ns {
		ds[i], _ = number.Parse(s)
		if i > 0 && sorted && ds[i-1].Cmp(ds[i]) > 0 {
			sorted = false
		}
	}
	if sorted {
		return ns
	}
	idx := make([]int, len(ns))
	for i := range idx {
		idx[i] = i
	}
	slices.SortStableFunc(idx, func(a, b int) int { return ds[a].Cmp(ds[b]) })
	out := make([]string, len(ns))
	for i, j := range idx {
		out[i] = ns[j]
	}
	return out
}

// TextOrder returns it with its number sets listed in the order of their text
// ("10" before "9") when encoded, as DynamoDB lists them in the answers of
// PartiQL and in stream records (same suite). it is not changed.
func TextOrder(it Item) Item {
	for _, v := range it {
		if hasNumberSet(v) {
			return textOrder(it)
		}
	}
	return it
}

func hasNumberSet(a AV) bool {
	switch a.Kind {
	case KindNS:
		return len(a.NS) > 1
	case KindL:
		return slices.ContainsFunc(a.L, hasNumberSet)
	case KindM:
		for _, v := range a.M {
			if hasNumberSet(v) {
				return true
			}
		}
	}
	return false
}

func textOrder[M ~map[string]AV](m M) M {
	out := make(M, len(m))
	for k, v := range m {
		out[k] = avTextOrder(v)
	}
	return out
}

func avTextOrder(a AV) AV {
	if !hasNumberSet(a) {
		return a
	}
	switch a.Kind {
	case KindNS:
		a.textOrder = true
	case KindL:
		a.L = slices.Clone(a.L)
		for i, v := range a.L {
			a.L[i] = avTextOrder(v)
		}
	case KindM:
		a.M = textOrder(a.M)
	}
	return a
}

// byteOrder returns the members of a string set sorted by their bytes
// (UTF-8, that is code point order), as DynamoDB lists them (measured on
// Amazon DynamoDB by the ExtendDB suite, same on DynamoDB Local). The set
// itself is not changed. Binary sets keep their order: DynamoDB Local sorts
// them by signed bytes (Java), unverified on the real service.
func byteOrder(set []string) []string {
	if slices.IsSorted(set) {
		return set
	}
	out := slices.Clone(set)
	slices.Sort(out)
	return out
}

func appendMap[M ~map[string]AV](dst []byte, m M) ([]byte, error) {
	dst = append(dst, '{')
	var err error
	for i, k := range sortedKeys(m) {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendString(dst, k)
		dst = append(dst, ':')
		if dst, err = AppendJSON(dst, m[k]); err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func sortedKeys[M ~map[string]AV](m M) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func appendBase64(dst, b []byte) []byte {
	dst = append(dst, '"')
	dst = base64.StdEncoding.AppendEncode(dst, b)
	return append(dst, '"')
}

const hexDigits = "0123456789abcdef"

// appendString writes s as a JSON string like encoding/json, without HTML
// escaping: invalid UTF-8 becomes \ufffd, U+2028 and U+2029 are escaped.
func appendString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch c {
			case '"', '\\':
				dst = append(dst, '\\', c)
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', 'f', 'f', 'f', 'd')
			i++
			start = i
			continue
		}
		if r == 0x2028 || r == 0x2029 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[r&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}
