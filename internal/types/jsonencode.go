// Encoding of AV and Item to DynamoDB wire JSON. Map keys and item
// attributes are written in sorted order so the output is deterministic.

package types

import (
	"encoding/base64"
	"errors"
	"slices"
	"unicode/utf8"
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
