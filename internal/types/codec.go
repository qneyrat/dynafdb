// Versioned binary codec of items, used for item values stored in
// FoundationDB. Layout in doc.go.

package types

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/qneyrat/dynafdb/internal/number"
)

// CodecVersion is the first byte of every encoded item.
const CodecVersion byte = 0x01

// Value tags of codec version 1. They are part of the stored format and must
// never be renumbered.
const (
	tagS     byte = 0x01
	tagN     byte = 0x02
	tagB     byte = 0x03
	tagSS    byte = 0x04
	tagNS    byte = 0x05
	tagBS    byte = 0x06
	tagFalse byte = 0x07
	tagTrue  byte = 0x08
	tagNULL  byte = 0x09
	tagL     byte = 0x0A
	tagM     byte = 0x0B
)

// maxDecodeDepth bounds L/M nesting accepted by DecodeItem (DynamoDB allows
// 31, the margin keeps older data readable if the limit ever moves).
const maxDecodeDepth = 64

// ErrCorrupt is returned by DecodeItem for input it did not produce.
var ErrCorrupt = errors.New("types: corrupt encoded item")

// ErrVersion is returned by DecodeItem for an unknown format version.
var ErrVersion = errors.New("types: unknown encoded item version")

// EncodeItem returns the binary encoding of it. The output depends only on
// the item's content (attribute and map names sorted, set and list order
// kept), so equal items built the same way encode identically. It panics on
// an AV of KindInvalid, which no valid item contains.
func EncodeItem(it Item) []byte {
	return AppendItem(make([]byte, 0, 64), it)
}

// AppendItem appends the encoding of it to dst.
func AppendItem(dst []byte, it Item) []byte {
	dst = append(dst, CodecVersion)
	return appendEntries(dst, it)
}

func appendEntries[M ~map[string]AV](dst []byte, m M) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(m)))
	for _, k := range sortedKeys(m) {
		dst = appendBytes(dst, k)
		dst = appendValue(dst, m[k])
	}
	return dst
}

func appendBytes[S string | []byte](dst []byte, s S) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendValue(dst []byte, v AV) []byte {
	switch v.Kind {
	case KindS:
		return appendBytes(append(dst, tagS), v.S)
	case KindN:
		return appendBytes(append(dst, tagN), v.N)
	case KindB:
		return appendBytes(append(dst, tagB), v.B)
	case KindSS, KindNS:
		tag, set := tagSS, v.SS
		if v.Kind == KindNS {
			tag, set = tagNS, v.NS
		}
		dst = binary.AppendUvarint(append(dst, tag), uint64(len(set)))
		for _, s := range set {
			dst = appendBytes(dst, s)
		}
		return dst
	case KindBS:
		dst = binary.AppendUvarint(append(dst, tagBS), uint64(len(v.BS)))
		for _, b := range v.BS {
			dst = appendBytes(dst, b)
		}
		return dst
	case KindBOOL:
		if v.BOOL {
			return append(dst, tagTrue)
		}
		return append(dst, tagFalse)
	case KindNULL:
		return append(dst, tagNULL)
	case KindL:
		dst = binary.AppendUvarint(append(dst, tagL), uint64(len(v.L)))
		for _, e := range v.L {
			dst = appendValue(dst, e)
		}
		return dst
	case KindM:
		return appendEntries(append(dst, tagM), v.M)
	}
	panic("types: EncodeItem of an AV with KindInvalid")
}

// DecodeItem decodes the output of EncodeItem. It never panics: corrupt input
// returns ErrCorrupt (or ErrVersion for an unknown first byte). Numbers must
// be canonical, names non-empty and strictly increasing, sets non-empty.
func DecodeItem(data []byte) (Item, error) {
	if len(data) == 0 {
		return nil, ErrCorrupt
	}
	if data[0] != CodecVersion {
		return nil, ErrVersion
	}
	d := decoder{data: data, i: 1}
	it := Item{}
	if err := decodeEntries(&d, it, 0); err != nil {
		return nil, err
	}
	if d.i != len(d.data) {
		return nil, ErrCorrupt
	}
	return it, nil
}

type decoder struct {
	data []byte
	i    int
}

func (d *decoder) uvarint() (uint64, error) {
	v, n := binary.Uvarint(d.data[d.i:])
	if n <= 0 || (n > 1 && d.data[d.i+n-1] == 0) { // overflow, truncated, or not minimal
		return 0, ErrCorrupt
	}
	d.i += n
	return v, nil
}

// count reads an element count; every element takes at least min bytes, so
// a count larger than what remains is corrupt (and allocations stay bounded
// by the input size).
func (d *decoder) count(min int) (int, error) {
	v, err := d.uvarint()
	if err != nil {
		return 0, err
	}
	if v > uint64(len(d.data)-d.i)/uint64(min) {
		return 0, ErrCorrupt
	}
	return int(v), nil
}

func (d *decoder) bytes() ([]byte, error) {
	n, err := d.count(1)
	if err != nil {
		return nil, err
	}
	b := d.data[d.i : d.i+n]
	d.i += n
	return b, nil
}

func (d *decoder) str() (string, error) {
	b, err := d.bytes()
	return string(b), err
}

func decodeEntries[M ~map[string]AV](d *decoder, m M, depth int) error {
	n, err := d.count(3) // name length, at least one name byte, tag
	if err != nil {
		return err
	}
	prev := ""
	for i := range n {
		name, err := d.str()
		if err != nil {
			return err
		}
		if name == "" || (i > 0 && name <= prev) {
			return ErrCorrupt
		}
		prev = name
		v, err := decodeValue(d, depth)
		if err != nil {
			return err
		}
		m[name] = v
	}
	return nil
}

func decodeValue(d *decoder, depth int) (AV, error) {
	if d.i >= len(d.data) {
		return AV{}, ErrCorrupt
	}
	tag := d.data[d.i]
	d.i++
	switch tag {
	case tagS:
		s, err := d.str()
		return S(s), err
	case tagN:
		s, err := d.str()
		if err != nil || !canonicalNumber(s) {
			return AV{}, ErrCorrupt
		}
		return N(s), nil
	case tagB:
		b, err := d.bytes()
		return B(slices.Clone(b)), err
	case tagSS, tagNS, tagBS:
		n, err := d.count(1)
		if err != nil {
			return AV{}, err
		}
		if n == 0 {
			return AV{}, ErrCorrupt
		}
		var strs []string
		var bins [][]byte
		if tag == tagBS {
			bins = make([][]byte, n)
		} else {
			strs = make([]string, n)
		}
		for i := range n {
			b, err := d.bytes()
			if err != nil {
				return AV{}, err
			}
			switch tag {
			case tagBS:
				bins[i] = slices.Clone(b)
			case tagNS:
				if !canonicalNumber(string(b)) {
					return AV{}, ErrCorrupt
				}
				strs[i] = string(b)
			default:
				strs[i] = string(b)
			}
		}
		switch tag {
		case tagSS:
			return SS(strs...), nil
		case tagNS:
			return NS(strs...), nil
		}
		return BS(bins...), nil
	case tagFalse:
		return Bool(false), nil
	case tagTrue:
		return Bool(true), nil
	case tagNULL:
		return Null(), nil
	case tagL:
		if depth >= maxDecodeDepth {
			return AV{}, ErrCorrupt
		}
		n, err := d.count(1)
		if err != nil {
			return AV{}, err
		}
		// grow as elements decode: a corrupt count must not make each of up
		// to 64 nested lists allocate count AVs up front
		l := make([]AV, 0, min(n, 16))
		for range n {
			v, err := decodeValue(d, depth+1)
			if err != nil {
				return AV{}, err
			}
			l = append(l, v)
		}
		return L(l...), nil
	case tagM:
		if depth >= maxDecodeDepth {
			return AV{}, ErrCorrupt
		}
		m := map[string]AV{}
		if err := decodeEntries(d, m, depth+1); err != nil {
			return AV{}, err
		}
		return M(m), nil
	}
	return AV{}, ErrCorrupt
}

// canonicalNumber reports whether s is a valid DynamoDB number in canonical
// form.
func canonicalNumber(s string) bool {
	if s == "" {
		return false
	}
	v, err := number.Parse(s)
	return err == nil && v.Canonical() == s
}
