// Ordered, self-delimiting key components: strings, binaries, numbers,
// unsigned integers and raw tags.

package keys

import (
	"errors"
	"fmt"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Type codes written before each typed component. None of them is 0xFF, which
// is what makes the 0x00 -> 0x00 0xFF escape of strings and binaries
// unambiguous: the byte that follows a terminator is always a type code (or the
// end of the key), never 0xFF. Bytes and string codes match the FDB tuple layer.
const (
	CodeB    byte = 0x01 // binary: escaped bytes, 0x00 terminator
	CodeS    byte = 0x02 // string: escaped UTF-8 bytes, 0x00 terminator
	CodeUint byte = 0x14 // unsigned integer: 0x14+n then n big-endian bytes (n = 0..8)
	CodeN    byte = 0x40 // number: number.Decimal.AppendOrdered encoding
)

// ErrCorrupt is wrapped by every decoding error.
var ErrCorrupt = errors.New("keys: corrupt key")

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
}

// appendEscaped appends b with every 0x00 replaced by 0x00 0xFF.
func appendEscaped(dst []byte, b []byte) []byte {
	for _, c := range b {
		dst = append(dst, c)
		if c == 0x00 {
			dst = append(dst, 0xFF)
		}
	}
	return dst
}

func appendEscapedString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		dst = append(dst, c)
		if c == 0x00 {
			dst = append(dst, 0xFF)
		}
	}
	return dst
}

// AppendS appends the string component CodeS, escaped bytes of s, 0x00.
// Byte order of the result equals the UTF-8 byte order of strings, which is
// DynamoDB's order for S.
func AppendS(dst []byte, s string) []byte {
	dst = append(dst, CodeS)
	dst = appendEscapedString(dst, s)
	return append(dst, 0x00)
}

// AppendB appends the binary component CodeB, escaped b, 0x00. Byte order of the
// result equals unsigned byte order of b, which is DynamoDB's order for B.
func AppendB(dst []byte, b []byte) []byte {
	dst = append(dst, CodeB)
	dst = appendEscaped(dst, b)
	return append(dst, 0x00)
}

// AppendN appends the number component CodeN followed by d.AppendOrdered.
func AppendN(dst []byte, d number.Decimal) []byte {
	dst = append(dst, CodeN)
	return d.AppendOrdered(dst)
}

// AppendSPrefix appends CodeS and the escaped bytes of p without terminator.
// Every string that begins with p encodes (AppendS) to bytes that begin with
// the result, and no other string does: PrefixRange of it serves begins_with.
func AppendSPrefix(dst []byte, p string) []byte {
	dst = append(dst, CodeS)
	return appendEscapedString(dst, p)
}

// AppendBPrefix is AppendSPrefix for binaries.
func AppendBPrefix(dst []byte, p []byte) []byte {
	dst = append(dst, CodeB)
	return appendEscaped(dst, p)
}

// AppendKeyValue appends a key attribute value (S, N or B). For N, v.N is
// parsed with number.Parse. Other kinds return an error.
func AppendKeyValue(dst []byte, v types.AV) ([]byte, error) {
	switch v.Kind {
	case types.KindS:
		return AppendS(dst, v.S), nil
	case types.KindB:
		return AppendB(dst, v.B), nil
	case types.KindN:
		d, err := number.Parse(v.N)
		if err != nil {
			return dst, fmt.Errorf("keys: number key %q: %w", v.N, err)
		}
		return AppendN(dst, d), nil
	}
	return dst, fmt.Errorf("keys: %s is not a key type", v.Kind)
}

// decodeEscaped decodes an escaped, 0x00-terminated payload (code already
// consumed) and returns the raw bytes and the number of bytes read.
func decodeEscaped(b []byte) ([]byte, int, error) {
	var out []byte
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c != 0x00 {
			out = append(out, c)
			continue
		}
		if i+1 < len(b) && b[i+1] == 0xFF {
			out = append(out, 0x00)
			i++
			continue
		}
		if out == nil {
			out = []byte{}
		}
		return out, i + 1, nil
	}
	return nil, 0, corrupt("missing terminator")
}

func expectCode(b []byte, code byte) error {
	if len(b) == 0 {
		return corrupt("empty input, want code %#x", code)
	}
	if b[0] != code {
		return corrupt("code %#x, want %#x", b[0], code)
	}
	return nil
}

// DecodeS decodes one AppendS component from the start of b and returns the
// string and the number of bytes consumed. Like AppendS, it does not check
// UTF-8 validity (the protocol layer does).
func DecodeS(b []byte) (string, int, error) {
	if err := expectCode(b, CodeS); err != nil {
		return "", 0, err
	}
	raw, n, err := decodeEscaped(b[1:])
	if err != nil {
		return "", 0, err
	}
	return string(raw), n + 1, nil
}

// DecodeB decodes one AppendB component from the start of b. The returned
// slice is freshly allocated.
func DecodeB(b []byte) ([]byte, int, error) {
	if err := expectCode(b, CodeB); err != nil {
		return nil, 0, err
	}
	raw, n, err := decodeEscaped(b[1:])
	if err != nil {
		return nil, 0, err
	}
	return raw, n + 1, nil
}

// DecodeN decodes one AppendN component from the start of b.
func DecodeN(b []byte) (number.Decimal, int, error) {
	if err := expectCode(b, CodeN); err != nil {
		return number.Decimal{}, 0, err
	}
	d, n, err := number.DecodeOrdered(b[1:])
	if err != nil {
		return number.Decimal{}, 0, fmt.Errorf("%w: number: %v", ErrCorrupt, err)
	}
	return d, n + 1, nil
}

// DecodeKeyValue decodes one AppendKeyValue component from the start of b. The
// kind is read from the type code. N values come back in canonical form.
func DecodeKeyValue(b []byte) (types.AV, int, error) {
	if len(b) == 0 {
		return types.AV{}, 0, corrupt("empty input, want key value")
	}
	switch b[0] {
	case CodeS:
		s, n, err := DecodeS(b)
		return types.S(s), n, err
	case CodeB:
		v, n, err := DecodeB(b)
		return types.B(v), n, err
	case CodeN:
		d, n, err := DecodeN(b)
		if err != nil {
			return types.AV{}, 0, err
		}
		return types.N(d.Canonical()), n, nil
	}
	return types.AV{}, 0, corrupt("code %#x is not a key value", b[0])
}

// AppendUint appends v as CodeUint+n followed by its n significant big-endian
// bytes (n = 0 for v = 0). Byte order equals numeric order.
func AppendUint(dst []byte, v uint64) []byte {
	n := 0
	for x := v; x != 0; x >>= 8 {
		n++
	}
	dst = append(dst, CodeUint+byte(n))
	for i := n - 1; i >= 0; i-- {
		dst = append(dst, byte(v>>(8*uint(i))))
	}
	return dst
}

// DecodeUint decodes one AppendUint component from the start of b.
func DecodeUint(b []byte) (uint64, int, error) {
	if len(b) == 0 {
		return 0, 0, corrupt("empty input, want uint")
	}
	if b[0] < CodeUint || b[0] > CodeUint+8 {
		return 0, 0, corrupt("code %#x is not a uint", b[0])
	}
	n := int(b[0] - CodeUint)
	if len(b) < 1+n {
		return 0, 0, corrupt("uint truncated")
	}
	var v uint64
	for _, c := range b[1 : 1+n] {
		v = v<<8 | uint64(c)
	}
	if n > 0 && b[1] == 0 {
		return 0, 0, corrupt("uint not minimal")
	}
	return v, 1 + n, nil
}

// AppendTag appends one raw subspace tag byte (see the Tag constants).
func AppendTag(dst []byte, tag byte) []byte { return append(dst, tag) }
