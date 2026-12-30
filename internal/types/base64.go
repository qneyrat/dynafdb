package types

import (
	"encoding/base64"
	"strconv"
	"strings"
)

// Texts of the SerializationException for a B value.
const (
	msgBase64Short  = "Buffer is too short for base64 encoding"
	msgBase64Length = "Base64 encoded length is expected a multiple of 4 bytes but found: "
	msgBase64Last   = "Invalid last non-pad Base64 character dectected"
)

var (
	rawBase64 = base64.RawStdEncoding.Strict()
	alphabet  = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	sextets   = func() (t [256]int8) {
		for c := range t {
			t[c] = -1
		}
		for i := range len(alphabet) {
			t[alphabet[i]] = int8(i)
		}
		return t
	}()
)

// DecodeBase64 reads a binary value of a request as the service's first
// reader does: the standard alphabet, whose "=" padding may be left out or cut
// short, and no bit set past the last byte. ok is false for any other text:
// the request then goes to the older reader (DecodeBase64Older).
func DecodeBase64(s string) (b []byte, ok bool) {
	t := strings.TrimRight(s, "=")
	if pads := len(s) - len(t); pads > (4-len(t)%4)%4 || strings.ContainsAny(t, "\r\n") {
		return nil, false
	}
	b, err := rawBase64.DecodeString(t)
	if err != nil {
		return nil, false
	}
	if b == nil {
		b = []byte{}
	}
	return b, true
}

// DecodeBase64Older reads a binary value as the service's older reader does,
// for a request the first one refuses and for a PartiQL parameter. The length
// must be a multiple of 4 bytes and the groups before the last hold characters
// of the alphabet only; in the last one, when it ends with "=", a byte from '('
// to DEL outside the alphabet reads as all bits set, so that "Y=Q=" is the
// bytes FF F4. Everything here was measured on Amazon DynamoDB by the ExtendDB
// suite (tests/test_binary_base64.py). Errors are *Error, some without a text.
func DecodeBase64Older(s string) ([]byte, error) {
	n := len(s)
	switch {
	case n == 0:
		return []byte{}, nil
	case n == 1:
		return nil, syntaxErr(msgBase64Short)
	case s == "==":
		return nil, syntaxErr("")
	case n%4 != 0:
		return nil, syntaxErr(msgBase64Length + strconv.Itoa(n))
	}
	out := make([]byte, 0, n/4*3)
	for i := 0; i < n-4; i += 4 {
		var v uint32
		for _, c := range []byte(s[i : i+4]) {
			if sextets[c] < 0 {
				return nil, syntaxErr("")
			}
			v = v<<6 | uint32(sextets[c])
		}
		out = append(out, byte(v>>16), byte(v>>8), byte(v))
	}
	last := s[n-4:]
	pads := 0
	for pads < 2 && last[3-pads] == '=' {
		pads++
	}
	var d [4]int32
	for i := range 4 - pads {
		c := last[i]
		d[i] = int32(sextets[c]) // -1 outside the alphabet: all bits set
		if d[i] < 0 && (pads == 0 || c < '(' || c > 0x7f) {
			return nil, syntaxErr("")
		}
	}
	switch {
	case pads == 2 && d[1]&15 != 0, pads == 1 && d[2]&3 != 0:
		return nil, syntaxErr(msgBase64Last)
	}
	group := [3]byte{byte(d[0]<<2 | d[1]>>4), byte(d[1]<<4 | d[2]>>2), byte(d[2]<<6 | d[3])}
	return append(out, group[:3-pads]...), nil
}

// decodeFileBase64 reads a binary value of an imported file: padded base64,
// with whitespace around it.
func decodeFileBase64(s string) ([]byte, error) {
	s = strings.Trim(s, " \t\r\n")
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil || strings.ContainsAny(s, "\r\n") { // DecodeString skips them
		return nil, syntaxErr("Invalid Base64 input")
	}
	if b == nil {
		b = []byte{}
	}
	return b, nil
}
