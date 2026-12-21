// Order-preserving, self-delimiting byte encoding of Decimal, used for N
// attributes inside FoundationDB keys. Layout in doc.go.

package number

import "errors"

// Class bytes of the ordered encoding.
const (
	ordNeg  = 0x01
	ordZero = 0x02
	ordPos  = 0x03

	expBias = -(MinExponent + 1) // stored exponent byte = exp + 129, exp in [-129, 126]
	// MaxOrderedLen is the longest encoding AppendOrdered produces.
	MaxOrderedLen = 2 + (MaxDigits+1)/2 + 1
)

// ErrBadOrdered is returned by DecodeOrdered for truncated or invalid input.
var ErrBadOrdered = errors.New("number: invalid ordered encoding")

// AppendOrdered appends the order-preserving, self-delimiting encoding of d to dst.
func (d Decimal) AppendOrdered(dst []byte) []byte {
	if d.IsZero() {
		return append(dst, ordZero)
	}
	// mask complements every byte after the class byte of a negative number.
	var mask byte
	class := byte(ordPos)
	if d.neg {
		mask, class = 0xFF, ordNeg
	}
	dst = append(dst, class, byte(d.exp+expBias)^mask)
	for i := 0; i < len(d.digits); i += 2 {
		p := d.digits[i] * 10
		if i+1 < len(d.digits) {
			p += d.digits[i+1]
		}
		dst = append(dst, (p+1)^mask)
	}
	return append(dst, mask) // terminator: 0x00, or 0xFF for negatives
}

// DecodeOrdered decodes one number from the start of b and returns it with the
// number of bytes consumed.
func DecodeOrdered(b []byte) (Decimal, int, error) {
	if len(b) == 0 {
		return Decimal{}, 0, ErrBadOrdered
	}
	var mask byte
	switch b[0] {
	case ordZero:
		return Decimal{}, 1, nil
	case ordPos:
	case ordNeg:
		mask = 0xFF
	default:
		return Decimal{}, 0, ErrBadOrdered
	}
	if len(b) < 2 {
		return Decimal{}, 0, ErrBadOrdered
	}
	exp := int(b[1]^mask) - expBias
	var buf [MaxDigits + 1]byte
	n := 0
	for i := 2; i < len(b); i++ {
		p := b[i] ^ mask
		if p == 0 { // terminator
			if n == 0 || buf[0] == 0 {
				return Decimal{}, 0, ErrBadOrdered
			}
			if buf[n-1] == 0 { // odd digit count: drop the padding zero
				n--
				if buf[n-1] == 0 {
					return Decimal{}, 0, ErrBadOrdered
				}
			}
			digits := make([]byte, n)
			copy(digits, buf[:n])
			return Decimal{neg: mask != 0, digits: digits, exp: exp}, i + 1, nil
		}
		if p > 100 || n+2 > len(buf) {
			return Decimal{}, 0, ErrBadOrdered
		}
		p--
		buf[n], buf[n+1] = p/10, p%10
		n += 2
	}
	return Decimal{}, 0, ErrBadOrdered
}
