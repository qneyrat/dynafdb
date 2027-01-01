// Decimal type, parsing, canonical text and exact arithmetic for DynamoDB
// numbers. See doc.go for the rules checked against DynamoDB.

package number

import (
	"bytes"
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Limits of DynamoDB numbers.
const (
	// MaxDigits is the maximum number of significant digits.
	MaxDigits = 38
	// MaxExponent is the largest adjusted exponent (value < 10^(MaxExponent+1)).
	MaxExponent = 125
	// MinExponent is the smallest adjusted exponent (value >= 10^MinExponent).
	MinExponent = -130
)

// Validation messages of the service, word for word (measured by the ExtendDB
// suite; DynamoDB Local words the first two otherwise). MsgNotANumber is
// followed by ": " and the value (NotANumber).
const (
	MsgNotANumber = "The parameter cannot be converted to a numeric value"
	MsgPrecision  = "Attempting to store more than 38 significant digits in a Number"
	MsgOverflow   = "Number overflow. Attempting to store a number with magnitude larger than supported range"
	MsgUnderflow  = "Number underflow. Attempting to store a number with magnitude smaller than supported range"
)

var (
	errPrecision = &Error{Message: MsgPrecision}
	errOverflow  = &Error{Message: MsgOverflow}
	errUnderflow = &Error{Message: MsgUnderflow}
)

// Decimal is an exact DynamoDB number. The zero value is 0. A Decimal is
// immutable: methods never modify their receiver or arguments.
type Decimal struct {
	neg    bool
	digits []byte // significant digits, no leading/trailing zeros, each 0..9
	exp    int    // value = 0.d1d2d3... * 10^exp; 0 when digits is empty
}

// Parse parses a client-supplied number string. Errors are *Error values
// carrying the DynamoDB validation message.
func Parse(s string) (Decimal, error) {
	d, ok, err := parse(s)
	if !ok {
		return Decimal{}, NotANumber(s)
	}
	if err != nil {
		return Decimal{}, err
	}
	return d, nil
}

// parse is Parse; ok is false for a string that is not a number.
func parse(s string) (_ Decimal, ok bool, _ error) {
	i := 0
	neg := false
	if i < len(s) && (s[i] == '-' || s[i] == '+') {
		neg = s[i] == '-'
		i++
	}

	var buf [MaxDigits]byte
	var (
		nd      int   // mantissa digits seen, zeros included
		scl     int64 // digits after the point
		dot     bool
		sig     int // significant digits so far, without the pending zero run
		pending int // zeros seen after the last nonzero significant digit
	)
	for i < len(s) {
		c := s[i]
		var v int
		switch {
		case c >= '0' && c <= '9':
			v = int(c - '0')
			i++
		case c == '.':
			if dot {
				return Decimal{}, false, nil
			}
			dot = true
			i++
			continue
		case c == 'e' || c == 'E':
			goto exponent
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRuneInString(s[i:])
			v = unicodeDigit(r)
			if v < 0 {
				return Decimal{}, false, nil
			}
			i += size
		default:
			return Decimal{}, false, nil
		}
		nd++
		if dot {
			scl++
		}
		if v == 0 {
			if sig > 0 {
				pending++
			}
			continue
		}
		for ; pending > 0; pending-- {
			if sig < MaxDigits {
				buf[sig] = 0
			}
			sig++
		}
		if sig < MaxDigits {
			buf[sig] = byte(v)
		}
		sig++
	}
exponent:
	if nd == 0 {
		return Decimal{}, false, nil
	}
	var exp int64
	if i < len(s) {
		var ok bool
		exp, ok = parseExp(s[i+1:])
		if !ok {
			return Decimal{}, false, nil
		}
	}
	scale := scl - exp
	if scale < math.MinInt32 || scale > math.MaxInt32 {
		return Decimal{}, false, nil
	}
	if sig == 0 {
		return Decimal{}, true, nil
	}
	// value = digits(sig, without the pending trailing zeros) * 10^(pending-scale)
	adj := int64(sig) - 1 + int64(pending) - scale
	if adj > MaxExponent {
		return Decimal{}, true, errOverflow
	}
	if adj < MinExponent {
		return Decimal{}, true, errUnderflow
	}
	if sig > MaxDigits {
		return Decimal{}, true, errPrecision
	}
	return Decimal{neg: neg, digits: bytes.Clone(buf[:sig]), exp: int(adj) + 1}, true, nil
}

// parseExp parses the exponent after 'e' like Java's BigDecimal: optional
// sign, at least one digit, leading zeros skipped while more than 10 digits
// remain, then at most 10 digits.
func parseExp(s string) (int64, bool) {
	negExp := false
	if s != "" && (s[0] == '-' || s[0] == '+') {
		negExp = s[0] == '-'
		s = s[1:]
	}
	n := utf8.RuneCountInString(s)
	if n == 0 {
		return 0, false
	}
	var e int64
	for ; s != ""; n-- {
		v, size := digitAt(s)
		if v < 0 {
			return 0, false
		}
		s = s[size:]
		if n > 10 {
			if v != 0 {
				return 0, false
			}
			continue
		}
		e = e*10 + int64(v)
	}
	if negExp {
		e = -e
	}
	return e, true
}

// digitAt returns the value of the digit starting s and its size in bytes,
// or -1.
func digitAt(s string) (int, int) {
	if c := s[0]; c < utf8.RuneSelf {
		if c >= '0' && c <= '9' {
			return int(c - '0'), 1
		}
		return -1, 1
	}
	r, size := utf8.DecodeRuneInString(s)
	return unicodeDigit(r), size
}

// unicodeDigit returns the value of a decimal digit of the Basic Multilingual
// Plane (Java's Character.digit on a char), or -1.
func unicodeDigit(r rune) int {
	if r > 0xFFFF || !unicode.IsDigit(r) {
		return -1
	}
	// Every BMP range of unicode.Nd is a run of ten digits starting at zero.
	for _, rg := range unicode.Nd.R16 {
		if uint16(r) >= rg.Lo && uint16(r) <= rg.Hi {
			return int(uint16(r)-rg.Lo) % 10
		}
	}
	return -1
}

// MustParse is Parse that panics on error; for tests and constants.
func MustParse(s string) Decimal {
	d, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return d
}

// FromInt64 returns v as a Decimal.
func FromInt64(v int64) Decimal {
	if v == 0 {
		return Decimal{}
	}
	s := strconv.FormatInt(v, 10)
	neg := s[0] == '-'
	if neg {
		s = s[1:]
	}
	n := len(s)
	s = trimRightZeros(s)
	digits := make([]byte, len(s))
	for i := range len(s) {
		digits[i] = s[i] - '0'
	}
	return Decimal{neg: neg, digits: digits, exp: n}
}

func trimRightZeros(s string) string {
	for len(s) > 0 && s[len(s)-1] == '0' {
		s = s[:len(s)-1]
	}
	return s
}

// Int64 returns d as an int64 when d is an integer in the int64 range.
func (d Decimal) Int64() (int64, bool) {
	if d.IsZero() {
		return 0, true
	}
	if d.exp < len(d.digits) || d.exp > 19 {
		return 0, false
	}
	var u uint64
	for i := range d.exp {
		var v uint64
		if i < len(d.digits) {
			v = uint64(d.digits[i])
		}
		if u > (math.MaxUint64-v)/10 {
			return 0, false
		}
		u = u*10 + v
	}
	if d.neg {
		if u > 1<<63 {
			return 0, false
		}
		return -int64(u), true // -1<<63 wraps to itself
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}

// Canonical returns the canonical text of d: the form DynamoDB returns when
// the number is read back.
func (d Decimal) Canonical() string {
	if d.IsZero() {
		return "0"
	}
	n := len(d.digits)
	size := n
	switch {
	case d.exp <= 0:
		size += 2 - d.exp
	case d.exp < n:
		size++
	default:
		size = d.exp
	}
	if d.neg {
		size++
	}
	b := make([]byte, 0, size)
	if d.neg {
		b = append(b, '-')
	}
	switch {
	case d.exp <= 0:
		b = append(b, '0', '.')
		for range -d.exp {
			b = append(b, '0')
		}
		b = appendDigits(b, d.digits)
	case d.exp < n:
		b = appendDigits(b, d.digits[:d.exp])
		b = append(b, '.')
		b = appendDigits(b, d.digits[d.exp:])
	default:
		b = appendDigits(b, d.digits)
		for range d.exp - n {
			b = append(b, '0')
		}
	}
	return string(b)
}

func appendDigits(b, digits []byte) []byte {
	for _, v := range digits {
		b = append(b, '0'+v)
	}
	return b
}

// String returns Canonical.
func (d Decimal) String() string { return d.Canonical() }

// IsZero reports whether d is 0.
func (d Decimal) IsZero() bool { return len(d.digits) == 0 }

// Sign returns -1, 0 or +1.
func (d Decimal) Sign() int {
	switch {
	case d.IsZero():
		return 0
	case d.neg:
		return -1
	}
	return 1
}

// Neg returns -d.
func (d Decimal) Neg() Decimal {
	if d.IsZero() {
		return d
	}
	d.neg = !d.neg
	return d
}

// Precision returns the number of significant digits of d (0 for zero).
// DynamoDB sizes a number from it.
func (d Decimal) Precision() int { return len(d.digits) }

// Equal reports whether d and o are the same number.
func (d Decimal) Equal(o Decimal) bool { return d.Cmp(o) == 0 }

// Cmp returns -1, 0 or +1 as d is less than, equal to or greater than o.
func (d Decimal) Cmp(o Decimal) int {
	ds, os := d.Sign(), o.Sign()
	if ds != os {
		if ds < os {
			return -1
		}
		return 1
	}
	if ds == 0 {
		return 0
	}
	return ds * cmpAbs(d, o)
}

func cmpAbs(a, b Decimal) int {
	switch {
	case a.exp < b.exp:
		return -1
	case a.exp > b.exp:
		return 1
	}
	return bytes.Compare(a.digits, b.digits)
}

// Add returns d+o, or an error if the result leaves DynamoDB's range or needs
// more than 38 significant digits. The service calls both an overflow
// (Alternator suite, test_number.py, test_update_expression_plus_imprecise),
// where DynamoDB Local counts the digits.
func (d Decimal) Add(o Decimal) (Decimal, error) {
	if d.IsZero() {
		return o, nil
	}
	if o.IsZero() {
		return d, nil
	}
	hi := max(d.exp, o.exp)
	lo := min(d.exp-len(d.digits), o.exp-len(o.digits))
	// acc[j] holds the digit of weight 10^(hi-j); acc[0] is room for a carry.
	acc := make([]byte, hi-lo+1)
	place := func(x Decimal) []byte {
		start := hi - x.exp + 1
		return acc[start : start+len(x.digits)]
	}
	neg := d.neg
	if d.neg == o.neg {
		copy(place(d), d.digits)
		carry := byte(0)
		off := hi - o.exp + 1
		for j := off + len(o.digits) - 1; j >= 0; j-- {
			v := acc[j] + carry
			if j >= off && j < off+len(o.digits) {
				v += o.digits[j-off]
			}
			carry = v / 10
			acc[j] = v % 10
			if j < off && carry == 0 {
				break
			}
		}
	} else {
		big, small := d, o
		switch cmpAbs(d, o) {
		case 0:
			return Decimal{}, nil
		case -1:
			big, small = o, d
		}
		neg = big.neg
		copy(place(big), big.digits)
		borrow := byte(0)
		off := hi - small.exp + 1
		for j := off + len(small.digits) - 1; j >= 0; j-- {
			sub := borrow
			if j >= off && j < off+len(small.digits) {
				sub += small.digits[j-off]
			}
			if acc[j] >= sub {
				acc[j] -= sub
				borrow = 0
			} else {
				acc[j] = acc[j] + 10 - sub
				borrow = 1
			}
			if j < off && borrow == 0 {
				break
			}
		}
	}
	return normalize(neg, acc, hi+1)
}

// normalize builds a validated Decimal from raw digits whose first digit has
// weight 10^(exp-1).
func normalize(neg bool, raw []byte, exp int) (Decimal, error) {
	for len(raw) > 0 && raw[0] == 0 {
		raw = raw[1:]
		exp--
	}
	for len(raw) > 0 && raw[len(raw)-1] == 0 {
		raw = raw[:len(raw)-1]
	}
	if len(raw) == 0 {
		return Decimal{}, nil
	}
	switch {
	case exp-1 > MaxExponent:
		return Decimal{}, errOverflow
	case exp-1 < MinExponent:
		return Decimal{}, errUnderflow
	case len(raw) > MaxDigits:
		return Decimal{}, errOverflow // the service's word for it (see Add)
	}
	return Decimal{neg: neg, digits: bytes.Clone(raw), exp: exp}, nil
}

// Sub returns d-o with the same rules as Add.
func (d Decimal) Sub(o Decimal) (Decimal, error) { return d.Add(o.Neg()) }

// Error is a validation error whose Message matches the service's wording.
type Error struct {
	Message string
	// NotANumber is set for a string that is not a number; Value is that
	// string, as sent.
	NotANumber bool
	Value      string
}

func (e *Error) Error() string { return e.Message }

// NotANumber is the error of a string that is not a number: MsgNotANumber,
// ": " and the string, its decimal digits of the Basic Multilingual Plane
// written in ASCII ("１bob" is echoed as "1bob").
func NotANumber(s string) *Error {
	folded := strings.Map(func(r rune) rune {
		if r >= utf8.RuneSelf {
			if v := unicodeDigit(r); v >= 0 {
				return rune('0' + v)
			}
		}
		return r
	}, s)
	return &Error{Message: MsgNotANumber + ": " + folded, NotANumber: true, Value: s}
}

// IsNotANumber reports whether err is the error of a string that is not a
// number (not of one with too many digits or out of range).
func IsNotANumber(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.NotANumber
}
