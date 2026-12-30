package number

import (
	"math"
	"strings"
	"unicode/utf8"
)

// Magnitude32 reads a number as the PartiQL operations do, with an exponent
// and a scale of 32 bits (a java.math.BigDecimal). fits is false when either
// is out of that range: such a text is not a number for them, where the
// other operations find an overflow. magnitude is its digits minus its
// scale: past 32 bits it wraps, which they take for an underflow (ExtendDB
// suite, measured on Amazon DynamoDB). s must be a number (Parse).
func Magnitude32(s string) (magnitude int64, fits bool) {
	mantissa, exponent := s, ""
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mantissa, exponent = s[:i], s[i+1:]
	}
	var exp int64
	if exponent != "" {
		e, ok := parseExp(exponent)
		if !ok || e < math.MinInt32 || e > math.MaxInt32 {
			return 0, false
		}
		exp = e
	}
	whole, fraction, _ := strings.Cut(strings.TrimLeft(mantissa, "+-"), ".")
	scale := int64(utf8.RuneCountInString(fraction)) - exp
	if scale < math.MinInt32 || scale > math.MaxInt32 {
		return 0, false
	}
	digits := utf8.RuneCountInString(strings.TrimLeft(whole+fraction, "0"))
	return max(int64(digits), 1) - scale, true
}
