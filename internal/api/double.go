package api

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

// Double is a double member of the API (CapacityUnits, ReadCapacityUnits of
// a ConsumedCapacity, SizeEstimateRangeGB, ...). It encodes as DynamoDB,
// whose JSON writer prints Java's Double.toString: always a fraction part
// ("1.0", "0.5", "2.0"), and the scientific form below 1e-3 and from 1e7
// ("1.0E7", "1.5E-4"). boto3 then reads a float, as with DynamoDB, and not
// an int. It decodes from any JSON number.
type Double float64

var errDouble = errors.New("api: double is not finite")

// MarshalJSON implements json.Marshaler.
func (d Double) MarshalJSON() ([]byte, error) {
	f := float64(d)
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, errDouble
	}
	return AppendJavaDouble(nil, f), nil
}

// AppendJavaDouble appends f as Java's Double.toString writes it (for the
// values whose shortest decimal form is also Java's, which covers every
// capacity amount: multiples of 0.5).
func AppendJavaDouble(dst []byte, f float64) []byte {
	if f == 0 {
		if math.Signbit(f) {
			return append(dst, "-0.0"...)
		}
		return append(dst, "0.0"...)
	}
	if a := math.Abs(f); a >= 1e-3 && a < 1e7 {
		s := strconv.FormatFloat(f, 'f', -1, 64)
		dst = append(dst, s...)
		if !strings.Contains(s, ".") {
			dst = append(dst, ".0"...)
		}
		return dst
	}
	s := strconv.FormatFloat(f, 'E', -1, 64) // 1E+07, -1.5E-04
	mant, exp, _ := strings.Cut(s, "E")
	dst = append(dst, mant...)
	if !strings.Contains(mant, ".") {
		dst = append(dst, ".0"...)
	}
	dst = append(dst, 'E')
	if exp[0] == '-' {
		dst = append(dst, '-')
	}
	exp = strings.TrimLeft(exp[1:], "0")
	return append(dst, exp...)
}
