// Property tests: Cmp, Add, Sub and the ordered encoding against math/big on
// numbers from a seeded generator biased toward near-equal pairs.

package number

import (
	"bytes"
	"math"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"
	"unicode"
)

const propIters = 200_000

func newRand() *rand.Rand { return rand.New(rand.NewPCG(20261221, 38)) }

// genDecimal returns a valid random Decimal.
func genDecimal(r *rand.Rand) Decimal {
	if r.IntN(20) == 0 {
		return Decimal{}
	}
	n := 1 + r.IntN(MaxDigits)
	if r.IntN(4) == 0 {
		n = 1 + r.IntN(3)
	}
	digits := make([]byte, n)
	for i := range digits {
		digits[i] = byte(r.IntN(10))
	}
	digits[0] = byte(1 + r.IntN(9))
	digits[n-1] = byte(1 + r.IntN(9))
	exp := MinExponent + 1 + r.IntN(MaxExponent-MinExponent+1)
	if r.IntN(3) == 0 {
		exp = r.IntN(9) - 4 // around 1
	}
	return Decimal{neg: r.IntN(2) == 0, digits: digits, exp: exp}
}

// genNear returns a number close to a, to exercise prefixes, terminators and
// carries.
func genNear(r *rand.Rand, a Decimal) Decimal {
	if a.IsZero() {
		return genDecimal(r)
	}
	switch r.IntN(8) {
	case 0: // equal, distinct backing array
		return Decimal{neg: a.neg, digits: bytes.Clone(a.digits), exp: a.exp}
	case 1: // opposite sign
		return a.Neg()
	case 2: // proper prefix of the digits
		if len(a.digits) > 1 {
			k := 1 + r.IntN(len(a.digits)-1)
			for k > 1 && a.digits[k-1] == 0 {
				k--
			}
			return Decimal{neg: a.neg, digits: bytes.Clone(a.digits[:k]), exp: a.exp}
		}
	case 3: // longer, a as prefix
		if len(a.digits) < MaxDigits {
			d := append(bytes.Clone(a.digits), byte(1+r.IntN(9)))
			return Decimal{neg: a.neg, digits: d, exp: a.exp}
		}
	case 4, 5: // plus or minus one unit in the last place (or a smaller step)
		ulp := Decimal{digits: []byte{1}, exp: a.exp - len(a.digits) + 1 - r.IntN(2)}
		if r.IntN(2) == 0 {
			ulp = ulp.Neg()
		}
		if b, err := a.Add(ulp); err == nil {
			return b
		}
	case 6: // same digits, neighbour exponent
		e := a.exp + 1 - 2*r.IntN(2)
		if e-1 >= MinExponent && e-1 <= MaxExponent {
			return Decimal{neg: a.neg, digits: a.digits, exp: e}
		}
	}
	return genDecimal(r)
}

func genPair(r *rand.Rand) (Decimal, Decimal) {
	a := genDecimal(r)
	if r.IntN(3) == 0 {
		return a, genDecimal(r)
	}
	return a, genNear(r, a)
}

// checkValid fails if d breaks the Decimal invariants.
func checkValid(t *testing.T, d Decimal) {
	t.Helper()
	if d.IsZero() {
		if d.neg || d.exp != 0 {
			t.Fatalf("non-canonical zero %#v", d)
		}
		return
	}
	n := len(d.digits)
	if n > MaxDigits || d.digits[0] == 0 || d.digits[n-1] == 0 || d.exp-1 < MinExponent || d.exp-1 > MaxExponent {
		t.Fatalf("invalid decimal %#v", d)
	}
	for _, v := range d.digits {
		if v > 9 {
			t.Fatalf("invalid digit in %#v", d)
		}
	}
}

func toRat(t *testing.T, d Decimal) *big.Rat {
	t.Helper()
	q, ok := new(big.Rat).SetString(d.Canonical())
	if !ok {
		t.Fatalf("big.Rat cannot read %q", d.Canonical())
	}
	return q
}

// refResult computes the expected Add result of an exact value q with
// math/big: the canonical text, or the expected error message.
func refResult(q *big.Rat) (string, string) {
	if q.Sign() == 0 {
		return "0", ""
	}
	// Every operand digit has weight >= 10^(MinExponent-MaxDigits), so
	// q * 10^scale is an integer.
	const scale = MaxDigits - MinExponent + 2
	n := new(big.Rat).Mul(q, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil)))
	if !n.IsInt() {
		panic("scale too small")
	}
	s := n.Num().String()
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	adj := len(s) - 1 - scale
	sig := strings.TrimRight(s, "0")
	switch {
	case adj > MaxExponent:
		return "", MsgOverflow
	case adj < MinExponent:
		return "", MsgUnderflow
	case len(sig) > MaxDigits:
		return "", MsgOverflow // not MsgPrecision: Add
	}
	// Plain notation of sig * 10^(adj+1-len(sig)).
	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	e := adj + 1
	switch {
	case e <= 0:
		b.WriteString("0." + strings.Repeat("0", -e) + sig)
	case e < len(sig):
		b.WriteString(sig[:e] + "." + sig[e:])
	default:
		b.WriteString(sig + strings.Repeat("0", e-len(sig)))
	}
	return b.String(), ""
}

func TestPropertyCmpAndEncoding(t *testing.T) {
	r := newRand()
	var suffix [8]byte
	for range propIters {
		a, b := genPair(r)
		checkValid(t, a)
		checkValid(t, b)
		want := toRat(t, a).Cmp(toRat(t, b))
		if got := a.Cmp(b); got != want {
			t.Fatalf("Cmp(%s, %s) = %d, want %d", a, b, got, want)
		}
		ea, eb := a.AppendOrdered(nil), b.AppendOrdered(nil)
		if got := bytes.Compare(ea, eb); got != want {
			t.Fatalf("bytes.Compare(enc(%s), enc(%s)) = %d, want %d (% x vs % x)", a, b, got, want, ea, eb)
		}
		if len(ea) > MaxOrderedLen {
			t.Fatalf("enc(%s) is %d bytes > %d", a, len(ea), MaxOrderedLen)
		}
		// Decode with a random suffix after the encoding.
		k := r.IntN(len(suffix) + 1)
		for i := range k {
			suffix[i] = byte(r.Uint32())
		}
		buf := append(bytes.Clone(ea), suffix[:k]...)
		d, n, err := DecodeOrdered(buf)
		if err != nil || n != len(ea) || d.Cmp(a) != 0 || d.Canonical() != a.Canonical() {
			t.Fatalf("DecodeOrdered(enc(%s)+% x) = %s, %d, %v; want %s, %d", a, suffix[:k], d, n, err, a, len(ea))
		}
		checkValid(t, d)
		// Truncated encodings are rejected.
		if len(ea) > 1 {
			if _, _, err := DecodeOrdered(ea[:r.IntN(len(ea)-1)+1]); err == nil {
				t.Fatalf("DecodeOrdered accepted a truncated encoding of %s", a)
			}
		}
	}
}

func TestPropertyAddSub(t *testing.T) {
	r := newRand()
	for range propIters / 2 {
		a, b := genPair(r)
		aCopy, bCopy := bytes.Clone(a.digits), bytes.Clone(b.digits)
		qa, qb := toRat(t, a), toRat(t, b)
		for _, op := range []string{"+", "-"} {
			var got Decimal
			var err error
			var q *big.Rat
			if op == "+" {
				got, err = a.Add(b)
				q = new(big.Rat).Add(qa, qb)
			} else {
				got, err = a.Sub(b)
				q = new(big.Rat).Sub(qa, qb)
			}
			wantS, wantErr := refResult(q)
			if wantErr != "" {
				if err == nil || err.Error() != wantErr {
					t.Fatalf("%s %s %s = %s, %v; want error %q", a, op, b, got, err, wantErr)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s %s %s: unexpected error %v, want %s", a, op, b, err, wantS)
			}
			checkValid(t, got)
			if got.Canonical() != wantS {
				t.Fatalf("%s %s %s = %s, want %s", a, op, b, got, wantS)
			}
		}
		if !bytes.Equal(a.digits, aCopy) || !bytes.Equal(b.digits, bCopy) {
			t.Fatalf("Add/Sub modified an operand")
		}
	}
}

// TestPropertyParseRoundTrip: Parse(Canonical(x)) == x, also through a
// scientific-notation spelling.
func TestPropertyParseRoundTrip(t *testing.T) {
	r := newRand()
	for range propIters / 4 {
		a := genDecimal(r)
		s := a.Canonical()
		d, err := Parse(s)
		if err != nil || d.Canonical() != s {
			t.Fatalf("Parse(%q) = %s, %v", s, d, err)
		}
		checkValid(t, d)
		if a.IsZero() {
			continue
		}
		// 0.d1d2...dn E exp, with some leading and trailing zeros.
		var b strings.Builder
		if a.neg {
			b.WriteByte('-')
		}
		b.WriteString(strings.Repeat("0", r.IntN(3)) + ".")
		for _, v := range a.digits {
			b.WriteByte('0' + v)
		}
		b.WriteString(strings.Repeat("0", r.IntN(3)))
		b.WriteString("E")
		b.WriteString(big.NewInt(int64(a.exp)).String())
		d, err = Parse(b.String())
		if err != nil || d.Canonical() != s {
			t.Fatalf("Parse(%q) = %s, %v; want %s", b.String(), d, err, s)
		}
	}
}

func TestDecodeOrderedRandomBytes(t *testing.T) {
	r := newRand()
	buf := make([]byte, 32)
	for range propIters {
		n := r.IntN(len(buf) + 1)
		for i := range n {
			buf[i] = byte(r.Uint32())
		}
		if r.IntN(2) == 0 && n > 0 {
			buf[0] = byte(ordNeg + r.IntN(3))
		}
		d, used, err := DecodeOrdered(buf[:n])
		if err != nil {
			continue
		}
		checkValid(t, d)
		if enc := d.AppendOrdered(nil); !bytes.Equal(enc, buf[:used]) {
			t.Fatalf("DecodeOrdered(% x) accepted a non-canonical encoding of %s (% x)", buf[:n], d, enc)
		}
	}
}

func TestDecodeOrderedErrors(t *testing.T) {
	for _, b := range [][]byte{
		nil,
		{0x00},
		{0x04},
		{ordPos},
		{ordPos, 0x80},
		{ordPos, 0x80, 0x00},             // no digits
		{ordPos, 0x80, 0x01, 0x00},       // pair 00: leading zero
		{ordPos, 0x80, 0x0B, 0x01, 0x00}, // "10" then "00": trailing zeros
		{ordPos, 0x80, 0x66, 0x00},       // pair 101
		{ordNeg, 0x7F, 0xF4},             // no terminator
		append(append([]byte{ordPos, 0x80}, bytes.Repeat([]byte{0x0C}, 20)...), 0x00), // 40 digits
	} {
		if d, n, err := DecodeOrdered(b); err == nil {
			t.Errorf("DecodeOrdered(% x) = %s, %d, nil; want error", b, d, n)
		}
	}
}

func TestOrderedExamples(t *testing.T) {
	for _, c := range []struct {
		in  string
		enc []byte
	}{
		{"0", []byte{0x02}},
		{"1", []byte{0x03, 130, 11, 0x00}},
		{"-1", []byte{0x01, ^byte(130), ^byte(11), 0xFF}},
		{"12.5", []byte{0x03, 131, 13, 51, 0x00}},
		{"1e-130", []byte{0x03, 0, 11, 0x00}},
		{"9.9999999999999999999999999999999999999e125", append(append([]byte{0x03, 255}, bytes.Repeat([]byte{100}, 19)...), 0x00)},
	} {
		got := MustParse(c.in).AppendOrdered([]byte{0xAA})
		if !bytes.Equal(got[1:], c.enc) || got[0] != 0xAA {
			t.Errorf("AppendOrdered(%s) = % x, want % x after the prefix", c.in, got, c.enc)
		}
	}
}

func TestCanonicalExamples(t *testing.T) {
	for in, want := range map[string]string{
		"0": "0", "-0": "0", "+0.000e5": "0", "1": "1", "-1": "-1", "1.10": "1.1", "100": "100",
		"1e2": "100", "1.5e1": "15", "12.34": "12.34", "0.001": "0.001", "-0.001e-2": "-0.00001",
		"1E-130": "0." + strings.Repeat("0", 129) + "1",
		"1E125":  "1" + strings.Repeat("0", 125),
	} {
		if got := MustParse(in).Canonical(); got != want {
			t.Errorf("Canonical(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestInt64(t *testing.T) {
	for _, v := range []int64{0, 1, -1, 10, 1000, -120, 1234567890123, math.MaxInt64, math.MinInt64, math.MinInt64 + 1} {
		d := FromInt64(v)
		checkValid(t, d)
		if d.Canonical() != big.NewInt(v).String() {
			t.Errorf("FromInt64(%d) = %s", v, d)
		}
		if got, ok := d.Int64(); !ok || got != v {
			t.Errorf("Int64(%s) = %d, %v", d, got, ok)
		}
	}
	for _, s := range []string{"0.5", "-1.5", "9223372036854775808", "-9223372036854775809", "1e30", "1e-3"} {
		if v, ok := MustParse(s).Int64(); ok {
			t.Errorf("Int64(%s) = %d, true; want false", s, v)
		}
	}
	if v, ok := MustParse("1.5e3").Int64(); !ok || v != 1500 {
		t.Errorf("Int64(1.5e3) = %d, %v", v, ok)
	}
}

func TestSignNegPrecision(t *testing.T) {
	d := MustParse("-12.50")
	if d.Sign() != -1 || d.Neg().Sign() != 1 || d.Neg().Neg().Canonical() != "-12.5" || d.Precision() != 3 {
		t.Errorf("Sign/Neg/Precision wrong for %s", d)
	}
	var z Decimal
	if z.Sign() != 0 || z.Neg().Canonical() != "0" || z.Precision() != 0 || !z.Equal(MustParse("-0.0")) {
		t.Errorf("zero value wrong")
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{"1", "-0", ".5", "5.", "1e3", "1E+3", "1e-130", "١٢", "0x10", "1e0000000000005", "9.9999999999999999999999999999999999999e125"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, err := Parse(s)
		if err != nil {
			if _, ok := err.(*Error); !ok {
				t.Fatalf("Parse(%q) returned %T", s, err)
			}
			return
		}
		checkValid(t, d)
		c := d.Canonical()
		if d2, err := Parse(c); err != nil || d2.Canonical() != c {
			t.Fatalf("Parse(Canonical(Parse(%q))) = %v, %v", s, d2, err)
		}
		if d3, n, err := DecodeOrdered(d.AppendOrdered(nil)); err != nil || d3.Canonical() != c || n == 0 {
			t.Fatalf("ordered round trip of %q failed", s)
		}
		// For ASCII input math/big must agree on the value.
		if q, ok := new(big.Rat).SetString(s); ok && !strings.ContainsAny(s, "/_xXpP") && toRat(t, d).Cmp(q) != 0 {
			t.Fatalf("Parse(%q) = %s, math/big says %s", s, d, q.FloatString(40))
		}
	})
}

// TestUnicodeDigitTable checks the assumption behind unicodeDigit: every BMP
// range of unicode.Nd is a block of ten digits starting at zero.
func TestUnicodeDigitTable(t *testing.T) {
	for _, rg := range unicode.Nd.R16 {
		if rg.Stride != 1 || (rg.Hi-rg.Lo+1)%10 != 0 {
			t.Errorf("unexpected Nd range %+v", rg)
		}
	}
	for r := rune(0); r <= 0x10FFFF; r++ {
		v := unicodeDigit(r)
		if want := unicode.IsDigit(r) && r <= 0xFFFF; (v >= 0) != want {
			t.Fatalf("unicodeDigit(%U) = %d", r, v)
		}
		if r >= '0' && r <= '9' && v != int(r-'0') {
			t.Fatalf("unicodeDigit(%q) = %d", r, v)
		}
	}
}
