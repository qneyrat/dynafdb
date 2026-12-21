// Package number implements DynamoDB numbers: up to 38 significant digits,
// magnitude between 1E-130 and 9.9999999999999999999999999999999999999E+125
// (positive or negative), or zero.
//
// Contract used by the rest of the code base (signatures are fixed; bodies TODO):
//   - Parse validates a number as sent by a client and returns a Decimal.
//   - Canonical returns the unique text form stored in types.AV.N.
//   - AppendOrdered appends a byte encoding whose bytewise order equals numeric order
//     and that is self-delimiting (usable inside composite keys).
package number

// Decimal is an exact DynamoDB number.
type Decimal struct {
	// Implementation-defined. Zero value must represent 0.
	neg    bool
	digits []byte // significant digits, no leading/trailing zeros, each 0..9
	exp    int    // value = 0.d1d2d3... * 10^exp
}

// Parse parses a client-supplied number string. Errors carry the DynamoDB validation
// message (see Error).
func Parse(s string) (Decimal, error) { panic("TODO") }

// MustParse is Parse that panics on error; for tests and constants.
func MustParse(s string) Decimal {
	d, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return d
}

// Canonical returns the canonical text of d.
func (d Decimal) Canonical() string { panic("TODO") }

// Cmp returns -1, 0 or +1.
func (d Decimal) Cmp(o Decimal) int { panic("TODO") }

// Add returns d+o, or an error if the result leaves DynamoDB's range or needs
// more than 38 significant digits.
func (d Decimal) Add(o Decimal) (Decimal, error) { panic("TODO") }

// Sub returns d-o with the same rules as Add.
func (d Decimal) Sub(o Decimal) (Decimal, error) { panic("TODO") }

// IsZero reports whether d is 0.
func (d Decimal) IsZero() bool { return len(d.digits) == 0 }

// AppendOrdered appends the order-preserving, self-delimiting encoding of d to dst.
func (d Decimal) AppendOrdered(dst []byte) []byte { panic("TODO") }

// DecodeOrdered decodes one number from the start of b and returns it with the
// number of bytes consumed.
func DecodeOrdered(b []byte) (Decimal, int, error) { panic("TODO") }

// Error is a validation error whose Message matches DynamoDB's wording.
type Error struct{ Message string }

func (e *Error) Error() string { return e.Message }
