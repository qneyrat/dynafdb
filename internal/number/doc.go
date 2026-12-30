// Package number implements DynamoDB numbers exactly, without float64.
//
// A DynamoDB number has at most 38 significant digits and is either zero or
// has a magnitude between 1E-130 and 9.9999999999999999999999999999999999999E+125.
// Every behaviour below was checked against DynamoDB Local, but for the texts of
// MsgNotANumber and MsgPrecision, which are the service's; the observed answers are frozen in
// testdata/*.json and replayed by the tests
// (testdata/adv_*.json adds every BMP character with a digit value, 38-digit
// forms at both ends of the range, arithmetic whose carry or cancellation
// crosses the limits, and N order over every exponent).
//
// # Parsing
//
// Parse accepts what DynamoDB accepts (Java BigDecimal syntax):
//
//   - an optional sign "+" or "-";
//   - digits with at most one ".", and at least one digit ("5.", ".5" are fine,
//     "." is not);
//   - an optional exponent "e" or "E", optional sign, at least one digit;
//     leading zeros of the exponent are ignored, but more than 10 remaining
//     exponent digits are rejected;
//   - digits may be any Unicode decimal digit of the Basic Multilingual Plane
//     ("١" or "１" are read as 1); nothing else is allowed: no spaces, no
//     "0x", "NaN", "Infinity", "_" or ",".
//
// It then checks, in this order:
//
//  1. syntax, and that the decimal scale (fraction digits minus exponent)
//     fits in a 32-bit integer, even for zero: MsgNotANumber;
//  2. magnitude below 1E126: MsgOverflow;
//  3. magnitude at least 1E-130: MsgUnderflow;
//  4. at most 38 significant digits once leading and trailing zeros are
//     dropped: MsgPrecision.
//
// DynamoDB Local counts the digits before the magnitude; the service the
// other way round (ExtendDB suite, tests/test_partiql_numbers.py and
// tests/test_item_operations.py).
//
// The parameters of PartiQL keep to 32 bits (java32.go, ParseParameter).
//
// "-0" is zero. Errors are *Error values whose Message is DynamoDB's text,
// without the "ValidationException" code.
//
// # Canonical form
//
// Canonical (and String) return the text DynamoDB returns when an item is read
// back after a PutItem: plain notation, never an exponent, no "+", no leading
// zeros except a single "0" before the point, no trailing fraction zeros,
// "0" for zero. Two equal numbers have the same canonical text, so
// types.AV.N strings compare with ==.
//
// # Arithmetic
//
// Cmp, Add and Sub are exact. Add and Sub never round: a result out of range
// fails with MsgOverflow or MsgUnderflow, then one that needs more than 38
// significant digits with MsgOverflow (not MsgPrecision, as in Parse), as
// DynamoDB does for "SET a = a + :v", "SET a = a - :v" and "ADD a :v".
// Results are canonical (see the deviation note below).
//
// # Ordered encoding
//
// AppendOrdered appends a byte string whose bytewise order is numeric order
// and that is self-delimiting, so it can sit inside a composite key with more
// bytes after it. DecodeOrdered reads it back and reports how many bytes it
// used. Layout:
//
//	zero:     0x02
//	positive: 0x03, e+129, p1+1, ..., pk+1, 0x00
//	negative: 0x01, ^(e+129), ^(p1+1), ..., ^(pk+1), 0xFF
//
// where the value is 0.d1d2...dn × 10^e (d1 != 0, e in [-129, 126]) and
// p1..pk are the digits taken two by two (the last pair padded with a zero),
// so an encoding is at most 22 bytes. DecodeOrdered rejects truncated or
// non-canonical input.
//
// # Other helpers
//
// FromInt64, Int64, Sign, Neg, Precision, Equal, IsZero, MustParse.
//
// # Known deviations from DynamoDB Local
//
//   - DynamoDB Local computes the decimal exponent with 32-bit wraparound and
//     fails with InternalFailure when trailing-zero stripping pushes the scale
//     below -2^31 (for example "1e2147483648" is reported as underflow and
//     "100e2147483647" as InternalFailure). Parse returns the mathematically
//     correct overflow or underflow instead. The affected inputs are listed in
//     the tests.
//   - DynamoDB Local stores arithmetic results with BigDecimal scale ("1.5 +
//     -1.5" reads back "0.0", "1.5 - -1.5" reads "3.0", and 38 nines after
//     the point plus 1E-38 reads back "1." followed by 38 zeros). Its precision
//     check uses the value without trailing zeros, as Add and Sub do; they
//     return canonical values ("0", "3", "1").
package number
