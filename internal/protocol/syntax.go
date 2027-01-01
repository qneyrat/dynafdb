package protocol

import (
	"bytes"
	"encoding/json"
	"strings"
)

// CheckSyntax reports whether body passes the JSON check DynamoDB runs
// before authentication; a failure is a SerializationException without
// message. The check was mapped on the real endpoint (testdata/real_syntax.json)
// and is looser than JSON:
//
//   - an empty body passes, a body of whitespace only fails; whitespace is
//     0x00, 0x09 to 0x0d, 0x20 and 0xa0;
//   - only the first value is checked, anything after it passes ("{} xx");
//   - a number is '-' or a digit followed by any run of digits, '.', 'e',
//     'E', '+' and '-' ("01", "1.", "1.2.3" and "-" pass; ".5", "+1" fail);
//   - true, false and null must be spelled exactly;
//   - strings reject raw bytes below 0x20 and unknown escapes; \u takes four
//     bytes from '0' to 'g' ("\u12G4" passes, "\u000/" and "\u000h" do not:
//     ExtendDB suite, tests/test_request_nesting_depth.py); invalid UTF-8
//     passes;
//   - in an object, members need ':' and ',' (no trailing comma); in an
//     array, the comma between elements is optional ("[1 2]" passes) but
//     "[1,]" and "[1,,2]" fail;
//   - nesting depth is not limited.
//
// The service then reads what passes: a number as its digits spell it ("01" is
// 1, "1." is 1), see strictJSON.
func CheckSyntax(body []byte) error {
	if len(body) == 0 || scanJSON(body, nil) {
		return nil
	}
	return NewSerializationException("")
}

// strictJSON rewrites the first value of a body that passes CheckSyntax as
// JSON that encoding/json reads; ok is false for a body that does not pass.
func strictJSON(body []byte) (strict []byte, ok bool) {
	out := make([]byte, 0, len(body)+len(body)/8)
	ok = scanJSON(body, &out)
	return out, ok
}

// StrictBody returns a body that passes CheckSyntax as the JSON the service
// reads in it: its first value, in the grammar of encoding/json. The server
// does it once, for everything that reads a request: the handlers and what
// runs ahead of them (tables of a request, routers, throttling) then see the
// same members. Any other body is returned as is.
func StrictBody(body []byte) []byte {
	if len(body) == 0 || json.Valid(body) {
		return body
	}
	if strict, ok := strictJSON(body); ok {
		return strict
	}
	return body
}

func isPreauthSpace(c byte) bool {
	switch c {
	case 0x00, '\t', '\n', 0x0b, '\f', '\r', ' ', 0xa0:
		return true
	}
	return false
}

func skipPreauthSpace(b []byte, i int) int {
	for i < len(b) && isPreauthSpace(b[i]) {
		i++
	}
	return i
}

// scanJSON scans the first value of b iteratively (an explicit stack of open
// containers, so that a 16 MiB "[[[[..." cannot exhaust the stack) and
// reports whether it passes. out, when not nil, receives it as strict JSON.
func scanJSON(b []byte, out *[]byte) bool {
	emit := func(p ...byte) {
		if out != nil {
			*out = append(*out, p...)
		}
	}
	var stack []byte // '{' or '['
	i := 0
	for {
		// A value is expected at i.
		i = skipPreauthSpace(b, i)
		if i >= len(b) {
			return false
		}
		switch c := b[i]; {
		case c == '{':
			i = skipPreauthSpace(b, i+1)
			emit('{')
			if i < len(b) && b[i] == '}' {
				i++
				emit('}')
				break
			}
			stack = append(stack, '{')
			var ok bool
			if i, ok = scanPreauthKey(b, i, out); !ok {
				return false
			}
			continue
		case c == '[':
			i = skipPreauthSpace(b, i+1)
			emit('[')
			if i < len(b) && b[i] == ']' {
				i++
				emit(']')
				break
			}
			stack = append(stack, '[')
			continue
		case c == '"':
			var ok bool
			if i, ok = scanPreauthString(b, i, out); !ok {
				return false
			}
		case c == '-' || '0' <= c && c <= '9':
			start := i
			for i++; i < len(b) && strings.IndexByte("0123456789.eE+-", b[i]) >= 0; i++ {
			}
			if out != nil {
				*out = appendNumber(*out, b[start:i])
			}
		case bytes.HasPrefix(b[i:], []byte("true")), bytes.HasPrefix(b[i:], []byte("null")):
			emit(b[i : i+4]...)
			i += 4
		case bytes.HasPrefix(b[i:], []byte("false")):
			emit(b[i : i+5]...)
			i += 5
		default:
			return false
		}
		// A value ended at i: close containers, or find where the next
		// value starts.
	next:
		for {
			if len(stack) == 0 {
				return true
			}
			i = skipPreauthSpace(b, i)
			if i >= len(b) {
				return false
			}
			if stack[len(stack)-1] == '{' {
				switch b[i] {
				case '}':
					emit('}')
					stack = stack[:len(stack)-1]
					i++
				case ',':
					emit(',')
					var ok bool
					if i, ok = scanPreauthKey(b, skipPreauthSpace(b, i+1), out); !ok {
						return false
					}
					break next
				default:
					return false
				}
				continue
			}
			switch b[i] {
			case ']':
				emit(']')
				stack = stack[:len(stack)-1]
				i++
			case ',':
				emit(',')
				i++
				break next
			default:
				emit(',')
				break next // elements may follow each other without a comma
			}
		}
	}
}

// scanPreauthKey reads `"name" :` at i and returns the index after ':'.
func scanPreauthKey(b []byte, i int, out *[]byte) (int, bool) {
	if i >= len(b) || b[i] != '"' {
		return i, false
	}
	i, ok := scanPreauthString(b, i, out)
	if !ok {
		return i, false
	}
	i = skipPreauthSpace(b, i)
	if i >= len(b) || b[i] != ':' {
		return i, false
	}
	if out != nil {
		*out = append(*out, ':')
	}
	return i + 1, true
}

// scanPreauthString reads the string starting with the quote at i and
// returns the index after the closing quote.
func scanPreauthString(b []byte, i int, out *[]byte) (int, bool) {
	from := i // what out does not hold yet
	for i++; i < len(b); {
		switch c := b[i]; {
		case c == '"':
			if out != nil {
				*out = append(*out, b[from:i+1]...)
			}
			return i + 1, true
		case c < 0x20:
			return i, false
		case c == '\\':
			if i+1 >= len(b) {
				return i, false
			}
			switch b[i+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i += 2
			case 'u':
				if i+6 > len(b) {
					return i, false
				}
				hex := true
				for _, c := range b[i+2 : i+6] {
					if c < '0' || c > 'g' {
						return i, false
					}
					hex = hex && (c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F')
				}
				if !hex && out != nil { // the character the service reads was not measured
					*out = append(append(*out, b[from:i]...), `\ufffd`...)
					from = i + 6
				}
				i += 6
			default:
				return i, false
			}
		default:
			i++
		}
	}
	return i, false
}

// appendNumber appends a number of the looser grammar as JSON writes it: the
// zeros ahead of its digits and a point or an exponent without digits are
// dropped, as is what no longer belongs to one number ("1.2.3" is 1.2). A
// minus sign alone is 0.
func appendNumber(dst, n []byte) []byte {
	digits := func() []byte {
		i := 0
		for i < len(n) && '0' <= n[i] && n[i] <= '9' {
			i++
		}
		d := n[:i]
		n = n[i:]
		return d
	}
	if n[0] == '-' {
		dst = append(dst, '-')
		n = n[1:]
	}
	whole := bytes.TrimLeft(digits(), "0")
	if len(whole) == 0 {
		whole = []byte{'0'}
	}
	dst = append(dst, whole...)
	if len(n) > 0 && n[0] == '.' {
		n = n[1:]
		if frac := digits(); len(frac) > 0 {
			dst = append(append(dst, '.'), frac...)
		}
	}
	if len(n) > 1 && (n[0] == 'e' || n[0] == 'E') {
		sign := byte('+')
		if n = n[1:]; n[0] == '+' || n[0] == '-' {
			sign, n = n[0], n[1:]
		}
		if exp := digits(); len(exp) > 0 {
			dst = append(append(dst, 'e', sign), exp...)
		}
	}
	return dst
}
