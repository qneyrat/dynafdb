// Package protocol: strict, case-sensitive JSON decoding of request bodies.
package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/qneyrat/dynafdb/internal/types"
)

var (
	unmarshalerType = reflect.TypeFor[json.Unmarshaler]()
	numberType      = reflect.TypeFor[json.Number]()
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
//   - strings reject raw bytes below 0x20 and unknown escapes; \u takes any
//     four bytes ("\uZZZZ" passes); invalid UTF-8 passes;
//   - in an object, members need ':' and ',' (no trailing comma); in an
//     array, the comma between elements is optional ("[1 2]" passes) but
//     "[1,]" and "[1,,2]" fail;
//   - nesting depth is not limited.
func CheckSyntax(body []byte) error {
	if len(body) == 0 || preauthJSONOK(body) {
		return nil
	}
	return NewSerializationException("")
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

// preauthJSONOK scans the first value of b iteratively (an explicit stack
// of open containers, so that a 16 MiB "[[[[..." cannot exhaust the stack).
func preauthJSONOK(b []byte) bool {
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
			if i < len(b) && b[i] == '}' {
				i++
				break
			}
			stack = append(stack, '{')
			var ok bool
			if i, ok = scanPreauthKey(b, i); !ok {
				return false
			}
			continue
		case c == '[':
			i = skipPreauthSpace(b, i+1)
			if i < len(b) && b[i] == ']' {
				i++
				break
			}
			stack = append(stack, '[')
			continue
		case c == '"':
			var ok bool
			if i, ok = scanPreauthString(b, i); !ok {
				return false
			}
		case c == '-' || '0' <= c && c <= '9':
			i++
			for i < len(b) && strings.IndexByte("0123456789.eE+-", b[i]) >= 0 {
				i++
			}
		case bytes.HasPrefix(b[i:], []byte("true")), bytes.HasPrefix(b[i:], []byte("null")):
			i += 4
		case bytes.HasPrefix(b[i:], []byte("false")):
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
					stack = stack[:len(stack)-1]
					i++
				case ',':
					var ok bool
					if i, ok = scanPreauthKey(b, skipPreauthSpace(b, i+1)); !ok {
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
				stack = stack[:len(stack)-1]
				i++
			case ',':
				i++
				break next
			default:
				break next // elements may follow each other without a comma
			}
		}
	}
}

// scanPreauthKey reads `"name" :` at i and returns the index after ':'.
func scanPreauthKey(b []byte, i int) (int, bool) {
	if i >= len(b) || b[i] != '"' {
		return i, false
	}
	i, ok := scanPreauthString(b, i)
	if !ok {
		return i, false
	}
	i = skipPreauthSpace(b, i)
	if i >= len(b) || b[i] != ':' {
		return i, false
	}
	return i + 1, true
}

// scanPreauthString reads the string starting with the quote at i and
// returns the index after the closing quote.
func scanPreauthString(b []byte, i int) (int, bool) {
	for i++; i < len(b); {
		switch c := b[i]; {
		case c == '"':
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

// Unmarshal decodes a request body into v, a non-nil pointer.
//
// Unlike encoding/json, member names match struct tags (or field names)
// exactly, as in DynamoDB where "tablename" is not "TableName". Unknown
// members are ignored, like DynamoDB does. A JSON null leaves the target at
// its zero value, so use pointer fields to tell an absent or null member
// from an empty one. An empty body or "null" decodes as {}; data after the
// first value is ignored.
//
// Types are strict: a string is not accepted for a number, nor for a boolean
// but for a few (stringBools), nor a number for a string. A non-integral number for an integer field is
// truncated (DynamoDB Local accepts {"Limit": 5.5}). []byte reads standard
// Base64. Use int for the model's "integer" shapes and int64 for "long"
// shapes: error messages name them Integer and Long.
//
// The type-mismatch messages ("NUMBER_VALUE cannot be converted to
// String", "Start of structure or map found where not expected.", ...)
// imitate coral's wording but were not observed: the real endpoint checks
// types only after authentication, which we cannot pass without
// credentials.
// Types implementing json.Unmarshaler receive the raw member; if they
// return an *Error it is passed through, a *types.Error becomes a
// ValidationException or a SerializationException according to its Code
// (message from ClientMessage), any other error becomes a
// SerializationException with that message. A ValidationException does not
// stop decoding: it is returned at the end unless a SerializationException
// comes later in the body (DynamoDB Local answers a type error even when an
// invalid attribute value precedes it); InvalidMember then gives the first
// one of each member. interface{} targets use
// encoding/json with UseNumber.
//
// Errors are *Error values of type SerializationException.
func Unmarshal(body []byte, v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("protocol.Unmarshal: need a non-nil pointer, got %T", v)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	d := decoder{dec: json.NewDecoder(bytes.NewReader(body))}
	d.dec.UseNumber()
	if err := d.value(rv.Elem()); err != nil {
		return err
	}
	if len(d.invalid) == 0 {
		return nil
	}
	for _, f := range d.invalid {
		f.numberUnder()
	}
	older := d.nullName || jsonDepth(body) >= olderDepth
	for _, f := range d.invalid {
		older = older || f.untyped()
	}
	if older {
		for _, f := range d.invalid {
			f.nameEntry()
		}
	}
	e := *d.invalid[0].err
	e.members, e.older = d.invalid, older
	return &e
}

// olderDepth is the number of JSON levels from which the service runs its
// older checks (OlderChecks): 127 have the newer ones (ExtendDB suite,
// tests/test_item_operations.py).
const olderDepth = 128

// jsonDepth is the deepest nesting of objects and arrays in a body that
// decoded.
func jsonDepth(body []byte) int {
	depth, deepest := 0, 0
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '{', '[':
			depth++
			deepest = max(deepest, depth)
		case '}', ']':
			depth--
		case '"':
			for i++; i < len(body) && body[i] != '"'; i++ {
				if body[i] == '\\' {
					i++
				}
			}
		}
	}
	return deepest
}

type decoder struct {
	dec   *json.Decoder
	depth int
	// invalid holds the first ValidationException that UnmarshalJSON
	// returned in each member of the request, in the body's order. Decoding
	// goes on, so that a SerializationException further in the body wins, as
	// in DynamoDB where the whole body is deserialized before attribute
	// values are validated.
	invalid []memberFault
	member  string // member of the request being decoded
	// nullName is set by a null in the request's ExpressionAttributeNames.
	nullName bool
}

const maxDecodeDepth = 512

func syntaxErr(err error) error {
	if e, ok := AsError(err); ok {
		return e
	}
	return NewSerializationException("")
}

func usesRaw(t reflect.Type) bool {
	if t.Kind() == reflect.Interface {
		return true
	}
	if t.Implements(unmarshalerType) || reflect.PointerTo(t).Implements(unmarshalerType) {
		return true
	}
	return t.Kind() == reflect.Pointer && usesRaw(t.Elem())
}

func (d *decoder) value(v reflect.Value) error {
	if usesRaw(v.Type()) {
		var raw json.RawMessage
		if err := d.dec.Decode(&raw); err != nil {
			return syntaxErr(err)
		}
		return d.rawInto(raw, v)
	}
	tok, err := d.dec.Token()
	if err != nil {
		return syntaxErr(err)
	}
	return d.token(tok, v)
}

func (d *decoder) rawInto(raw json.RawMessage, v reflect.Value) error {
	isNull := bytes.Equal(raw, []byte("null"))
	switch {
	case v.Kind() == reflect.Interface:
		if isNull {
			v.SetZero()
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var x any
		if err := dec.Decode(&x); err != nil {
			return syntaxErr(err)
		}
		if x == nil {
			v.SetZero()
		} else {
			v.Set(reflect.ValueOf(x))
		}
		return nil
	case v.Kind() == reflect.Pointer && !v.Type().Implements(unmarshalerType):
		if isNull {
			v.SetZero()
			return nil
		}
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		return d.rawInto(raw, v.Elem())
	}
	var u json.Unmarshaler
	if v.Kind() == reflect.Pointer {
		if isNull {
			v.SetZero()
			return nil
		}
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		u = v.Interface().(json.Unmarshaler)
	} else {
		u = v.Addr().Interface().(json.Unmarshaler)
	}
	if err := u.UnmarshalJSON(raw); err != nil {
		e := unmarshalerError(err)
		if e.Name() != "ValidationException" {
			return e
		}
		if n := len(d.invalid); n == 0 || d.invalid[n-1].member != d.member {
			d.invalid = append(d.invalid, memberFault{d.member, e, raw})
		}
	}
	return nil
}

// unmarshalerError converts the error of a member's UnmarshalJSON: an *Error
// is kept, a *types.Error keeps its class (ValidationException or
// SerializationException) and DynamoDB's message (with the
// ExpressionAttributeValues wording when it names an entry), anything else is
// a SerializationException carrying the error text.
func unmarshalerError(err error) *Error {
	if e, ok := AsError(err); ok {
		return e
	}
	var te *types.Error
	if errors.As(err, &te) {
		e := NewSerializationException(te.ClientMessage())
		if te.Code == types.CodeValidation {
			e = NewValidationException(te.ClientMessage())
		}
		e.cause = te
		return e
	}
	return NewSerializationException(err.Error())
}

func (d *decoder) token(tok json.Token, v reflect.Value) error {
	if tok == nil {
		v.SetZero()
		return nil
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		return d.token(tok, v.Elem())
	}
	switch t := tok.(type) {
	case json.Delim:
		d.depth++
		defer func() { d.depth-- }()
		if d.depth > maxDecodeDepth {
			return NewSerializationException("Nesting depth exceeded")
		}
		if t == '{' {
			return d.object(v)
		}
		return d.array(v)
	case string:
		return setString(t, v)
	case json.Number:
		return setNumber(t, v)
	case bool:
		if v.Kind() != reflect.Bool {
			name := "FALSE_VALUE"
			if t {
				name = "TRUE_VALUE"
			}
			return mismatch(name, v.Type())
		}
		v.SetBool(t)
		return nil
	}
	return NewSerializationException("")
}

func (d *decoder) object(v reflect.Value) error {
	switch v.Kind() {
	case reflect.Struct:
		fields := structFields(v.Type())
		for d.dec.More() {
			key, err := d.key()
			if err != nil {
				return err
			}
			if d.depth == 1 {
				d.member = key
			}
			idx, ok := fields[key]
			if !ok {
				var skip json.RawMessage
				if err := d.dec.Decode(&skip); err != nil {
					return syntaxErr(err)
				}
				continue
			}
			if err := d.value(v.FieldByIndex(idx)); err != nil {
				return err
			}
		}
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return NewSerializationException("Start of structure or map found where not expected.")
		}
		if v.IsNil() {
			v.Set(reflect.MakeMap(v.Type()))
		}
		et := v.Type().Elem()
		for d.dec.More() {
			key, err := d.key()
			if err != nil {
				return err
			}
			ev := reflect.New(et).Elem()
			if d.depth == 2 && d.member == "ExpressionAttributeNames" && et.Kind() == reflect.String {
				err = d.name(key, ev)
			} else {
				err = d.value(ev)
			}
			if err != nil {
				return err
			}
			v.SetMapIndex(reflect.ValueOf(key).Convert(v.Type().Key()), ev)
		}
	default:
		return NewSerializationException("Start of structure or map found where not expected.")
	}
	if _, err := d.dec.Token(); err != nil { // '}'
		return syntaxErr(err)
	}
	return nil
}

// name decodes an entry of the request's ExpressionAttributeNames. A null
// reads as an empty name, which is a fault of its own, and makes the service
// run its older checks: the request goes through them even when it holds no
// other invalid value (TypedPrecheck).
func (d *decoder) name(key string, v reflect.Value) error {
	tok, err := d.dec.Token()
	if err != nil {
		return syntaxErr(err)
	}
	if tok == nil && !d.nullName {
		d.nullName = true
		d.invalid = append(d.invalid, memberFault{d.member,
			NewValidationException("ExpressionAttributeNames contains invalid value: Empty attribute name for key " + key), nil})
	}
	return d.token(tok, v)
}

func (d *decoder) key() (string, error) {
	tok, err := d.dec.Token()
	if err != nil {
		return "", syntaxErr(err)
	}
	k, ok := tok.(string)
	if !ok {
		return "", NewSerializationException("")
	}
	return k, nil
}

func (d *decoder) array(v reflect.Value) error {
	if v.Kind() != reflect.Slice || v.Type().Elem().Kind() == reflect.Uint8 && !usesRaw(v.Type().Elem()) {
		return NewSerializationException("Start of list found where not expected")
	}
	et := v.Type().Elem()
	out := reflect.MakeSlice(v.Type(), 0, 4)
	for d.dec.More() {
		ev := reflect.New(et).Elem()
		if err := d.value(ev); err != nil {
			return err
		}
		out = reflect.Append(out, ev)
	}
	if _, err := d.dec.Token(); err != nil { // ']'
		return syntaxErr(err)
	}
	v.Set(out)
	return nil
}

func setString(s string, v reflect.Value) error {
	switch {
	case v.Type() == numberType:
		return mismatch("STRING_VALUE", v.Type())
	case v.Kind() == reflect.String:
		v.SetString(s)
		return nil
	case v.Kind() == reflect.Bool:
		b, ok := stringBools[strings.ToLower(s)]
		if !ok {
			return NewSerializationException("Unexpected token received from parser")
		}
		v.SetBool(b)
		return nil
	case v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8:
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			if len(s)%4 != 0 {
				return NewSerializationException(fmt.Sprintf("Base64 encoded length is expected a multiple of 4 bytes but found: %d", len(s)))
			}
			return NewSerializationException("Invalid Base64 character")
		}
		v.SetBytes(b)
		return nil
	}
	return mismatch("STRING_VALUE", v.Type())
}

func setNumber(n json.Number, v reflect.Value) error {
	if v.Type() == numberType {
		v.SetString(string(n))
		return nil
	}
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i, ok := toInt(n)
		if !ok || v.OverflowInt(i) {
			return mismatch("NUMBER_VALUE", v.Type())
		}
		v.SetInt(i)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		i, ok := toInt(n)
		if !ok || i < 0 || v.OverflowUint(uint64(i)) {
			return mismatch("NUMBER_VALUE", v.Type())
		}
		v.SetUint(uint64(i))
		return nil
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(string(n), 64)
		if err != nil || v.OverflowFloat(f) {
			return mismatch("NUMBER_VALUE", v.Type())
		}
		v.SetFloat(f)
		return nil
	}
	return mismatch("NUMBER_VALUE", v.Type())
}

// toInt parses n, truncating a fractional part toward zero.
func toInt(n json.Number) (int64, bool) {
	if i, err := strconv.ParseInt(string(n), 10, 64); err == nil {
		return i, true
	}
	f, _, err := big.ParseFloat(string(n), 10, 128, big.ToZero)
	if err != nil {
		return 0, false
	}
	i, acc := f.Int64()
	if (acc != big.Exact && (i == math.MaxInt64 || i == math.MinInt64)) || f.IsInf() {
		return 0, false
	}
	return i, true
}

// mismatch builds the coral style message "NUMBER_VALUE cannot be converted
// to String".
func mismatch(jsonKind string, t reflect.Type) error {
	return NewSerializationException(jsonKind + " cannot be converted to " + typeLabel(t))
}

func typeLabel(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == numberType {
		return "BigDecimal"
	}
	switch t.Kind() {
	case reflect.String:
		return "String"
	case reflect.Bool:
		return "Boolean"
	case reflect.Int64, reflect.Uint64:
		return "Long"
	case reflect.Int, reflect.Uint, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return "Integer"
	case reflect.Float32:
		return "Float"
	case reflect.Float64:
		return "Double"
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "Blob"
		}
		return "List"
	case reflect.Map:
		return "Map"
	case reflect.Struct:
		return "Structure"
	}
	return t.String()
}

var fieldCache sync.Map // reflect.Type -> map[string][]int

// structFields maps exact JSON member names to field indexes: the name from
// the json tag, or the Go field name. Fields tagged "-" and unexported
// fields are skipped; embedded structs (not pointers) are flattened.
func structFields(t reflect.Type) map[string][]int {
	if m, ok := fieldCache.Load(t); ok {
		return m.(map[string][]int)
	}
	m := map[string][]int{}
	collectFields(t, nil, m)
	fieldCache.Store(t, m)
	return m
}

func collectFields(t reflect.Type, prefix []int, m map[string][]int) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		idx := append(append([]int(nil), prefix...), i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct {
			collectFields(f.Type, idx, m)
			continue
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		if _, dup := m[name]; !dup || len(prefix) == 0 {
			m[name] = idx
		}
	}
}
