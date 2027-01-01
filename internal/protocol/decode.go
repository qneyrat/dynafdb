// Package protocol: strict, case-sensitive JSON decoding of request bodies.
package protocol

import (
	"bytes"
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
	parametersType  = reflect.TypeFor[[]types.AV]()
)

// Unmarshal decodes a request body into v, a non-nil pointer.
//
// Unlike encoding/json, member names match struct tags (or field names)
// exactly, as in DynamoDB where "tablename" is not "TableName". Unknown
// members are ignored, like DynamoDB does. A JSON null leaves the target at
// its zero value, so use pointer fields to tell an absent or null member
// from an empty one. "null" decodes as {}; data after the first value is
// ignored. An empty body is a SerializationException without a message. The
// last of repeated members counts, whole: what reads the body beside the
// handlers (Peek, encoding/json) sees the same one.
//
// Types are strict: a string is not accepted for a number, nor a number for a
// string. A number for an integer field is truncated, and held to the bounds
// of the field (the service reads {"Limit": 5.5} as 5 and 1e20 as the
// largest value). []byte reads Base64.
//
// # Two readers
//
// The service reads a body twice when it must. Its first reader puts it into
// typed members and stops at anything it cannot read that way: a member of
// another JSON type, a boolean sent as a string, a null entry in a map or a
// list, an attribute value that is not of exactly one type, a binary value
// that is not base64, or 128 JSON levels in the members it reads. An older
// reader then reads the whole body again, in the order it is written: it
// takes some of these (types.ParseBool, types.DecodeBase64Older), refuses the
// others with the SerializationException of the first one, and the request
// goes through the older checks (OlderChecks). A PartiQL parameter always has
// the older reader's base64. This model accounts for every answer measured by
// the ExtendDB suite (tests/test_request_nesting_depth.py,
// tests/test_binary_base64.py, tests/test_batch_operations.py,
// tests/test_request_member_order.py), which also give the texts
// (types.WrongJSONType).
//
// Types implementing json.Unmarshaler receive the raw member (those of
// package types through ReadBody, which names the reader); if they
// return an *Error it is passed through, a *types.Error becomes a
// ValidationException or a SerializationException according to its Code
// (message from ClientMessage), any other error becomes a
// SerializationException with that message. A ValidationException does not
// stop decoding: it is returned at the end unless a SerializationException
// comes later in the body; InvalidMember then gives the first one of each
// member. An invalid parameter of a PartiQL statement is no error here: it
// decodes as a types.Refused value, since it only fails its statement.
// interface{} targets use encoding/json with UseNumber.
//
// Errors are *Error values of type SerializationException.
func Unmarshal(body []byte, v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("protocol.Unmarshal: need a non-nil pointer, got %T", v)
	}
	if len(body) == 0 {
		return NewSerializationException("")
	}
	rv = rv.Elem()
	initial := reflect.New(rv.Type()).Elem()
	initial.Set(rv)
	d, err := decode(body, rv, false)
	if errors.Is(err, errNotJSON) {
		strict, ok := strictJSON(body)
		if !ok {
			return NewSerializationException("")
		}
		body = strict
		rv.Set(initial)
		d, err = decode(body, rv, false)
	}
	older := d.unread || err != nil
	if older {
		rv.Set(initial)
		if d, err = decode(body, rv, true); err != nil {
			if errors.Is(err, errNotJSON) { // past encoding/json's own depth
				return NewSerializationException("")
			}
			return err
		}
	}
	if len(d.invalid) == 0 {
		return nil
	}
	for _, f := range d.invalid {
		f.numberUnder()
	}
	if older {
		for _, f := range d.invalid {
			f.nameEntry()
		}
	}
	e := *d.invalid[0].err
	e.members, e.faults, e.older, e.body = d.invalid, d.faults, older, body
	return &e
}

func decode(body []byte, v reflect.Value, older bool) (*decoder, error) {
	d := &decoder{dec: json.NewDecoder(bytes.NewReader(body)), older: older}
	d.dec.UseNumber()
	return d, d.value(v, true)
}

// errNotJSON is a body encoding/json does not read.
var errNotJSON = errors.New("protocol: not JSON")

// olderDepth is the number of JSON levels from which the first reader gives
// up (ExtendDB suite, tests/test_item_operations.py). Members that the
// operation does not have do not count.
const olderDepth = 128

// jsonDepth is the deepest nesting of objects and arrays in a value that
// decoded.
func jsonDepth(raw []byte) int {
	depth, deepest := 0, 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '{', '[':
			depth++
			deepest = max(deepest, depth)
		case '}', ']':
			depth--
		case '"':
			for i++; i < len(raw) && raw[i] != '"'; i++ {
				if raw[i] == '\\' {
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
	// older is the reader (Unmarshal, "Two readers"); unread is set when the
	// first one meets something it does not read.
	older, unread bool
	null          bool // the last value read was null
	// parameters is set inside the Parameters of a PartiQL statement.
	parameters bool
	// invalid holds the first ValidationException that UnmarshalJSON
	// returned in each member of the request, in the body's order. Decoding
	// goes on, so that a SerializationException further in the body wins, as
	// in DynamoDB where the whole body is deserialized before attribute
	// values are validated.
	invalid []memberFault
	faults  int    // all of them, also those of repeated members
	member  string // member of the request being decoded
	// nullName is set by a null in the request's ExpressionAttributeNames.
	nullName bool
}

const maxDecodeDepth = 512

func usesRaw(t reflect.Type) bool {
	if t.Kind() == reflect.Interface {
		return true
	}
	if t.Implements(unmarshalerType) || reflect.PointerTo(t).Implements(unmarshalerType) {
		return true
	}
	return t.Kind() == reflect.Pointer && usesRaw(t.Elem())
}

// value decodes the next value into v. entry says it is an entry of a map or
// a list, not a member of a structure.
func (d *decoder) value(v reflect.Value, entry bool) error {
	if usesRaw(v.Type()) {
		var raw json.RawMessage
		if err := d.dec.Decode(&raw); err != nil {
			return errNotJSON
		}
		d.null = raw[0] == 'n'
		d.unread = d.unread || d.null && entry && d.depth > 0
		return d.rawInto(raw, v, entry)
	}
	tok, err := d.dec.Token()
	if err != nil {
		return errNotJSON
	}
	d.null = tok == nil
	d.unread = d.unread || d.null && entry && d.depth > 0
	return d.token(tok, v, entry)
}

// bodyReader is implemented by the values of package types.
type bodyReader interface {
	ReadBody(raw []byte, older bool) error
}

func (d *decoder) rawInto(raw json.RawMessage, v reflect.Value, entry bool) error {
	isNull := raw[0] == 'n'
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
			return errNotJSON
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
		return d.rawInto(raw, v.Elem(), entry)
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
	var err error
	av, _ := u.(*types.AV)
	parameter := d.parameters && av != nil
	if parameter && raw[0] == '{' {
		*av, err = types.ReadParameter(raw)
	} else if r, ok := u.(bodyReader); ok {
		if raw[0] != '{' && !isNull {
			return NewSerializationException(types.WrongJSONContainer(raw[0], entry))
		}
		err = r.ReadBody(raw, d.older)
	} else {
		err = u.UnmarshalJSON(raw)
	}
	if err == nil {
		return nil
	}
	e := unmarshalerError(err)
	if e.Name() != "ValidationException" {
		return e
	}
	f := memberFault{d.member, e, raw}
	// A value that deep is always at fault, for its nesting or something else.
	d.unread = d.unread || f.untyped() || d.depth+jsonDepth(raw) >= olderDepth
	if parameter {
		*av = types.Refused(e.Message)
		return nil
	}
	d.faults++
	if n := len(d.invalid); n == 0 || d.invalid[n-1].member != d.member {
		d.invalid = append(d.invalid, f)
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

func (d *decoder) token(tok json.Token, v reflect.Value, entry bool) error {
	if tok == nil {
		v.SetZero()
		return nil
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		return d.token(tok, v.Elem(), entry)
	}
	switch t := tok.(type) {
	case json.Delim:
		d.depth++
		defer func() { d.depth-- }()
		if d.depth > maxDecodeDepth {
			return NewSerializationException("Nesting depth exceeded")
		}
		if t == '{' {
			return d.object(v, entry)
		}
		return d.array(v, entry)
	case string:
		return d.setString(t, v, entry)
	case json.Number:
		return setNumber(t, v, entry)
	case bool:
		if v.Kind() != reflect.Bool {
			first := byte('f')
			if t {
				first = 't'
			}
			return mismatch(first, v.Type(), entry)
		}
		v.SetBool(t)
		return nil
	}
	return errNotJSON
}

func (d *decoder) object(v reflect.Value, entry bool) error {
	switch v.Kind() {
	case reflect.Struct:
		fields := structFields(v.Type())
		required := shapeOf(v.Type()).Required
		missing := required != ""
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
					return errNotJSON
				}
				continue
			}
			f := v.FieldByIndex(idx)
			f.SetZero() // a repeated member replaces the one before
			d.parameters = key == "Parameters" && f.Type() == parametersType
			d.null = false
			err = d.value(f, false)
			d.parameters = false
			if err != nil {
				return err
			}
			if key == required {
				missing = d.null
			}
		}
		d.unread = d.unread || missing
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return mismatch('{', v.Type(), entry)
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
				err = d.value(ev, true)
			}
			if err != nil {
				return err
			}
			v.SetMapIndex(reflect.ValueOf(key).Convert(v.Type().Key()), ev)
		}
	default:
		return mismatch('{', v.Type(), entry)
	}
	if _, err := d.dec.Token(); err != nil { // '}'
		return errNotJSON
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
		return errNotJSON
	}
	if tok == nil && !d.nullName {
		d.nullName, d.unread = true, true
		d.faults++
		d.invalid = append(d.invalid, memberFault{d.member,
			NewValidationException("ExpressionAttributeNames contains invalid value: Empty attribute name for key " + key), nil})
	}
	return d.token(tok, v, true)
}

func (d *decoder) key() (string, error) {
	tok, err := d.dec.Token()
	if err != nil {
		return "", errNotJSON
	}
	k, ok := tok.(string)
	if !ok {
		return "", errNotJSON
	}
	return k, nil
}

func (d *decoder) array(v reflect.Value, entry bool) error {
	if v.Kind() == reflect.Struct && !d.older && positional(v.Type()) {
		return d.emptyStructure(v)
	}
	if v.Kind() != reflect.Slice || isBytes(v.Type()) {
		return mismatch('[', v.Type(), entry)
	}
	et := v.Type().Elem()
	out := reflect.MakeSlice(v.Type(), 0, 4)
	for d.dec.More() {
		ev := reflect.New(et).Elem()
		if err := d.value(ev, true); err != nil {
			return err
		}
		out = reflect.Append(out, ev)
	}
	if _, err := d.dec.Token(); err != nil { // ']'
		return errNotJSON
	}
	v.Set(out)
	return nil
}

// emptyStructure reads an array where a structure goes: nulls, no more than
// the structure has members, are a structure without members.
func (d *decoder) emptyStructure(v reflect.Value) error {
	for n := 0; d.dec.More(); n++ {
		tok, err := d.dec.Token()
		switch {
		case err != nil:
			return errNotJSON
		case tok != nil || n == v.NumField():
			return mismatch('[', v.Type(), true)
		}
	}
	if _, err := d.dec.Token(); err != nil { // ']'
		return errNotJSON
	}
	v.SetZero()
	return nil
}

func isBytes(t reflect.Type) bool {
	return t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 && !usesRaw(t.Elem())
}

func (d *decoder) setString(s string, v reflect.Value, entry bool) error {
	switch {
	case v.Type() == numberType:
	case v.Kind() == reflect.String:
		v.SetString(s)
		return nil
	case v.Kind() == reflect.Bool:
		b, ok := types.ParseBool(s)
		if !ok {
			return NewSerializationException(types.MsgUnexpectedToken)
		}
		d.unread = true
		v.SetBool(b)
		return nil
	case isBytes(v.Type()):
		b, ok := types.DecodeBase64(s)
		if !ok || d.older {
			var err error
			if b, err = types.DecodeBase64Older(s); err != nil {
				return unmarshalerError(err)
			}
			d.unread = d.unread || !ok
		}
		v.SetBytes(b)
		return nil
	}
	return mismatch('"', v.Type(), entry)
}

func setNumber(n json.Number, v reflect.Value, entry bool) error {
	if v.Type() == numberType {
		v.SetString(string(n))
		return nil
	}
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i := toInt(n)
		if bits := v.Type().Bits(); bits < 64 {
			i = max(min(i, 1<<(bits-1)-1), -1<<(bits-1))
		}
		v.SetInt(i)
		return nil
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(string(n), 64)
		if err != nil || v.OverflowFloat(f) {
			return mismatch('0', v.Type(), entry)
		}
		v.SetFloat(f)
		return nil
	}
	return mismatch('0', v.Type(), entry)
}

// toInt parses n, truncating a fractional part toward zero and holding it to
// the bounds of an int64.
func toInt(n json.Number) int64 {
	if i, err := strconv.ParseInt(string(n), 10, 64); err == nil {
		return i
	}
	// A number too large for big.Float parses to an infinity, whose Int64 is
	// a bound too.
	f, _, err := big.ParseFloat(string(n), 10, 128, big.ToZero)
	if err != nil && f == nil { // an exponent out of bounds of its own
		switch {
		case strings.Contains(string(n), "e-") || strings.Contains(string(n), "E-"):
			return 0
		case n[0] == '-':
			return math.MinInt64
		}
		return math.MaxInt64
	}
	i, _ := f.Int64()
	return i
}

// mismatch is the SerializationException of a JSON value, given by its first
// byte, that a member of type t cannot take.
func mismatch(first byte, t reflect.Type, entry bool) error {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	want := ""
	switch {
	case t == numberType:
		want = "BigDecimal"
	case isBytes(t):
	case t.Kind() == reflect.String:
		want = "String"
	case t.Kind() == reflect.Bool:
		want = "Boolean"
	case t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64:
		want = "Double"
	case t.Kind() >= reflect.Int && t.Kind() <= reflect.Uint64:
		want = "Integer" // for a long too
	default:
		return NewSerializationException(types.WrongJSONContainer(first, entry))
	}
	return NewSerializationException(types.WrongJSONType(first, want))
}

// MemberKeys returns the keys of a map member of the request that Unmarshal
// refused with err, in the order the body gives them (nil when unknown).
func MemberKeys(err error, member string) []string {
	e, ok := AsError(err)
	if !ok {
		return nil
	}
	return BodyKeys(e.body, member)
}

// BodyKeys is MemberKeys for a body that decoded. A repeated member counts for
// the last one, a repeated key for its first place.
func BodyKeys(body []byte, member string) []string {
	dec := json.NewDecoder(bytes.NewReader(body))
	open := func() bool {
		tok, err := dec.Token()
		return err == nil && tok == json.Delim('{')
	}
	if !open() {
		return nil
	}
	var keys []string
	var skip json.RawMessage
	for dec.More() {
		name, err := dec.Token()
		if err != nil {
			return nil
		}
		if name != member {
			if dec.Decode(&skip) != nil {
				return nil
			}
			continue
		}
		if !open() {
			return nil
		}
		keys = nil
		seen := map[string]bool{}
		for dec.More() {
			tok, err := dec.Token()
			k, ok := tok.(string)
			if err != nil || !ok || dec.Decode(&skip) != nil {
				return nil
			}
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
		if _, err := dec.Token(); err != nil {
			return nil
		}
	}
	return keys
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
