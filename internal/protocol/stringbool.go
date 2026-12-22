package protocol

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
)

// Boolean members that DynamoDB also reads from a JSON string, the way
// Java's Boolean.parseBoolean does: "true" in any case is true, any other
// string false. Amazon DynamoDB's CreateTable reads SSESpecification.Enabled
// "TRUE" as true and "no" as false (ExtendDB suite,
// tests/test_table_enum_members.py; DynamoDB Local accepts any string
// there), while ConsistentRead "x" is a SerializationException: the rule is
// per member, registered with RegisterStringBool.
var stringBools sync.Map // stringBoolKey -> true

type stringBoolKey struct {
	t      reflect.Type
	member string
}

// RegisterStringBool lets member (its JSON name) of struct type t, a bool or
// *bool, be decoded from a JSON string as well. Call it from an init
// function, before serving.
func RegisterStringBool(t reflect.Type, member string) {
	stringBools.Store(stringBoolKey{t, member}, true)
}

func stringBool(t reflect.Type, member string) bool {
	_, ok := stringBools.Load(stringBoolKey{t, member})
	return ok
}

// lenientBool decodes the next value into v (bool or *bool), accepting a
// JSON string.
func (d *decoder) lenientBool(v reflect.Value) error {
	var raw json.RawMessage
	if err := d.dec.Decode(&raw); err != nil {
		return syntaxErr(err)
	}
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return syntaxErr(err)
		}
		b := strings.EqualFold(s, "true")
		if v.Kind() == reflect.Pointer {
			v.Set(reflect.New(v.Type().Elem()))
			v = v.Elem()
		}
		v.SetBool(b)
		return nil
	}
	sub := decoder{dec: json.NewDecoder(bytes.NewReader(raw)), depth: d.depth}
	sub.dec.UseNumber()
	if err := sub.value(v); err != nil {
		return err
	}
	if sub.invalid != nil && d.invalid == nil {
		d.invalid = sub.invalid
	}
	return nil
}
