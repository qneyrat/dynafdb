package protocol

import (
	"encoding/json"
	"reflect"
)

// Peek reads some members of a request ahead of its handler (its tables, to
// route or to admit it) into v, a non-nil pointer. Member names match as in
// Unmarshal, exactly and the last of repeated ones, so that Peek and the
// handler see the same table: encoding/json takes "tablename" for TableName.
// A member that does not have the type of its field is left zero, for the
// handler to report.
func Peek(body []byte, v any) {
	peek(body, reflect.ValueOf(v).Elem())
}

func peek(raw json.RawMessage, v reflect.Value) {
	t := v.Type()
	switch {
	case usesRaw(t):
		_ = json.Unmarshal(raw, v.Addr().Interface())
	case t.Kind() == reflect.Pointer:
		if len(raw) > 0 && raw[0] != 'n' {
			p := reflect.New(t.Elem())
			peek(raw, p.Elem())
			v.Set(p)
		}
	case t.Kind() == reflect.Struct:
		var m map[string]json.RawMessage
		_ = json.Unmarshal(raw, &m)
		for name, idx := range structFields(t) {
			if member, ok := m[name]; ok {
				peek(member, v.FieldByIndex(idx))
			}
		}
	case t.Kind() == reflect.Map:
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) != nil || m == nil {
			return
		}
		v.Set(reflect.MakeMapWithSize(t, len(m)))
		for name, entry := range m {
			e := reflect.New(t.Elem()).Elem()
			peek(entry, e)
			v.SetMapIndex(reflect.ValueOf(name).Convert(t.Key()), e)
		}
	case t.Kind() == reflect.Slice && !isBytes(t):
		var l []json.RawMessage
		if json.Unmarshal(raw, &l) != nil || l == nil {
			return
		}
		v.Set(reflect.MakeSlice(t, len(l), len(l)))
		for i, entry := range l {
			peek(entry, v.Index(i))
		}
	default:
		if json.Unmarshal(raw, v.Addr().Interface()) != nil {
			v.SetZero()
		}
	}
}
