// This file holds Unmarshal, the case-sensitive JSON decoder for request and
// response bodies.

package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"sync"
)

// Unmarshal decodes a JSON body into v (a pointer to one of the structs of
// this package) like json.Unmarshal, with one difference: member names match
// struct fields case-sensitively, as DynamoDB does. encoding/json matches them
// case-insensitively, so {"tablename":"t"} would fill TableName, whereas
// DynamoDB Local treats it as an unknown member and answers "Value null at
// 'tableName' failed to satisfy constraint: Member must not be null" (see
// testdata/oracle_decode.json).
//
// It is meant for tests and fixtures: its errors are not wire errors. The HTTP
// layer decodes requests with protocol.Unmarshal instead (see doc.go).
//
// Unknown members are ignored, as DynamoDB does. Attribute values (types.AV)
// and Timestamp values are handed to their own UnmarshalJSON unchanged.
//
// When every member name matches exactly, the body is decoded once more by
// json.Unmarshal after a first scan; otherwise the mismatching members are
// dropped and the remaining document is re-encoded before decoding.
func Unmarshal(data []byte, v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errors.New("api: Unmarshal needs a non-nil pointer")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("api: invalid character after top-level value")
	}
	if !prune(doc, rv.Type()) {
		return json.Unmarshal(data, v)
	}
	clean, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return json.Unmarshal(clean, v)
}

var (
	jsonUnmarshalerT = reflect.TypeFor[json.Unmarshaler]()
	fieldTypes       sync.Map // reflect.Type -> map[string]reflect.Type
)

// fieldsOf returns the JSON member names of struct type t and their types.
func fieldsOf(t reflect.Type) map[string]reflect.Type {
	if m, ok := fieldTypes.Load(t); ok {
		return m.(map[string]reflect.Type)
	}
	m := map[string]reflect.Type{}
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(sf.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			name = sf.Name
		}
		m[name] = sf.Type
	}
	fieldTypes.Store(t, m)
	return m
}

// prune removes, in place, the object members of doc whose name is not exactly
// the JSON name of a field of t, recursively. It reports whether it removed any.
func prune(doc any, t reflect.Type) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if reflect.PointerTo(t).Implements(jsonUnmarshalerT) {
		return false // types.AV, Timestamp: their own decoder
	}
	changed := false
	switch t.Kind() {
	case reflect.Struct:
		obj, ok := doc.(map[string]any)
		if !ok {
			return false
		}
		fields := fieldsOf(t)
		for k, val := range obj {
			ft, ok := fields[k]
			if !ok {
				delete(obj, k)
				changed = true
				continue
			}
			if prune(val, ft) {
				changed = true
			}
		}
	case reflect.Map:
		if obj, ok := doc.(map[string]any); ok {
			for _, val := range obj {
				if prune(val, t.Elem()) {
					changed = true
				}
			}
		}
	case reflect.Slice:
		if arr, ok := doc.([]any); ok {
			for _, val := range arr {
				if prune(val, t.Elem()) {
					changed = true
				}
			}
		}
	}
	return changed
}
