// Package protocol tests: TypedPrecheck lets an earlier check of the request
// win over an invalid attribute value (testdata/local_av_precedence.json).
// Local looks the table and the index up before the value, the service after
// (testdata/service/local_av_precedence).
package protocol

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/servicetest"
	"github.com/qneyrat/dynafdb/internal/types"
)

// fakePre does some of the checks that come before attribute values, reading
// the TableName and ReturnValues members by reflection.
func fakePre(in any) error {
	v := reflect.ValueOf(in).Elem()
	str := func(name string) *string {
		f := v.FieldByName(name)
		if !f.IsValid() || f.IsNil() {
			return nil
		}
		s := f.Elem().String()
		return &s
	}
	name := str("TableName")
	switch {
	case name == nil:
		return NewValidationException("Value null at 'tableName' failed to satisfy constraint: Member must not be null")
	case len(*name) < 3:
		return NewValidationException("Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'")
	}
	if rv := str("ReturnValues"); rv != nil && *rv == "BOGUS" {
		return NewValidationException("Return values set to invalid value")
	}
	return nil
}

// fakeFn is the part of the handlers that the null/absent cases reach.
func fakeFn(op string, in any) error {
	v := reflect.ValueOf(in).Elem()
	switch op {
	case "PutItem":
		if v.FieldByName("Item").IsNil() {
			return NewValidationException("Item to put in PutItem cannot be null")
		}
	case "GetItem":
		if v.FieldByName("Key").IsNil() {
			return NewValidationException("Cannot have null key for GetItem, DeleteItem, or UpdateItem")
		}
	}
	return nil
}

// unmarshalParameters is Unmarshal, then the refusal of the first invalid
// parameter of an ExecuteStatement, which package partiql/exec answers.
func unmarshalParameters(body []byte, in any) error {
	if err := Unmarshal(body, in); err != nil {
		return err
	}
	if st, ok := in.(*api.ExecuteStatementInput); ok {
		for _, v := range st.Parameters {
			if v.Kind == types.KindRefused {
				return NewValidationException(v.S)
			}
		}
	}
	return nil
}

func TestTypedPrecheckPrecedence(t *testing.T) {
	raw, err := os.ReadFile("testdata/local_av_precedence.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []struct {
			Name   string `json:"name"`
			Target string `json:"target"`
			Body   string `json:"body"`
			Local  struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"local"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	singleTable := map[string]bool{"PutItem": true, "GetItem": true, "UpdateItem": true, "DeleteItem": true, "Query": true, "Scan": true}
	service := servicetest.Load(t, "local_av_precedence")
	s := NewServer(Config{Logger: quietLogger()})
	for _, op := range api.Operations() {
		if op.Service != api.ServiceDynamoDB {
			continue
		}
		op := op
		var h Handler
		decodeOnly := func(ctx context.Context, req *Request) (any, error) {
			in := op.NewInput()
			if err := unmarshalParameters(req.Body, in); err != nil {
				return nil, err
			}
			return nil, fakeFn(op.Name, in)
		}
		h = decodeOnly
		if singleTable[op.Name] {
			// The generic equivalent of TypedPrecheck[api.XxxInput, ...].
			h = func(ctx context.Context, req *Request) (any, error) {
				in := op.NewInput()
				if err := Unmarshal(req.Body, in); err != nil {
					if IsError(err, "ValidationException") {
						if perr := fakePre(in); perr != nil {
							return nil, perr
						}
					}
					return nil, err
				}
				if err := fakePre(in); err != nil {
					return nil, err
				}
				return nil, fakeFn(op.Name, in)
			}
		}
		s.Register(op.Target(), h)
	}
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", strings.NewReader(c.Body))
			r.Header.Set("Content-Type", ContentTypeAmzJSON)
			r.Header.Set("X-Amz-Target", c.Target)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			var body map[string]any
			_ = json.Unmarshal(w.Body.Bytes(), &body)
			typ, _ := body["__type"].(string)
			typ = typ[strings.LastIndexByte(typ, '#')+1:]
			msg, _ := body["message"].(string)
			if diff, _ := service.Check(c.Name, servicetest.Answer{Type: c.Local.Type, Message: c.Local.Message}, servicetest.Answer{Type: typ, Message: msg}); diff != "" {
				t.Error(diff)
			}
		})
	}
}

func TestTypedPrecheck(t *testing.T) {
	type in struct {
		TableName *string
		Item      json.RawMessage
		Bad       *badValue
	}
	calls := 0
	h := TypedPrecheck(func(x *in, invalid error) error {
		calls++
		if x.TableName == nil || *x.TableName != "ok" {
			return NewResourceNotFoundException("")
		}
		return invalid
	}, func(context.Context, *in) (any, error) { return "fn", nil })
	for _, c := range []struct{ body, want string }{
		{`{"Bad":1,"TableName":"nope"}`, "ResourceNotFoundException"},
		{`{"Bad":1,"TableName":"ok"}`, "ValidationException"},
		{`{"Bad":1,"TableName":"ok","Item":[}`, "SerializationException"},
		{`{"TableName":"nope"}`, ""},
	} {
		out, err := h(context.Background(), &Request{Body: []byte(c.body)})
		got := ""
		if e, ok := AsError(err); ok {
			got = e.Name()
		}
		if got != c.want || (c.want == "" && out != "fn") {
			t.Errorf("%s: got %q %v, want %q", c.body, got, out, c.want)
		}
	}
	if calls != 2 {
		t.Errorf("pre called %d times, want 2 (only on a deferred ValidationException)", calls)
	}
}

// badValue always fails validation, like an invalid types.AV.
type badValue struct{}

func (*badValue) UnmarshalJSON([]byte) error { return NewValidationException("bad value") }
