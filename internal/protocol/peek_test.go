package protocol

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
)

type peeked struct {
	TableName     *string
	TransactItems []map[string]struct{ TableName string }
	Nested        *struct{ Enabled *bool }
	Limit         int
}

func TestPeek(t *testing.T) {
	var p peeked
	Peek([]byte(` {"tablename":"x","TableName":"a","TableName":"b","tableName":"y",
		"TransactItems":[{"Put":{"TableName":"p","tablename":"q"}},{"Get":{"TableName":1}},null],
		"Nested":{"Enabled":true,"enabled":false},"Limit":"no"}`), &p)
	if p.TableName == nil || *p.TableName != "b" {
		t.Errorf("TableName %v, want b", p.TableName)
	}
	if len(p.TransactItems) != 3 || p.TransactItems[0]["Put"].TableName != "p" || p.TransactItems[1]["Get"].TableName != "" {
		t.Errorf("TransactItems %+v", p.TransactItems)
	}
	if p.Nested == nil || p.Nested.Enabled == nil || !*p.Nested.Enabled || p.Limit != 0 {
		t.Errorf("Nested %+v, Limit %d", p.Nested, p.Limit)
	}
	p = peeked{}
	Peek([]byte(`{"TableName":null,"TransactItems":{},"Nested":3}`), &p)
	if p.TableName != nil || p.TransactItems != nil {
		t.Errorf("%+v, want nothing", p)
	}
}

// What reads a body ahead of the handlers keeps the last of repeated members
// (TestPeek, encoding/json): Unmarshal must not merge them.
func TestUnmarshalRepeatedMember(t *testing.T) {
	var in struct {
		Item  struct{ A, B string }
		Items map[string]string
		P     *struct{ A, B string }
	}
	body := `{"Item":{"A":"1"},"Item":{"B":"2"},"Items":{"a":"1"},"Items":{"b":"2"},"P":{"A":"1"},"P":{"B":"2"}}`
	if err := Unmarshal([]byte(body), &in); err != nil {
		t.Fatal(err)
	}
	if in.Item.A != "" || in.Item.B != "2" || len(in.Items) != 1 || in.Items["b"] != "2" || in.P.A != "" || in.P.B != "2" {
		t.Errorf("%+v, want the last of each member", in)
	}
}

// A handler, and what wraps it, gets JSON whatever the looser grammar the
// service reads (CheckSyntax).
func TestServerStrictBody(t *testing.T) {
	var got string
	s := NewServer(Config{Logger: quietLogger()})
	s.Register("DynamoDB_20120810.ListTables", func(_ context.Context, req *Request) (any, error) {
		got = string(req.Body)
		return nil, nil
	})
	for in, want := range map[string]string{
		"":                             "",
		`{"Limit": 5}`:                 `{"Limit": 5}`,
		"{\x0b\"TableName\":\"t\"}":    `{"TableName":"t"}`,
		`{"TableName":"t","Limit":01}`: `{"TableName":"t","Limit":1}`,
		`{"TableName":"t"} trailing`:   `{"TableName":"t"}`,
	} {
		r := httptest.NewRequest("POST", "/", strings.NewReader(in))
		r.Header.Set("Content-Type", ContentTypeAmzJSON)
		r.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 200 || got != want {
			t.Errorf("%q: status %d, body %q, want %q", in, w.Code, got, want)
		}
	}
}
