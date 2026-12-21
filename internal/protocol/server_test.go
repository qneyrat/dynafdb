// Package protocol tests: request pipeline (errors, panics, limits,
// metrics, request IDs).
package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
)

type recMetrics struct {
	mu  sync.Mutex
	got []RequestMetrics
}

func (m *recMetrics) ObserveRequest(r RequestMetrics) {
	m.mu.Lock()
	m.got = append(m.got, r)
	m.mu.Unlock()
}

func (m *recMetrics) last() RequestMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.got[len(m.got)-1]
}

func post(t *testing.T, s http.Handler, target, body string) (*http.Response, []byte) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8000/", strings.NewReader(body))
	r.Header.Set("Content-Type", ContentTypeAmzJSON)
	if target != "" {
		r.Header.Set("X-Amz-Target", target)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	res := w.Result()
	b, _ := io.ReadAll(res.Body)
	if crc := res.Header.Get("x-amz-crc32"); crc != "" && crc != strconv.FormatUint(uint64(crc32.ChecksumIEEE(b)), 10) {
		t.Errorf("crc32 %s does not match body", crc)
	}
	return res, b
}

func errorBody(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("not JSON: %s", b)
	}
	return m
}

type listTablesIn struct {
	Limit                   *int    `json:"Limit"`
	ExclusiveStartTableName *string `json:"ExclusiveStartTableName"`
}

type listTablesOut struct {
	TableNames []string `json:"TableNames"`
}

func TestPipeline(t *testing.T) {
	var logs bytes.Buffer
	m := &recMetrics{}
	s := NewServer(Config{Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})), Metrics: m})
	s.Register("DynamoDB_20120810.ListTables", Typed(func(ctx context.Context, in *listTablesIn) (*listTablesOut, error) {
		req, ok := RequestFromContext(ctx)
		if !ok || req.Operation != "ListTables" || req.Authenticated {
			return nil, errors.New("bad request context")
		}
		if in.Limit != nil && *in.Limit < 1 {
			return nil, NewValidationException("1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1")
		}
		return &listTablesOut{TableNames: []string{"a<b>&c"}}, nil
	}))
	s.Register("DynamoDB_20120810.DescribeTable", func(context.Context, *Request) (any, error) {
		return nil, NewResourceNotFoundException("Requested resource not found: Table: x not found")
	})
	s.Register("DynamoDB_20120810.PutItem", func(context.Context, *Request) (any, error) {
		panic("boom")
	})
	s.Register("DynamoDB_20120810.GetItem", func(context.Context, *Request) (any, error) {
		return nil, errors.New("fdb: transaction too old")
	})
	s.Register("DynamoDB_20120810.DeleteItem", func(context.Context, *Request) (any, error) {
		return (*listTablesOut)(nil), nil
	})
	s.Register("DynamoDBStreams_20120810.ListStreams", func(context.Context, *Request) (any, error) {
		return json.RawMessage(`{"Streams":[]}`), nil
	})

	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

	res, b := post(t, s, "DynamoDB_20120810.ListTables", `{"Limit":3}`)
	if res.StatusCode != 200 || string(b) != `{"TableNames":["a<b>&c"]}` || res.Header.Get("Content-Type") != ContentTypeAmzJSON {
		t.Errorf("ListTables: %d %s %v", res.StatusCode, b, res.Header)
	}
	if !uuid.MatchString(res.Header.Get("x-amzn-RequestId")) {
		t.Errorf("request id %q", res.Header.Get("x-amzn-RequestId"))
	}
	if l := m.last(); l.Operation != "ListTables" || l.Service != ServiceDynamoDB || l.Status != 200 || l.ErrorType != "" || l.ResponseBytes != len(b) || l.RequestBytes != 11 {
		t.Errorf("metrics %+v", l)
	}

	res, b = post(t, s, "DynamoDB_20120810.ListTables", `{"Limit":0}`)
	if e := errorBody(t, b); res.StatusCode != 400 || e["__type"] != "com.amazon.coral.validate#ValidationException" || !strings.HasPrefix(e["message"].(string), "1 validation error") {
		t.Errorf("validation: %d %s", res.StatusCode, b)
	}
	if l := m.last(); l.ErrorType != "ValidationException" || l.Status != 400 {
		t.Errorf("metrics %+v", l)
	}

	res, b = post(t, s, "DynamoDB_20120810.ListTables", `{"Limit":"3"}`)
	if e := errorBody(t, b); res.StatusCode != 400 || e["__type"] != "com.amazon.coral.service#SerializationException" || e["message"] != "STRING_VALUE cannot be converted to Integer" {
		t.Errorf("serialization: %d %s", res.StatusCode, b)
	}

	res, b = post(t, s, "DynamoDB_20120810.DescribeTable", `{}`)
	if e := errorBody(t, b); res.StatusCode != 400 || e["__type"] != "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException" {
		t.Errorf("rnf: %d %s", res.StatusCode, b)
	}

	res, b = post(t, s, "DynamoDB_20120810.PutItem", `{}`)
	if e := errorBody(t, b); res.StatusCode != 500 || e["__type"] != "com.amazonaws.dynamodb.v20120810#InternalServerError" || e["message"] != "Internal server error" {
		t.Errorf("panic: %d %s", res.StatusCode, b)
	}
	if !strings.Contains(logs.String(), "panic serving request") || !strings.Contains(logs.String(), "boom") {
		t.Errorf("panic not logged: %s", logs.String())
	}

	res, b = post(t, s, "DynamoDB_20120810.GetItem", `{}`)
	if e := errorBody(t, b); res.StatusCode != 500 || e["__type"] != "com.amazonaws.dynamodb.v20120810#InternalServerError" {
		t.Errorf("plain error: %d %s", res.StatusCode, b)
	}
	if !strings.Contains(logs.String(), "transaction too old") {
		t.Errorf("internal error not logged")
	}
	if strings.Contains(string(b), "transaction too old") {
		t.Errorf("internal detail leaked: %s", b)
	}

	if res, b = post(t, s, "DynamoDB_20120810.DeleteItem", `{}`); res.StatusCode != 200 || string(b) != `{}` {
		t.Errorf("nil result: %d %s", res.StatusCode, b)
	}
	if res, b = post(t, s, "DynamoDBStreams_20120810.ListStreams", `{}`); res.StatusCode != 200 || string(b) != `{"Streams":[]}` {
		t.Errorf("raw result: %d %s", res.StatusCode, b)
	}
	if l := m.last(); l.Service != ServiceStreams {
		t.Errorf("metrics %+v", l)
	}

	res, b = post(t, s, "DynamoDB_20120810.Nope", `{}`)
	if res.StatusCode != 400 || string(b) != `{"__type":"com.amazon.coral.service#UnknownOperationException"}` {
		t.Errorf("unknown op: %d %s", res.StatusCode, b)
	}
	if l := m.last(); l.Operation != "" || l.ErrorType != "UnknownOperationException" {
		t.Errorf("metrics %+v", l)
	}

	// application/json is echoed back.
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	r.Header.Set("X-Amz-Target", "DynamoDB_20120810.DescribeTable")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if ct := w.Result().Header.Get("Content-Type"); ct != ContentTypeJSON {
		t.Errorf("content type %q", ct)
	}
}

func TestBodyLimit(t *testing.T) {
	s := NewServer(Config{Logger: quietLogger()})
	s.Register("DynamoDB_20120810.ListTables", func(_ context.Context, r *Request) (any, error) {
		return map[string]int{"n": len(r.Body)}, nil
	})
	mk := func(n int) string { return `{"X":"` + strings.Repeat("a", n-8) + `"}` }
	if res, b := post(t, s, "DynamoDB_20120810.ListTables", mk(DefaultMaxBodyBytes)); res.StatusCode != 200 || string(b) != `{"n":16777216}` {
		t.Errorf("16 MiB: %d %s", res.StatusCode, b)
	}
	res, b := post(t, s, "DynamoDB_20120810.ListTables", mk(DefaultMaxBodyBytes+1))
	if res.StatusCode != 413 || len(b) != 0 {
		t.Errorf("16 MiB + 1: %d %s", res.StatusCode, b)
	}
	// Without Content-Length (chunked), the limit still holds.
	r := httptest.NewRequest(http.MethodPost, "/", io.MultiReader(strings.NewReader(mk(DefaultMaxBodyBytes+1))))
	r.ContentLength = -1
	r.Header.Set("Content-Type", ContentTypeAmzJSON)
	r.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code != 413 {
		t.Errorf("chunked: %d", w.Code)
	}
}

func TestRegisterPanics(t *testing.T) {
	s := NewServer(Config{})
	h := func(context.Context, *Request) (any, error) { return nil, nil }
	s.Register("DynamoDB_20120810.ListTables", h)
	for _, c := range []struct {
		target string
		h      Handler
	}{{"DynamoDB_20120810.ListTables", h}, {"ListTables", h}, {"DynamoDB_20120810.", h}, {"DynamoDB_20120810.X", nil}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Register(%q) did not panic", c.target)
				}
			}()
			s.Register(c.target, c.h)
		}()
	}
	if got := s.Targets(); len(got) != 1 || got[0] != "DynamoDB_20120810.ListTables" {
		t.Errorf("Targets() = %v", got)
	}
}

func TestErrorJSON(t *testing.T) {
	e := NewTransactionCanceledException([]CancellationReason{{Code: "None"}, {Code: "ConditionalCheckFailed", Message: "The conditional request failed", Item: json.RawMessage(`{"pk":{"S":"a"}}`)}})
	b, _ := json.Marshal(e)
	want := `{"__type":"com.amazonaws.dynamodb.v20120810#TransactionCanceledException","Message":"Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed]","CancellationReasons":[{"Code":"None"},{"Item":{"pk":{"S":"a"}},"Code":"ConditionalCheckFailed","Message":"The conditional request failed"}]}`
	if string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
	if e.Error() != "TransactionCanceledException: "+e.Message {
		t.Errorf("Error() = %q", e.Error())
	}
	w := NewProvisionedThroughputExceededException("").With("ThrottlingReasons", []map[string]string{{"reason": "TableReadProvisionedThroughputExceeded"}})
	b, _ = json.Marshal(w)
	if !strings.Contains(string(b), `"ThrottlingReasons":[{"reason":"TableReadProvisionedThroughputExceeded"}]`) || !strings.Contains(string(b), `"message":"The level`) {
		t.Errorf("With: %s", b)
	}
	if !IsError(errors.Join(errors.New("ctx"), w), "ProvisionedThroughputExceededException") {
		t.Error("IsError through a chain")
	}
	if NewInternalServerError("").Status != 500 || NewServiceUnavailable("").Status != 503 || NewInternalFailure("").Status != 500 {
		t.Error("5xx statuses")
	}
}
