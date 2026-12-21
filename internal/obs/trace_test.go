package obs_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/obs/otlp"
)

type span struct {
	TraceID, SpanID, ParentSpanID, Name string
	Kind                                int
	Attributes                          []struct {
		Key   string
		Value map[string]any
	}
	Events []struct{ Name string }
	Status struct {
		Code    int
		Message string
	}
}

func (s span) attr(k string) any {
	for _, a := range s.Attributes {
		if a.Key == k {
			for _, v := range a.Value {
				return v
			}
		}
	}
	return nil
}

type fakeCollector struct {
	mu    sync.Mutex
	spans []span
}

func (c *fakeCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	var req struct {
		ResourceSpans []struct {
			ScopeSpans []struct{ Spans []span }
		}
	}
	if err := json.Unmarshal(b, &req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	c.mu.Lock()
	for _, rs := range req.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			c.spans = append(c.spans, ss.Spans...)
		}
	}
	c.mu.Unlock()
}

// TestTracing: one server span per request, parented to the client's
// traceparent, with child spans for the FDB loops and their retries.
func TestTracing(t *testing.T) {
	col := &fakeCollector{}
	cs := httptest.NewServer(col)
	defer cs.Close()
	tr, err := otlp.New(otlp.Config{Endpoint: cs.URL, Interval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, envOpts{tracer: tr})
	createTable(e, "obs_tr", "")
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.ConflictNext(1)
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	e.must("PutItem", `{"TableName":"obs_tr","Item":{"pk":{"S":"a"},"n":{"N":"1"}}}`)
	st, _ := e.call("UpdateItem", `{"TableName":"obs_tr","Key":{"pk":{"S":"a"}},"UpdateExpression":"ADD n :one","ConditionExpression":"n = :zero",
		"ExpressionAttributeValues":{":one":{"N":"1"},":zero":{"N":"0"}}}`, "traceparent", parent)
	if st != 400 {
		t.Fatalf("conditional update: %d", st)
	}
	tr.Flush()
	col.mu.Lock()
	spans := append([]span(nil), col.spans...)
	col.mu.Unlock()

	byID := map[string]span{}
	var put, upd span
	for _, s := range spans {
		byID[s.SpanID] = s
		switch s.Name {
		case "DynamoDB.PutItem":
			put = s
		case "DynamoDB.UpdateItem":
			upd = s
		}
	}
	if put.SpanID == "" || upd.SpanID == "" {
		t.Fatalf("spans: %+v", spans)
	}
	if upd.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || upd.ParentSpanID != "00f067aa0ba902b7" || upd.Kind != otlp.KindServer {
		t.Errorf("update span not parented to the traceparent: %+v", upd)
	}
	if put.ParentSpanID != "" || put.TraceID == upd.TraceID {
		t.Errorf("put span: %+v", put)
	}
	if put.attr("rpc.method") != "PutItem" || put.attr("aws.request_id") == nil || put.Status.Code != otlp.StatusOK {
		t.Errorf("put attributes: %+v", put)
	}
	tables, _ := put.attr("aws.dynamodb.table_names").(map[string]any)
	if tables == nil || len(tables["values"].([]any)) != 1 {
		t.Errorf("table names: %v", put.attr("aws.dynamodb.table_names"))
	}
	// A failed condition is a client error: the span is not an error, but
	// carries error.type.
	if upd.attr("error.type") != "ConditionalCheckFailedException" || upd.Status.Code == otlp.StatusError || upd.attr("http.response.status_code") != "400" {
		t.Errorf("update span: %+v", upd)
	}
	var putTx, updTx []span
	for _, s := range spans {
		if s.Name == "fdb.read" { // the table existence precheck
			if s.attr("fdb.attempts") != "1" {
				t.Errorf("read span: %+v", s)
			}
			continue
		}
		if s.Name != "fdb.transaction" {
			continue
		}
		switch s.ParentSpanID {
		case put.SpanID:
			putTx = append(putTx, s)
		case upd.SpanID:
			updTx = append(updTx, s)
		}
	}
	if len(putTx) != 1 || putTx[0].attr("fdb.attempts") != "2" || putTx[0].attr("fdb.retries") != "1" ||
		len(putTx[0].Events) != 0 || putTx[0].TraceID != put.TraceID {
		t.Errorf("put transactions: %+v", putTx)
	}
	// The retry is an event of the request span (the loop's span is
	// created when the loop ends).
	if len(put.Events) != 1 || put.Events[0].Name != "fdb.retry" {
		t.Errorf("put events: %+v", put.Events)
	}
	if len(updTx) != 1 || updTx[0].attr("error.type") != "ConditionalCheckFailedException" {
		t.Errorf("update transactions: %+v", updTx)
	}
	if tr.Dropped.Load() != 0 || tr.Failed.Load() != 0 {
		t.Errorf("dropped %d failed %d", tr.Dropped.Load(), tr.Failed.Load())
	}
}
