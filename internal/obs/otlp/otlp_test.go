package otlp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type collector struct {
	mu     sync.Mutex
	bodies [][]byte
	ctype  string
	path   string
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	c.bodies = append(c.bodies, b)
	c.ctype, c.path = r.Header.Get("Content-Type"), r.URL.Path
	c.mu.Unlock()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}"))
}

func (c *collector) spans(t *testing.T) []jsonSpan {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []jsonSpan
	for _, b := range c.bodies {
		var req jsonRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatal(err)
		}
		for _, rs := range req.ResourceSpans {
			if len(rs.Resource.Attributes) == 0 || *rs.Resource.Attributes[0].Value.StringValue != "dynafdb" {
				t.Errorf("resource = %+v", rs.Resource)
			}
			for _, ss := range rs.ScopeSpans {
				out = append(out, ss.Spans...)
			}
		}
	}
	return out
}

func TestExport(t *testing.T) {
	c := &collector{}
	srv := httptest.NewServer(c)
	defer srv.Close()
	tr, err := New(Config{Endpoint: srv.URL, Interval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if tr.URL() != srv.URL+"/v1/traces" {
		t.Errorf("url = %s", tr.URL())
	}
	start := time.Unix(100, 5)
	root := tr.Start(context.Background(), "DynamoDB.PutItem", KindServer, nil, start,
		String("rpc.method", "PutItem"), Strings("aws.dynamodb.table_names", []string{"a", "b"}))
	ctx := ContextWithSpan(context.Background(), root)
	child := tr.Start(ctx, "fdb.transaction", KindInternal, nil, start.Add(time.Millisecond), Int("fdb.attempts", 3), Float("x", 1.5), Bool("ro", false))
	child.AddEvent("fdb.retry", Int("fdb.error_code", 1020))
	child.EndAt(start.Add(2 * time.Millisecond))
	root.SetStatus(StatusError, "ConditionalCheckFailedException")
	root.EndAt(start.Add(3 * time.Millisecond))
	root.End() // second End ignored
	if err := tr.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	spans := c.spans(t)
	if len(spans) != 2 {
		t.Fatalf("%d spans", len(spans))
	}
	if c.ctype != "application/json" || c.path != "/v1/traces" {
		t.Errorf("content type %q path %q", c.ctype, c.path)
	}
	ch, rt := spans[0], spans[1]
	if rt.ParentSpanID != "" || ch.ParentSpanID != rt.SpanID || ch.TraceID != rt.TraceID || len(rt.TraceID) != 32 || len(rt.SpanID) != 16 {
		t.Errorf("ids: root %+v child %+v", rt, ch)
	}
	if rt.Kind != KindServer || rt.StartTimeUnixNano != "100000000005" || rt.EndTimeUnixNano != "100003000005" {
		t.Errorf("root = %+v", rt)
	}
	if rt.Status.Code != StatusError || rt.Status.Message != "ConditionalCheckFailedException" {
		t.Errorf("status = %+v", rt.Status)
	}
	if len(rt.Attributes) != 2 || rt.Attributes[1].Value.ArrayValue == nil || len(rt.Attributes[1].Value.ArrayValue.Values) != 2 {
		t.Errorf("attributes = %+v", rt.Attributes)
	}
	if ch.Attributes[0].Value.IntValue != "3" || *ch.Attributes[1].Value.DoubleValue != 1.5 || *ch.Attributes[2].Value.BoolValue {
		t.Errorf("child attributes = %+v", ch.Attributes)
	}
	if len(ch.Events) != 1 || ch.Events[0].Name != "fdb.retry" || ch.Events[0].Attributes[0].Value.IntValue != "1020" {
		t.Errorf("events = %+v", ch.Events)
	}
	if tr.Exported.Load() != 2 || tr.Dropped.Load() != 0 || tr.Failed.Load() != 0 {
		t.Errorf("counters %d %d %d", tr.Exported.Load(), tr.Dropped.Load(), tr.Failed.Load())
	}
}

func TestTraceparentAndSampling(t *testing.T) {
	tr, err := New(Config{Endpoint: "127.0.0.1:1/custom/path", Interval: time.Hour, SampleRatio: 1e-12, Timeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Close(context.Background()) }()
	if tr.URL() != "http://127.0.0.1:1/custom/path" {
		t.Errorf("url = %s", tr.URL())
	}
	r := ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if r == nil || r.Trace.String() != "4bf92f3577b34da6a3ce929d0e0e4736" || r.Span.String() != "00f067aa0ba902b7" || !r.Sampled {
		t.Fatalf("remote = %+v", r)
	}
	s := tr.Start(context.Background(), "op", KindServer, r, time.Now())
	if s == nil || s.TraceID() != r.Trace || s.parent != r.Span {
		t.Fatalf("span = %+v", s)
	}
	for _, bad := range []string{"", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7", "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "00-4bf92f3577b34da6a3ce929d0e0e473z-00f067aa0ba902b7-01"} {
		if ParseTraceparent(bad) != nil {
			t.Errorf("accepted %q", bad)
		}
	}
	unsampled := ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
	if tr.Start(context.Background(), "op", KindServer, unsampled, time.Now()) != nil {
		t.Error("unsampled parent recorded")
	}
	// A ratio of 1e-12 samples (almost) no new trace.
	n := 0
	for range 1000 {
		if tr.Start(context.Background(), "op", KindServer, nil, time.Now()) != nil {
			n++
		}
	}
	if n != 0 {
		t.Errorf("%d of 1000 sampled", n)
	}
	// Export failures are counted, not fatal.
	s.End()
	tr.Flush()
	if tr.Failed.Load() != 1 {
		t.Errorf("failed = %d", tr.Failed.Load())
	}
}

func TestNilSafe(t *testing.T) {
	var tr *Tracer
	s := tr.Start(context.Background(), "x", KindServer, nil, time.Now())
	s.SetAttributes(String("a", "b"))
	s.AddEvent("e")
	s.SetStatus(StatusOK, "")
	s.End()
	tr.Flush()
	if err := tr.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if SpanFromContext(context.Background()) != nil || !s.TraceID().IsZero() {
		t.Fatal("nil span")
	}
}

func TestQueueFullDrops(t *testing.T) {
	// The collector holds the first export: the loop takes at most one
	// span, the queue holds two, the rest of the ten are dropped.
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer srv.Close()
	tr, err := New(Config{Endpoint: srv.URL, Interval: time.Hour, QueueSize: 2, BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		tr.Start(context.Background(), "x", KindServer, nil, time.Now()).End()
	}
	if d := tr.Dropped.Load(); d < 7 {
		t.Errorf("dropped %d of 10 with a queue of 2", d)
	}
	close(release)
	if err := tr.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := tr.Exported.Load() + tr.Dropped.Load(); got != 10 {
		t.Errorf("exported + dropped = %d", got)
	}
}
