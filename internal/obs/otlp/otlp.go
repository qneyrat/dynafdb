// Package otlp is a minimal OpenTelemetry tracer: spans kept in memory and
// exported in batches with OTLP/HTTP in its JSON encoding (POST
// <endpoint>/v1/traces, Content-Type application/json), with the standard
// library only.
//
// Why not the OpenTelemetry SDK: go.opentelemetry.io/otel v1.47 and later
// require Go 1.26 (dynafdb is on 1.25), and the OTLP exporter of v1.46
// links gRPC and genproto (the otlp proto package carries the gRPC stubs):
// about 18 MB of binary and 70 gRPC packages for a feature that is off by
// default. dynafdb needs little of it: server spans per request, child
// spans for FDB transaction loops, events, attributes, W3C traceparent.
//
// A nil *Tracer is valid and does nothing; so is a nil *Span. Spans are
// safe for concurrent use (a request's FDB loops may run in parallel).
//
// The JSON follows the OTLP specification's JSON mapping: trace and span
// IDs in hexadecimal, 64-bit integers as decimal strings, enum values as
// integers, attribute values as AnyValue objects.
package otlp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Span kinds (OTLP SpanKind).
const (
	KindInternal = 1
	KindServer   = 2
	KindClient   = 3
)

// Status codes (OTLP Status.code).
const (
	StatusUnset = 0
	StatusOK    = 1
	StatusError = 2
)

// TraceID and SpanID are W3C trace context identifiers.
type (
	TraceID [16]byte
	SpanID  [8]byte
)

func (t TraceID) String() string { return hex.EncodeToString(t[:]) }
func (s SpanID) String() string  { return hex.EncodeToString(s[:]) }

// IsZero reports an invalid (all zero) ID.
func (t TraceID) IsZero() bool { return t == TraceID{} }

// IsZero reports an invalid (all zero) ID.
func (s SpanID) IsZero() bool { return s == SpanID{} }

// Attr is a span or event attribute. Value is a string, bool, int, int64,
// float64 or []string.
type Attr struct {
	Key   string
	Value any
}

// String, Int, Float, Bool and Strings build attributes.
func String(k, v string) Attr        { return Attr{k, v} }
func Int(k string, v int64) Attr     { return Attr{k, v} }
func Float(k string, v float64) Attr { return Attr{k, v} }
func Bool(k string, v bool) Attr     { return Attr{k, v} }
func Strings(k string, v []string) Attr {
	return Attr{k, append([]string(nil), v...)}
}

type event struct {
	at    time.Time
	name  string
	attrs []Attr
}

// Span is one operation of a trace.
type Span struct {
	t      *Tracer
	trace  TraceID
	id     SpanID
	parent SpanID
	name   string
	kind   int
	start  time.Time

	mu      sync.Mutex
	end     time.Time
	attrs   []Attr
	events  []event
	status  int
	message string
	ended   bool
}

// TraceID returns the span's trace (zero for a nil span).
func (s *Span) TraceID() TraceID {
	if s == nil {
		return TraceID{}
	}
	return s.trace
}

// SpanID returns the span's ID (zero for a nil span).
func (s *Span) SpanID() SpanID {
	if s == nil {
		return SpanID{}
	}
	return s.id
}

// SetAttributes adds attributes (a key set twice keeps both; set once).
func (s *Span) SetAttributes(attrs ...Attr) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.attrs = append(s.attrs, attrs...)
	s.mu.Unlock()
}

// AddEvent records a timestamped event.
func (s *Span) AddEvent(name string, attrs ...Attr) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if len(s.events) < maxEvents {
		s.events = append(s.events, event{time.Now(), name, attrs})
	}
	s.mu.Unlock()
}

// SetStatus sets the status (StatusOK or StatusError and a message).
func (s *Span) SetStatus(code int, msg string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.status, s.message = code, msg
	s.mu.Unlock()
}

// End ends the span now and queues it for export.
func (s *Span) End() { s.EndAt(time.Now()) }

// EndAt ends the span at t and queues it for export. Only the first call
// counts.
func (s *Span) EndAt(t time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended, s.end = true, t
	s.mu.Unlock()
	s.t.enqueue(s)
}

// maxEvents bounds the events of a span (a hot key may retry hundreds of
// times).
const maxEvents = 64

type spanKey struct{}

// ContextWithSpan returns a context carrying s.
func ContextWithSpan(ctx context.Context, s *Span) context.Context {
	return context.WithValue(ctx, spanKey{}, s)
}

// SpanFromContext returns the span of ctx, or nil.
func SpanFromContext(ctx context.Context) *Span {
	s, _ := ctx.Value(spanKey{}).(*Span)
	return s
}

// Config configures a Tracer.
type Config struct {
	// Endpoint is the OTLP/HTTP base URL ("http://collector:4318"); the
	// path /v1/traces is added unless the URL already has a path.
	Endpoint string
	// Service is the service.name resource attribute (default "dynafdb").
	Service string
	// Resource adds resource attributes (service.instance.id, ...).
	Resource []Attr
	// SampleRatio is the fraction of new traces recorded (0 < r <= 1;
	// default 1). A request carrying a W3C traceparent follows its
	// sampled flag.
	SampleRatio float64
	// BatchSize is the number of spans per export (default 512);
	// QueueSize the number of finished spans waiting (default 4096, more
	// are dropped); Interval the longest wait before an export (default
	// 2 s); Timeout the timeout of one export (default 10 s).
	BatchSize int
	QueueSize int
	Interval  time.Duration
	Timeout   time.Duration
	// Client sends the exports (default a client with Timeout).
	Client *http.Client
	// Headers are added to every export (authentication of a collector).
	Headers map[string]string
	Logger  *slog.Logger
}

// Tracer creates spans and exports them.
type Tracer struct {
	cfg   Config
	url   string
	queue chan *Span
	stop  chan struct{}
	done  chan struct{}
	flush chan chan struct{}
	once  sync.Once

	threshold uint64 // sampling: trace IDs whose low 8 bytes are below

	// Counters for metrics.
	Exported, Dropped, Failed atomic.Int64
}

// New starts a tracer exporting to cfg.Endpoint. Close flushes it.
func New(cfg Config) (*Tracer, error) {
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("otlp: no endpoint")
	}
	u := strings.TrimRight(cfg.Endpoint, "/")
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		u = "http://" + u
	}
	if rest := u[strings.Index(u, "//")+2:]; !strings.Contains(rest, "/") {
		u += "/v1/traces"
	}
	if cfg.Service == "" {
		cfg.Service = "dynafdb"
	}
	if cfg.SampleRatio <= 0 || cfg.SampleRatio > 1 {
		cfg.SampleRatio = 1
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 512
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4096
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 2 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: cfg.Timeout}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	t := &Tracer{cfg: cfg, url: u, queue: make(chan *Span, cfg.QueueSize), stop: make(chan struct{}), done: make(chan struct{}), flush: make(chan chan struct{})}
	if cfg.SampleRatio >= 1 {
		t.threshold = math.MaxUint64
	} else {
		t.threshold = uint64(cfg.SampleRatio * float64(math.MaxUint64))
	}
	go t.loop()
	return t, nil
}

// URL is where spans are sent.
func (t *Tracer) URL() string { return t.url }

// Start starts a span. Its parent is the span of ctx when there is one,
// else remote (from a traceparent; zero for a root span). It returns nil,
// and records nothing, when t is nil or the trace is not sampled.
func (t *Tracer) Start(ctx context.Context, name string, kind int, remote *Remote, at time.Time, attrs ...Attr) *Span {
	if t == nil {
		return nil
	}
	s := &Span{t: t, name: name, kind: kind, start: at, attrs: attrs}
	if p := SpanFromContext(ctx); p != nil {
		s.trace, s.parent = p.trace, p.id
	} else if remote != nil && !remote.Trace.IsZero() {
		if !remote.Sampled {
			return nil
		}
		s.trace, s.parent = remote.Trace, remote.Span
	} else {
		s.trace = newTraceID()
		if binary.BigEndian.Uint64(s.trace[8:]) > t.threshold {
			return nil
		}
	}
	s.id = newSpanID()
	return s
}

func (t *Tracer) enqueue(s *Span) {
	select {
	case t.queue <- s:
	default:
		t.Dropped.Add(1)
	}
}

// Close exports what is queued and stops the tracer (bounded by ctx).
func (t *Tracer) Close(ctx context.Context) error {
	if t == nil {
		return nil
	}
	t.once.Do(func() { close(t.stop) })
	select {
	case <-t.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Flush exports the queued spans now and waits for the export (tests).
func (t *Tracer) Flush() {
	if t == nil {
		return
	}
	done := make(chan struct{})
	select {
	case t.flush <- done:
		<-done
	case <-t.done:
	}
}

func (t *Tracer) loop() {
	defer close(t.done)
	tick := time.NewTicker(t.cfg.Interval)
	defer tick.Stop()
	var batch []*Span
	for {
		select {
		case s := <-t.queue:
			batch = append(batch, s)
			if len(batch) >= t.cfg.BatchSize {
				t.export(batch)
				batch = nil
			}
		case <-tick.C:
			if len(batch) > 0 {
				t.export(batch)
				batch = nil
			}
		case reply := <-t.flush:
			batch = t.drain(batch)
			if len(batch) > 0 {
				t.export(batch)
				batch = nil
			}
			close(reply)
		case <-t.stop:
			batch = t.drain(batch)
			if len(batch) > 0 {
				t.export(batch)
			}
			return
		}
	}
}

// drain appends the queued spans to batch, exporting full batches.
func (t *Tracer) drain(batch []*Span) []*Span {
	for {
		select {
		case s := <-t.queue:
			batch = append(batch, s)
			if len(batch) >= t.cfg.BatchSize {
				t.export(batch)
				batch = nil
			}
		default:
			return batch
		}
	}
}

func (t *Tracer) export(batch []*Span) {
	body, err := t.Encode(batch)
	if err != nil {
		t.Failed.Add(int64(len(batch)))
		t.cfg.Logger.Warn("otlp: encode", "err", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), t.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(body))
	if err != nil {
		t.Failed.Add(int64(len(batch)))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range t.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := t.cfg.Client.Do(req)
	if err != nil {
		t.Failed.Add(int64(len(batch)))
		t.cfg.Logger.Warn("otlp: export", "url", t.url, "spans", len(batch), "err", err)
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Failed.Add(int64(len(batch)))
		t.cfg.Logger.Warn("otlp: export", "url", t.url, "spans", len(batch), "status", resp.StatusCode)
		return
	}
	t.Exported.Add(int64(len(batch)))
}

// JSON encoding (ExportTraceServiceRequest).

type jsonKV struct {
	Key   string    `json:"key"`
	Value jsonValue `json:"value"`
}

type jsonValue struct {
	StringValue *string    `json:"stringValue,omitempty"`
	BoolValue   *bool      `json:"boolValue,omitempty"`
	IntValue    string     `json:"intValue,omitempty"`
	DoubleValue *float64   `json:"doubleValue,omitempty"`
	ArrayValue  *jsonArray `json:"arrayValue,omitempty"`
}

type jsonArray struct {
	Values []jsonValue `json:"values"`
}

type jsonEvent struct {
	TimeUnixNano string   `json:"timeUnixNano"`
	Name         string   `json:"name"`
	Attributes   []jsonKV `json:"attributes,omitempty"`
}

type jsonStatus struct {
	Code    int    `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type jsonSpan struct {
	TraceID           string      `json:"traceId"`
	SpanID            string      `json:"spanId"`
	ParentSpanID      string      `json:"parentSpanId,omitempty"`
	Name              string      `json:"name"`
	Kind              int         `json:"kind"`
	StartTimeUnixNano string      `json:"startTimeUnixNano"`
	EndTimeUnixNano   string      `json:"endTimeUnixNano"`
	Attributes        []jsonKV    `json:"attributes,omitempty"`
	Events            []jsonEvent `json:"events,omitempty"`
	Status            jsonStatus  `json:"status"`
}

type jsonScope struct {
	Name string `json:"name"`
}

type jsonScopeSpans struct {
	Scope jsonScope  `json:"scope"`
	Spans []jsonSpan `json:"spans"`
}

type jsonResource struct {
	Attributes []jsonKV `json:"attributes"`
}

type jsonResourceSpans struct {
	Resource   jsonResource     `json:"resource"`
	ScopeSpans []jsonScopeSpans `json:"scopeSpans"`
}

type jsonRequest struct {
	ResourceSpans []jsonResourceSpans `json:"resourceSpans"`
}

func value(v any) jsonValue {
	switch x := v.(type) {
	case string:
		return jsonValue{StringValue: &x}
	case bool:
		return jsonValue{BoolValue: &x}
	case int:
		return jsonValue{IntValue: strconv.Itoa(x)}
	case int64:
		return jsonValue{IntValue: strconv.FormatInt(x, 10)}
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			s := strconv.FormatFloat(x, 'g', -1, 64)
			return jsonValue{StringValue: &s}
		}
		return jsonValue{DoubleValue: &x}
	case []string:
		a := &jsonArray{Values: make([]jsonValue, len(x))}
		for i, s := range x {
			a.Values[i] = value(s)
		}
		return jsonValue{ArrayValue: a}
	}
	s := fmt.Sprint(v)
	return jsonValue{StringValue: &s}
}

func kvs(attrs []Attr) []jsonKV {
	out := make([]jsonKV, 0, len(attrs))
	for _, a := range attrs {
		out = append(out, jsonKV{Key: a.Key, Value: value(a.Value)})
	}
	return out
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

// Encode returns the OTLP/HTTP JSON body exporting spans.
func (t *Tracer) Encode(spans []*Span) ([]byte, error) {
	ss := jsonScopeSpans{Scope: jsonScope{Name: "github.com/qneyrat/dynafdb"}, Spans: make([]jsonSpan, 0, len(spans))}
	for _, s := range spans {
		s.mu.Lock()
		js := jsonSpan{TraceID: s.trace.String(), SpanID: s.id.String(), Name: s.name, Kind: s.kind,
			StartTimeUnixNano: nanos(s.start), EndTimeUnixNano: nanos(s.end), Attributes: kvs(s.attrs),
			Status: jsonStatus{Code: s.status, Message: s.message}}
		if !s.parent.IsZero() {
			js.ParentSpanID = s.parent.String()
		}
		for _, e := range s.events {
			js.Events = append(js.Events, jsonEvent{TimeUnixNano: nanos(e.at), Name: e.name, Attributes: kvs(e.attrs)})
		}
		s.mu.Unlock()
		ss.Spans = append(ss.Spans, js)
	}
	res := jsonResource{Attributes: kvs(append([]Attr{String("service.name", t.cfg.Service)}, t.cfg.Resource...))}
	return json.Marshal(&jsonRequest{ResourceSpans: []jsonResourceSpans{{Resource: res, ScopeSpans: []jsonScopeSpans{ss}}}})
}

// Remote is the parent span of a W3C traceparent header.
type Remote struct {
	Trace   TraceID
	Span    SpanID
	Sampled bool
}

// ParseTraceparent reads a W3C traceparent header
// ("00-<32 hex>-<16 hex>-<2 hex flags>"); nil when absent or invalid.
func ParseTraceparent(h string) *Remote {
	parts := strings.Split(strings.TrimSpace(h), "-")
	if len(parts) < 4 || len(parts[0]) != 2 || parts[0] == "ff" || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return nil
	}
	if parts[0] == "00" && len(parts) != 4 {
		return nil
	}
	var r Remote
	if _, err := hex.Decode(r.Trace[:], []byte(parts[1])); err != nil || r.Trace.IsZero() {
		return nil
	}
	if _, err := hex.Decode(r.Span[:], []byte(parts[2])); err != nil || r.Span.IsZero() {
		return nil
	}
	f, err := hex.DecodeString(parts[3])
	if err != nil {
		return nil
	}
	r.Sampled = f[0]&1 == 1
	return &r
}

func newTraceID() TraceID {
	var t TraceID
	for t.IsZero() {
		_, _ = rand.Read(t[:])
	}
	return t
}

func newSpanID() SpanID {
	var s SpanID
	for s.IsZero() {
		_, _ = rand.Read(s[:])
	}
	return s
}
