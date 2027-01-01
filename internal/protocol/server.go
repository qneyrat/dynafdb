// Package protocol: the HTTP server, routing by X-Amz-Target and the
// request pipeline (request ID, panic recovery, body limit, authentication,
// logging, metrics).
package protocol

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Target prefixes of the two JSON 1.0 services.
const (
	TargetPrefixDynamoDB = "DynamoDB_20120810."
	TargetPrefixStreams  = "DynamoDBStreams_20120810."
)

// DefaultMaxBodyBytes is the largest request body accepted: 16 MiB, the
// limit measured on DynamoDB Local (16777216 bytes pass, one more gets 413).
const DefaultMaxBodyBytes = 16 << 20

// Content types.
const (
	ContentTypeAmzJSON = "application/x-amz-json-1.0"
	ContentTypeJSON    = "application/json"
)

// Service tells which API a target belongs to.
type Service uint8

const (
	ServiceDynamoDB Service = iota + 1
	ServiceStreams
)

func (s Service) String() string {
	switch s {
	case ServiceDynamoDB:
		return "dynamodb"
	case ServiceStreams:
		return "dynamodbstreams"
	}
	return "unknown"
}

// Request is what a Handler gets besides its context.
type Request struct {
	Service   Service
	Target    string // full X-Amz-Target, e.g. "DynamoDB_20120810.PutItem"
	Operation string // "PutItem"
	// Body is what the service reads of the request (StrictBody): JSON, or
	// empty.
	Body   []byte
	Header http.Header
	// Host is http.Request.Host, the address the client used.
	Host string
	// RemoteAddr is http.Request.RemoteAddr.
	RemoteAddr string
	RequestID  string
	// Principal is the verified identity; zero when authentication is
	// disabled (Authenticated is then false).
	Principal     sigv4.Principal
	Authenticated bool
}

type ctxKey struct{}

// RequestFromContext returns the Request of the operation being served.
func RequestFromContext(ctx context.Context) (*Request, bool) {
	r, ok := ctx.Value(ctxKey{}).(*Request)
	return r, ok
}

// Handler serves one operation. It returns a value encoded as the JSON
// response body (nil means {}; []byte and json.RawMessage are sent as is) or
// an error: an *Error (anywhere in the chain) is sent as is, anything else
// becomes InternalServerError and is logged.
type Handler func(ctx context.Context, req *Request) (any, error)

// Typed adapts a function taking a decoded input struct. The body is
// decoded with Unmarshal; decoding errors are SerializationExceptions.
func Typed[In, Out any](fn func(ctx context.Context, in *In) (Out, error)) Handler {
	return func(ctx context.Context, req *Request) (any, error) {
		in := new(In)
		if err := Unmarshal(req.Body, in); err != nil {
			return nil, err
		}
		return fn(ctx, in)
	}
}

// TypedPrecheck is Typed for the operations where the service runs some
// checks before it reports an invalid attribute value. Unmarshal decodes the
// whole body before returning the ValidationException of such a value (the
// value is left zero, every other member is decoded); Typed returns that
// error at once, TypedPrecheck hands it to pre with the decoded input and
// returns what pre returns: the error of an earlier check, or invalid itself
// (pre may reword it, errors.As finds its *types.Error). fn only runs on a
// valid body; pre does not run then (fn does its own checks).
//
// PutItem, GetItem, UpdateItem, DeleteItem, Query and Scan use it (package
// engine, request.go), and the batches for the numbers of their tables and
// requests. TransactGetItems and ExecuteStatement
// validate attribute values first (use Typed); neither looks a table up
// before an invalid value.
func TypedPrecheck[In, Out any](pre func(in *In, invalid error) error, fn func(ctx context.Context, in *In) (Out, error)) Handler {
	return func(ctx context.Context, req *Request) (any, error) {
		in := new(In)
		if err := Unmarshal(req.Body, in); err != nil {
			if IsError(err, "ValidationException") {
				if perr := pre(in, err); perr != nil {
					return nil, perr
				}
			}
			return nil, err
		}
		return fn(ctx, in)
	}
}

// Authenticator verifies a request whose body has been read.
// *sigv4.Verifier implements it. A *sigv4.Error result is sent to the
// client; other errors become InternalServerError.
type Authenticator interface {
	Verify(ctx context.Context, r *http.Request, body []byte) (sigv4.Principal, error)
}

// RequestMetrics describes one finished request.
type RequestMetrics struct {
	Service       Service // 0 when the target was not resolved
	Operation     string  // empty when the target was not resolved
	Status        int
	ErrorType     string // error name without namespace, empty on success
	Duration      time.Duration
	RequestBytes  int
	ResponseBytes int
}

// Metrics receives one observation per request. Implementations must be
// safe for concurrent use and fast (called inline).
type Metrics interface {
	ObserveRequest(m RequestMetrics)
}

// Config configures a Server. The zero value serves without authentication,
// logs to slog.Default and records no metrics.
type Config struct {
	// Auth verifies signatures. Nil disables authentication (development
	// only): every request is served with a zero Principal.
	Auth Authenticator
	// Logger receives one record per request (Debug, Error for 5xx) and
	// panics. Nil uses slog.Default().
	Logger *slog.Logger
	// Metrics, when set, observes every request.
	Metrics Metrics
	// Edge bounds and audits the requests (edge.go).
	Edge Edge
	// MaxBodyBytes caps the request body; default DefaultMaxBodyBytes.
	MaxBodyBytes int64
	// NewRequestID generates x-amzn-RequestId; default a random UUID v4.
	NewRequestID func() string
	// Now is the clock used for durations; default time.Now.
	Now func() time.Time
}

// Server is an http.Handler speaking the DynamoDB and DynamoDB Streams JSON
// 1.0 protocol. Register every operation before serving.
type Server struct {
	cfg      Config
	inflight byteBudget
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewServer returns a Server with no operation registered.
func NewServer(cfg Config) *Server {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.NewRequestID == nil {
		cfg.NewRequestID = NewUUID
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Server{cfg: cfg, handlers: map[string]Handler{}}
}

// Register binds a full target ("DynamoDB_20120810.ListTables" or
// "DynamoDBStreams_20120810.GetRecords") to h. It panics on a malformed or
// duplicate target, or a nil handler.
func (s *Server) Register(target string, h Handler) {
	svc, op := splitTarget(target)
	if svc == 0 || op == "" || h == nil {
		panic(fmt.Sprintf("protocol: bad registration of %q", target))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.handlers[target]; dup {
		panic(fmt.Sprintf("protocol: %q registered twice", target))
	}
	s.handlers[target] = h
}

// Targets returns the registered targets (unordered).
func (s *Server) Targets() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.handlers))
	for t := range s.handlers {
		out = append(out, t)
	}
	return out
}

func splitTarget(target string) (Service, string) {
	switch {
	case strings.HasPrefix(target, TargetPrefixDynamoDB):
		return ServiceDynamoDB, target[len(TargetPrefixDynamoDB):]
	case strings.HasPrefix(target, TargetPrefixStreams):
		return ServiceStreams, target[len(TargetPrefixStreams):]
	}
	return 0, ""
}

// notFoundHTML is the page the real endpoint returns for anything that is
// not a JSON 1.0 POST or the health check.
const notFoundHTML = `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Transitional//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-transitional.dtd">
<html xmlns="http://www.w3.org/1999/xhtml" xml:lang="en" lang="en">
<head>
  <title>Page Not Found</title>
</head>
<body>Page Not Found</body>
</html>`

// exchange tracks one request through the pipeline.
type exchange struct {
	s       *Server
	w       http.ResponseWriter
	r       *http.Request
	start   time.Time
	rid     string
	ct      string // response content type
	req     *Request
	written bool
	status  int
	errType string
	reqLen  int
	respLen int
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	x := &exchange{s: s, w: w, r: r, start: s.cfg.Now(), rid: s.cfg.NewRequestID(), ct: ContentTypeAmzJSON}
	w.Header().Set("x-amzn-RequestId", x.rid)
	defer x.finish()
	defer func() {
		if p := recover(); p != nil {
			if p == http.ErrAbortHandler {
				panic(p)
			}
			x.panicked(p)
		}
	}()
	x.serve()
}

func (x *exchange) serve() {
	r := x.r
	if r.URL.Path == "/health" {
		// The real dynamodb host answers this path itself, for any method:
		// 200 text/plain, empty, without x-amz-crc32.
		x.writeRaw(http.StatusOK, "text/plain", nil, false)
		return
	}
	if r.Method == http.MethodGet && isHealthCheck(r.URL) {
		x.writeRaw(http.StatusOK, "text/plain", []byte("healthy: "+r.Host+" "), true)
		return
	}
	mediaType := requestMediaType(r.Header.Get("Content-Type"))
	if r.Method != http.MethodPost || (mediaType != ContentTypeAmzJSON && mediaType != ContentTypeJSON) {
		body := []byte(notFoundHTML)
		if r.Method == http.MethodHead {
			body = nil
		}
		x.writeRaw(http.StatusNotFound, "", body, true)
		return
	}
	if mediaType == ContentTypeJSON {
		x.ct = ContentTypeJSON
	}

	if r.ContentLength > x.s.cfg.MaxBodyBytes {
		x.writeRaw(http.StatusRequestEntityTooLarge, "", nil, false)
		return
	}
	// The headers first: an unknown operation, or a request that cannot be
	// authenticated, costs neither the reading nor the memory of its body.
	target := strings.Trim(r.Header.Get("X-Amz-Target"), " \t")
	svc, op := splitTarget(target)
	x.s.mu.RLock()
	h, ok := x.s.handlers[target]
	x.s.mu.RUnlock()
	if !ok {
		x.writeError(NewUnknownOperationException())
		return
	}
	x.req = &Request{Service: svc, Target: target, Operation: op, Header: r.Header, Host: r.Host,
		RemoteAddr: r.RemoteAddr, RequestID: x.rid}
	if x.s.cfg.Auth != nil {
		if err := x.checkHeaders(svc, op); err != nil {
			// DynamoDB reports a body that is not JSON before a missing or
			// bad signature: as long as reading it costs little, so do we.
			if r.ContentLength >= 0 && r.ContentLength <= maxUnauthenticatedBody {
				body, _, rerr := readBody(r, maxUnauthenticatedBody)
				x.reqLen = len(body)
				if rerr != nil {
					x.writeError(NewSerializationException(""))
					return
				}
				if serr := CheckSyntax(body); serr != nil {
					x.writeError(serr)
					return
				}
			}
			x.writeError(err)
			return
		}
	}
	held := r.ContentLength
	if held < 0 {
		held = x.s.cfg.MaxBodyBytes
	}
	if limit := x.s.cfg.Edge.MaxInflightBytes; !x.s.inflight.take(held, limit) {
		x.writeError(NewServiceUnavailable(""))
		return
	} else {
		defer x.s.inflight.release(held, limit)
	}

	body, tooLarge, err := readBody(r, x.s.cfg.MaxBodyBytes)
	x.reqLen = len(body)
	if tooLarge {
		x.writeRaw(http.StatusRequestEntityTooLarge, "", nil, false)
		return
	}
	if err != nil {
		x.writeError(NewSerializationException(""))
		return
	}

	x.req.Body = body

	if err := CheckSyntax(body); err != nil {
		x.writeError(err)
		return
	}

	ctx := r.Context()
	if x.s.cfg.Auth != nil {
		p, err := x.s.cfg.Auth.Verify(ctx, r, body)
		if err != nil {
			x.writeError(authError(svc, err))
			return
		}
		x.req.Principal, x.req.Authenticated = p, true
	}
	x.req.Body = StrictBody(body) // the signature covers the body as sent

	ctx = context.WithValue(ctx, ctxKey{}, x.req)
	out, err := h(ctx, x.req)
	if err != nil {
		x.writeError(err)
		return
	}
	payload, err := encodeResult(out)
	if err != nil {
		x.writeError(fmt.Errorf("encode %s response: %w", op, err))
		return
	}
	x.writeRaw(http.StatusOK, x.ct, payload, true)
}

// checkHeaders makes the checks of authentication that need no body.
func (x *exchange) checkHeaders(svc Service, op string) error {
	if err := checkPresigned(x.r, svc, op); err != nil {
		return err
	}
	if hv, ok := x.s.cfg.Auth.(HeaderVerifier); ok {
		if err := hv.VerifyHeaders(x.r.Context(), x.r); err != nil {
			return authError(svc, err)
		}
	}
	return nil
}

// isHealthCheck tells whether a GET is the health check of the real
// endpoint: "/" without query ("/?x=1" and even "/?" get 404), or "/ping" or
// "/sping" (decoded path, any query).
func isHealthCheck(u *url.URL) bool {
	switch u.Path {
	case "/":
		return u.RawQuery == "" && !u.ForceQuery
	case "/ping", "/sping":
		return true
	}
	return false
}

// requestMediaType returns the lower-cased media type of a Content-Type
// value: what precedes the first ';', trimmed. The real endpoint ignores the
// parameters entirely ("application/x-amz-json-1.0; charset" and ";;" are
// accepted) but compares the whole type ("application/x-amz-json-1.0,
// application/json" is not accepted). When the header is repeated, the first
// one counts.
func requestMediaType(v string) string {
	mt, _, _ := strings.Cut(v, ";")
	return strings.ToLower(strings.Trim(mt, " \t"))
}

func readBody(r *http.Request, limit int64) (body []byte, tooLarge bool, err error) {
	if r.ContentLength > limit {
		return nil, true, nil
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if int64(len(b)) > limit {
		return nil, true, nil
	}
	return b, false, err
}

func authError(svc Service, err error) error {
	var se *sigv4.Error
	if !errors.As(err, &se) {
		return fmt.Errorf("authentication: %w", err)
	}
	msg := se.Message
	if se.Code == sigv4.CodeMissingAuthenticationToken && svc == ServiceStreams {
		msg = "Missing Authentication Token" // observed on streams.dynamodb.us-east-1
	}
	return &Error{Type: NSCoralService + se.Code, Message: msg, Status: http.StatusBadRequest}
}

// EncodeResult encodes a handler's result as the response body, as the
// server does (nil is {}, []byte and json.RawMessage are sent as is). A
// handler wrapper that needs the response size encodes with it and returns
// the bytes.
func EncodeResult(out any) ([]byte, error) { return encodeResult(out) }

func encodeResult(out any) ([]byte, error) {
	switch v := out.(type) {
	case nil:
		return []byte("{}"), nil
	case []byte:
		return v, nil
	case json.RawMessage:
		return v, nil
	}
	if rv := reflect.ValueOf(out); (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Map) && rv.IsNil() {
		return []byte("{}"), nil
	}
	return marshalNoEscape(out)
}

func (x *exchange) writeError(err error) {
	e, ok := AsError(err)
	if !ok {
		level := slog.LevelError
		if errors.Is(err, context.Canceled) && x.r.Context().Err() != nil {
			level = slog.LevelDebug // the client went away
		}
		x.s.cfg.Logger.Log(x.r.Context(), level, "internal error", "request_id", x.rid, "op", x.op(), "err", err)
		e = NewInternalServerError("")
	}
	body, mErr := e.MarshalJSON()
	if mErr != nil {
		x.s.cfg.Logger.Error("encode error response", "request_id", x.rid, "err", mErr)
		e = NewInternalServerError("")
		body, _ = e.MarshalJSON()
	}
	status := e.Status
	if status == 0 {
		status = http.StatusBadRequest
	}
	x.errType = e.Name()
	x.writeRaw(status, x.ct, body, true)
}

func (x *exchange) writeRaw(status int, contentType string, body []byte, crc bool) {
	if x.written {
		return
	}
	x.written = true
	h := x.w.Header()
	if contentType != "" {
		h.Set("Content-Type", contentType)
	} else {
		h["Content-Type"] = nil // no sniffing: the real endpoint sends none
	}
	if crc {
		h.Set("x-amz-crc32", strconv.FormatUint(uint64(crc32.ChecksumIEEE(body)), 10))
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	x.w.WriteHeader(status)
	x.status = status
	x.respLen = len(body)
	if len(body) > 0 && x.r.Method != http.MethodHead {
		_, _ = x.w.Write(body)
	}
}

func (x *exchange) panicked(p any) {
	x.s.cfg.Logger.Error("panic serving request", "request_id", x.rid, "op", x.op(), "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
	if !x.written {
		x.writeError(NewInternalServerError(""))
	}
}

func (x *exchange) op() string {
	if x.req != nil {
		return x.req.Operation
	}
	return ""
}

func (x *exchange) finish() {
	d := x.s.cfg.Now().Sub(x.start)
	var svc Service
	if x.req != nil {
		svc = x.req.Service
	}
	level := slog.LevelDebug
	if x.status >= 500 {
		level = slog.LevelError
	}
	if l := x.s.cfg.Logger; l.Enabled(x.r.Context(), level) {
		attrs := []slog.Attr{
			slog.String("request_id", x.rid),
			slog.String("op", x.op()),
			slog.Int("status", x.status),
			slog.Duration("duration", d),
			slog.String("remote", x.r.RemoteAddr),
		}
		if x.errType != "" {
			attrs = append(attrs, slog.String("error", x.errType))
		}
		if x.req != nil && x.req.Authenticated {
			attrs = append(attrs, slog.String("access_key", x.req.Principal.AccessKeyID))
		}
		l.LogAttrs(x.r.Context(), level, "request", attrs...)
	}
	if a := x.s.cfg.Edge.Audit; a != nil && x.req != nil {
		a(AuditEvent{Request: x.req, Status: x.status, ErrorType: x.errType})
	}
	if m := x.s.cfg.Metrics; m != nil {
		m.ObserveRequest(RequestMetrics{Service: svc, Operation: x.op(), Status: x.status, ErrorType: x.errType,
			Duration: d, RequestBytes: x.reqLen, ResponseBytes: x.respLen})
	}
}

// NewUUID returns a random (version 4) UUID, the format DynamoDB Local uses
// for x-amzn-RequestId. (The real service uses 52 uppercase alphanumerics;
// clients treat the value as opaque.)
func NewUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	var s [36]byte
	hex.Encode(s[0:8], b[0:4])
	s[8] = '-'
	hex.Encode(s[9:13], b[4:6])
	s[13] = '-'
	hex.Encode(s[14:18], b[6:8])
	s[18] = '-'
	hex.Encode(s[19:23], b[8:10])
	s[23] = '-'
	hex.Encode(s[24:], b[10:])
	return string(s[:])
}
