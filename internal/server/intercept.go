package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Call describes one operation served through the interceptors (see
// Interceptor). Before hooks see the request side; After hooks see it all.
type Call struct {
	Service   protocol.Service
	Operation string // "PutItem", "GetRecords"
	RequestID string
	// Principal is the verified identity (zero when authentication is
	// disabled, Authenticated false).
	Principal     sigv4.Principal
	Authenticated bool
	RemoteAddr    string
	// Request is the protocol request (raw body, headers).
	Request *protocol.Request

	Start        time.Time
	RequestBytes int

	// Set before the After hooks run.
	End           time.Time
	Status        int             // HTTP status of the response
	ResponseBytes int             // size of the response body
	Err           *protocol.Error // error sent, nil on success
	// Cause is the error behind Err when the handler returned something
	// else than a *protocol.Error (an internal error, a spent FDB retry
	// budget: *fdbx.RetryError); nil otherwise.
	Cause error
	// Panic is the value of a handler panic (Err is then
	// InternalServerError); the panic goes on after the After hooks.
	Panic any

	// Capacity receives the units the operation really consumed, whether
	// or not the client asked for ConsumedCapacity (capacity.Record in the
	// engine). Never nil.
	Capacity *capacity.Recorder

	refsOnce sync.Once
	refs     tableRefs
}

// Tables returns the names of the tables the request names, sorted and
// without duplicates: TableName, the keys of RequestItems (BatchGetItem,
// BatchWriteItem), the TableName of every TransactItems member, the table
// of ResourceArn (tags) or StreamArn (DynamoDB Streams), the table of every
// PartiQL statement (Statement, Statements, TransactStatements; one that
// does not parse names none). A table given as an ARN is reduced to its
// name. Extracted leniently from the raw body: a malformed request gives
// what could be read (the handler reports the error). Computed once, on
// first use.
func (c *Call) Tables() []string { c.parse(); return c.refs.tables }

// Index returns the IndexName of a Query or Scan, or the index of an
// ExecuteStatement SELECT on "table"."index" ("" otherwise).
func (c *Call) Index() string { c.parse(); return c.refs.index }

// statements returns, for a PartiQL request, one Ref per statement in
// order (ok false for a statement that does not parse or names no table).
func (c *Call) statements() []stmtRef { c.parse(); return c.refs.stmts }

// Duration is End - Start (zero before the After hooks).
func (c *Call) Duration() time.Duration {
	if c.End.IsZero() {
		return 0
	}
	return c.End.Sub(c.Start)
}

func (c *Call) parse() {
	c.refsOnce.Do(func() {
		if c.Request != nil {
			c.refs = extractTables(c.Request.Body)
		}
	})
}

// Interceptor is called around every handler, DynamoDB and DynamoDB
// Streams operations alike (and the unimplemented ones). Register it with
// Server.Intercept, typically from a feature's Setup.
//
// Requests refused before reaching a handler (unknown target, malformed
// JSON, authentication) do not go through interceptors; protocol.Metrics
// (Config.Metrics) observes those.
type Interceptor struct {
	Name string
	// Order sorts interceptors (lowest first for Before, last for After);
	// equal orders keep registration order. See the Intercept* constants.
	Order int
	// Before runs before the handler, in order. It may return a derived
	// context (nil keeps ctx) and an error: a non-nil error is sent instead
	// of running the handler, and the following Before hooks do not run.
	// Return a *protocol.Error (anything else is sent as
	// InternalServerError).
	Before func(ctx context.Context, c *Call) (context.Context, error)
	// After runs once the response is known, in reverse order, for every
	// interceptor whatever happened (refused by a Before hook, handler
	// error, panic). ctx is the context the handler got.
	After func(ctx context.Context, c *Call)
}

// Orders of the known interceptors.
const (
	// InterceptObserve is for metrics and traces: outermost, so that they
	// time and see everything, throttled requests included.
	InterceptObserve = 10
	// InterceptAdmit is for admission control (throttling): it may refuse
	// a request before the handler, and debits Call.Capacity after it.
	InterceptAdmit = 20
)

// Intercept adds an interceptor. It applies to every handler, registered
// before or after it; call it before serving (from a feature's Setup, or
// right after New).
func (s *Server) Intercept(i Interceptor) {
	s.icMu.Lock()
	defer s.icMu.Unlock()
	cur := s.interceptors.Load()
	var list []Interceptor
	if cur != nil {
		list = append(list, (*cur)...)
	}
	list = append(list, i)
	sort.SliceStable(list, func(a, b int) bool { return list[a].Order < list[b].Order })
	s.interceptors.Store(&list)
}

// RetryExhausted is the error sent when a request spent its FoundationDB
// retry budget (fdbx.RetryError: conflicts on hot keys, timeouts of an
// unreachable or saturated cluster): 503 ServiceUnavailable. DynamoDB
// documents it ("The service is currently unavailable or busy"; the
// default message here is not verified), every AWS SDK retries it as a
// transient error, and it does not look like capacity throttling
// (ThrottlingException, ProvisionedThroughputExceededException) nor like a
// server bug (500). ExtendDB's contention tests accept it and reject 500.
func RetryExhausted() *protocol.Error { return protocol.NewServiceUnavailable("") }

// intercepted wraps a handler with the interceptors, the request's capacity
// recorder and FDB retry deadline, and the mapping of non-protocol errors.
func (s *Server) intercepted(h protocol.Handler) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (out any, err error) {
		c := &Call{Service: req.Service, Operation: req.Operation, RequestID: req.RequestID,
			Principal: req.Principal, Authenticated: req.Authenticated, RemoteAddr: req.RemoteAddr,
			Request: req, Start: time.Now(), RequestBytes: len(req.Body), Capacity: &capacity.Recorder{}}
		ctx = capacity.WithRecorder(ctx, c.Capacity)
		ctx = fdbx.WithRetryDeadline(ctx, c.Start.Add(s.Catalog.DB().RetryBudget()))
		var list []Interceptor
		if p := s.interceptors.Load(); p != nil {
			list = *p
		}
		finished := false
		finish := func() {
			if finished {
				return
			}
			finished = true
			c.End = time.Now()
			for i := len(list) - 1; i >= 0; i-- {
				if list[i].After != nil {
					list[i].After(ctx, c)
				}
			}
		}
		defer func() {
			if p := recover(); p != nil {
				if p != http.ErrAbortHandler {
					c.Panic = p
					c.setErr(protocol.NewInternalServerError(""))
				}
				finish()
				panic(p)
			}
		}()

		for _, ic := range list {
			if ic.Before == nil {
				continue
			}
			nctx, berr := ic.Before(ctx, c)
			if nctx != nil {
				ctx = nctx
			}
			if berr != nil {
				err = s.mapError(c, berr)
				finish()
				return nil, err
			}
		}

		out, err = h(ctx, req)
		if err != nil {
			err = s.mapError(c, err)
			finish()
			return nil, err
		}
		body, eerr := protocol.EncodeResult(out)
		if eerr != nil {
			err = s.mapError(c, eerr)
			finish()
			return nil, err
		}
		c.Status, c.ResponseBytes = http.StatusOK, len(body)
		finish()
		return body, nil
	}
}

// mapError records err in c and returns what the protocol layer must send:
// the *protocol.Error itself, RetryExhausted for a spent retry budget, or
// err unchanged for other internal errors (protocol logs them and sends
// InternalServerError).
func (s *Server) mapError(c *Call, err error) error {
	if pe, ok := protocol.AsError(err); ok {
		c.setErr(pe)
		return pe
	}
	c.Cause = err
	var re *fdbx.RetryError
	if errors.As(err, &re) {
		pe := RetryExhausted()
		c.setErr(pe)
		s.Config.Logger.Warn("retry budget spent", "request_id", c.RequestID, "op", c.Operation, "err", err)
		return pe
	}
	c.setErr(protocol.NewInternalServerError(""))
	return err
}

func (c *Call) setErr(pe *protocol.Error) {
	c.Err = pe
	c.Status = pe.Status
	if c.Status == 0 {
		c.Status = http.StatusBadRequest
	}
	if b, err := pe.MarshalJSON(); err == nil {
		c.ResponseBytes = len(b)
	}
}

// tableRefs are the tables and index a request names.
type tableRefs struct {
	tables []string
	index  string
	stmts  []stmtRef // PartiQL requests
}

type stmtRef struct {
	partiql.Ref
	ok bool
}

// extractTables reads the table names of a request body without failing.
func extractTables(body []byte) tableRefs {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return tableRefs{}
	}
	seen := map[string]bool{}
	add := func(name string) {
		if name != "" && !seen[name] {
			seen[name] = true
		}
	}
	str := func(raw json.RawMessage) string {
		var v string
		if json.Unmarshal(raw, &v) != nil {
			return ""
		}
		return v
	}
	var r tableRefs
	if raw, ok := top["TableName"]; ok {
		add(tableFromName(str(raw)))
	}
	if raw, ok := top["RequestItems"]; ok {
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) == nil {
			for name := range m {
				add(tableFromName(name))
			}
		}
	}
	if raw, ok := top["TransactItems"]; ok {
		var items []map[string]json.RawMessage
		if json.Unmarshal(raw, &items) == nil {
			for _, it := range items {
				for _, member := range it { // Put, Update, Delete, ConditionCheck, Get
					var m map[string]json.RawMessage
					if json.Unmarshal(member, &m) == nil {
						if raw, ok := m["TableName"]; ok {
							add(tableFromName(str(raw)))
						}
					}
				}
			}
		}
	}
	for _, k := range []string{"ResourceArn", "StreamArn"} {
		if raw, ok := top[k]; ok {
			add(tableFromARN(str(raw)))
		}
	}
	if raw, ok := top["IndexName"]; ok {
		r.index = str(raw)
	}
	// PartiQL: ExecuteStatement's Statement, the Statement of each member
	// of BatchExecuteStatement (Statements) and ExecuteTransaction
	// (TransactStatements).
	statement := func(raw json.RawMessage) {
		var ref stmtRef
		ref.Ref, ref.ok = partiql.StatementRef(str(raw))
		if ref.ok {
			ref.Table = tableFromName(ref.Table)
			add(ref.Table)
		}
		r.stmts = append(r.stmts, ref)
	}
	if raw, ok := top["Statement"]; ok {
		statement(raw)
		if len(r.stmts) == 1 && r.stmts[0].ok {
			r.index = r.stmts[0].Index
		}
	}
	for _, k := range []string{"Statements", "TransactStatements"} {
		if raw, ok := top[k]; ok {
			var members []map[string]json.RawMessage
			if json.Unmarshal(raw, &members) == nil {
				for _, m := range members {
					statement(m["Statement"])
				}
			}
		}
	}
	for name := range seen {
		r.tables = append(r.tables, name)
	}
	sort.Strings(r.tables)
	return r
}

// tableFromName accepts a table name or a table ARN.
func tableFromName(s string) string {
	if strings.HasPrefix(s, "arn:") {
		return tableFromARN(s)
	}
	return s
}

// tableFromARN returns the table of a table, index or stream ARN
// (arn:aws:dynamodb:<region>:<account>:table/<name>[/stream/<label>|/index/<name>]).
func tableFromARN(arn string) string {
	_, rest, ok := strings.Cut(arn, ":table/")
	if !ok {
		return ""
	}
	name, _, _ := strings.Cut(rest, "/")
	return name
}
