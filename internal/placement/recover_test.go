package placement

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/partiql/exec"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// fakeCell is a cell whose handlers are h (no catalog: the functions
// under test only Dispatch).
func fakeCell(name string, h map[string]protocol.Handler) *cellRef {
	p := protocol.NewServer(protocol.Config{})
	for op, f := range h {
		p.Register(protocol.TargetPrefixDynamoDB+op, f)
	}
	return &cellRef{name: name, srv: &server.Server{Proto: p}}
}

func fakeRouter(cells ...*cellRef) *Router {
	return &Router{cells: cells, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func fakeRequest(op string, body string) *protocol.Request {
	return &protocol.Request{Service: protocol.ServiceDynamoDB, Target: protocol.TargetPrefixDynamoDB + op, Operation: op, Body: []byte(body)}
}

func answer(body string) protocol.Handler {
	return func(context.Context, *protocol.Request) (any, error) { return []byte(body), nil }
}

func boom(context.Context, *protocol.Request) (any, error) { panic("boom") }

func isInternal(err error) bool { return protocol.IsError(err, "InternalServerError") }

// TestFanoutRecovers: a cell's handler that panics during a listing
// (fanout, one goroutine per cell) makes the request InternalServerError
// instead of killing the process.
func TestFanoutRecovers(t *testing.T) {
	r := fakeRouter(
		fakeCell("a", map[string]protocol.Handler{"ListTables": answer(`{"TableNames":["x"]}`)}),
		fakeCell("b", map[string]protocol.Handler{"ListTables": boom}),
	)
	out, err := r.listTables(context.Background(), fakeRequest("ListTables", `{}`))
	if !isInternal(err) {
		t.Fatalf("ListTables with a panicking cell: %v, %v; want InternalServerError", out, err)
	}
}

// TestParallelRecovers: same for the shares of a split batch.
func TestParallelRecovers(t *testing.T) {
	a := fakeCell("a", map[string]protocol.Handler{"BatchGetItem": answer(`{"Responses":{}}`)})
	b := fakeCell("b", map[string]protocol.Handler{"BatchGetItem": boom})
	r := fakeRouter(a, b)
	parts := []*part{{c: a}, {c: b}}
	subs := []*protocol.Request{fakeRequest("BatchGetItem", `{}`), fakeRequest("BatchGetItem", `{}`)}
	outs, errs, err := r.parallel(context.Background(), parts, subs)
	if !isInternal(err) {
		t.Fatalf("parallel with a panicking share: %v", err)
	}
	if errs[0] != nil || string(asBytes(outs[0])) != `{"Responses":{}}` || !isInternal(errs[1]) {
		t.Fatalf("shares: %v %v", outs, errs)
	}
}

// TestSplitBatchPanicNotUnprocessed: a share that panics while running
// (after every share validated) may have committed: the request answers
// InternalServerError, never 200 with that share in UnprocessedItems
// (which a client resends).
func TestSplitBatchPanicNotUnprocessed(t *testing.T) {
	runs := 0
	a := fakeCell("a", map[string]protocol.Handler{"BatchWriteItem": func(ctx context.Context, _ *protocol.Request) (any, error) {
		if !engine.ValidateOnly(ctx) {
			runs++
		}
		return []byte(`{"UnprocessedItems":{}}`), nil
	}})
	b := fakeCell("b", map[string]protocol.Handler{"BatchWriteItem": func(ctx context.Context, _ *protocol.Request) (any, error) {
		if engine.ValidateOnly(ctx) {
			return []byte(`{}`), nil
		}
		panic("boom after commit")
	}})
	r := fakeRouter(a, b)
	body := `{"RequestItems":{"ta":[{"PutRequest":{"Item":{"pk":{"S":"1"}}}}],"tb":[{"PutRequest":{"Item":{"pk":{"S":"2"}}}}]}}`
	req := fakeRequest("BatchWriteItem", body)
	var top, items map[string]json.RawMessage
	if err := json.Unmarshal(req.Body, &top); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(top["RequestItems"], &items); err != nil {
		t.Fatal(err)
	}
	out, err := r.splitBatch(context.Background(), req, top, items, []*part{{c: a, keys: []string{"ta"}}, {c: b, keys: []string{"tb"}}})
	if !isInternal(err) {
		t.Fatalf("split batch with a share that panicked: %s, %v; want InternalServerError", asBytes(out), err)
	}
	if runs != 1 {
		t.Fatalf("share a ran %d times", runs)
	}
}

// TestStatementTableTooLong: the routers parse a raw statement before the
// request checks (C5: a few MiB of nested parentheses overflowed the
// stack). partiql.Parse refuses a statement longer than any request can
// carry (32768 bytes) before lexing it: it names no table, and the default
// cell answers its validation error. A statement just past the 8192
// characters still names its table: the cell it goes to answers the same
// ValidationException.
func TestStatementTableTooLong(t *testing.T) {
	head := "SELECT * FROM t WHERE a = 1"
	ok := head + strings.Repeat(" OR a = 1", (exec.MaxStatementLength-len(head))/9)
	if got := statementTable(ok); got != "t" {
		t.Fatalf("statement of %d characters: table %q", len(ok), got)
	}
	over := ok + strings.Repeat(" OR a = 1", 2)
	if got := statementTable(over); got != "t" {
		t.Fatalf("statement of %d characters: table %q, want t", len(over), got)
	}
	long := head + strings.Repeat(" OR a = 1", 4*exec.MaxStatementLength/9+1)
	if got := statementTable(long); got != "" {
		t.Fatalf("statement of %d bytes: table %q, want none", len(long), got)
	}
	tables, ok2 := transactionStatementTables([]byte(`{"TransactStatements":[{"Statement":` + quote(long) + `},{"Statement":"SELECT * FROM u WHERE a = 1"}]}`))
	if !ok2 || len(tables) != 1 || tables[0] != "u" {
		t.Fatalf("transaction tables: %v %v", tables, ok2)
	}
	deep := "SELECT * FROM t WHERE " + strings.Repeat("(", 1<<20) + "a" + strings.Repeat(")", 1<<20)
	if got := statementTable(deep); got != "" {
		t.Fatalf("deep statement: table %q", got)
	}
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
