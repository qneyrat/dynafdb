package placement_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// TestBatchStatementShareError: the share of a BatchExecuteStatement that
// a secondary cell answers with an error, after the primary's statements
// ran. A server error (here the 503 of a spent retry budget, which exec
// returns after it ran some statements of the share) fails the whole
// request when the share holds writes: answered as failed statements, the
// writes would be run again by the client over the writes made since
// (review C6). A client error (throttling, here) is answered per statement,
// as is any error of a share of reads.
func TestBatchStatementShareError(t *testing.T) {
	c := newCells(t)
	_, url := c.router(t, placement.RoundRobin{})
	must(t, url, "CreateTable", createBody("bs-one", false))
	must(t, url, "CreateTable", createBody("bs-two", false))
	srv := map[string]*server.Server{"a": c.a, "b": c.b}
	one, two := cellOf(t, c.dir, "bs-one"), cellOf(t, c.dir, "bs-two")
	if one == two {
		t.Fatal("expected two cells")
	}
	for _, n := range []string{"bs-one", "bs-two"} {
		must(t, url, "PutItem", map[string]any{"TableName": n, "Item": item("p", 1, "v0")})
	}
	var fail atomic.Pointer[protocol.Error]
	srv[two].Intercept(server.Interceptor{Name: "test-share-error", Before: func(ctx context.Context, call *server.Call) (context.Context, error) {
		if pe := fail.Load(); pe != nil && call.Operation == "BatchExecuteStatement" {
			return nil, pe
		}
		return nil, nil
	}})
	writes := map[string]any{"Statements": []any{
		map[string]any{"Statement": `UPDATE "bs-one" SET v = 'x' WHERE pk = 'p' AND sk = 1`},
		map[string]any{"Statement": `UPDATE "bs-two" SET v = 'y' WHERE pk = 'p' AND sk = 1`}}}
	reads := map[string]any{"Statements": []any{
		map[string]any{"Statement": `SELECT * FROM "bs-one" WHERE pk = 'p' AND sk = 1`},
		map[string]any{"Statement": `SELECT * FROM "bs-two" WHERE pk = 'p' AND sk = 1`}}}
	perStatement := func(what string, m map[string]any) {
		t.Helper()
		rs := m["Responses"].([]any)
		if rs[0].(map[string]any)["Error"] != nil || rs[1].(map[string]any)["Error"] == nil {
			t.Fatalf("%s: %v; want the second statement failed alone", what, m)
		}
	}

	fail.Store(protocol.NewServiceUnavailable(""))
	if st, m := call(t, url, "BatchExecuteStatement", writes); st != 503 || errName(m) != "ServiceUnavailable" {
		t.Fatalf("writes, 503 share: %d %v; want 503 for the request", st, m)
	}
	perStatement("reads, 503 share", must(t, url, "BatchExecuteStatement", reads))

	fail.Store(protocol.NewThrottlingException(""))
	perStatement("writes, throttled share", must(t, url, "BatchExecuteStatement", writes))

	fail.Store(nil)
	m := must(t, url, "BatchExecuteStatement", writes)
	for _, r := range m["Responses"].([]any) {
		if r.(map[string]any)["Error"] != nil {
			t.Fatalf("writes without fault: %v", m)
		}
	}
}
