package placement_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/placement"
)

// BenchmarkGetItem compares a GetItem served by a cell's server directly
// and through a router over that one cell (in process, no network): the
// difference is the cost of routing (body scan for the table, cached
// placement, dispatch).
//
//	scripts/dgo test -run XXX -bench GetItem -benchtime 3000x ./internal/placement/
func BenchmarkGetItem(b *testing.B) {
	srv := newCell(b, fdbtest.Open(b))
	dir, err := placement.OpenDirectory(context.Background(), fdbtest.Open(b))
	if err != nil {
		b.Fatal(err)
	}
	r, err := placement.New(context.Background(), placement.Config{Cells: []placement.Cell{{Name: "only", Server: srv}}, Directory: dir, Logger: quiet})
	if err != nil {
		b.Fatal(err)
	}
	do := func(h http.Handler, op string, body any) int {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	if do(r, "CreateTable", createBody("bench-t", false)) != 200 || do(r, "PutItem", map[string]any{"TableName": "bench-t", "Item": item("p", 1, "v")}) != 200 {
		b.Fatal("setup")
	}
	get := map[string]any{"TableName": "bench-t", "Key": key("p", 1)}
	for _, c := range []struct {
		name string
		h    http.Handler
	}{{"direct", srv}, {"router", r}, {"direct", srv}, {"router", r}} {
		b.Run(c.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if do(c.h, "GetItem", get) != 200 {
					b.Fatal("GetItem")
				}
			}
		})
	}
}
