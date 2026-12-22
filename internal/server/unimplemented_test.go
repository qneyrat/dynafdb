package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/server"
)

// TestUnimplementedList checks that unimplemented.go lists exactly the
// operations of the API model that have no handler, and that those answer
// UnknownOperationException.
func TestUnimplementedList(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	defer hs.Close()
	missing := 0
	for _, op := range api.Operations() {
		impl, owner := srv.Implemented(op.Target()), server.PlannedOwner(op.Name)
		switch {
		case impl && owner != "":
			t.Errorf("%s has a handler but unimplemented.go still lists it (%s)", op.Name, owner)
		case !impl && owner == "":
			t.Errorf("%s has no handler and no planned owner in unimplemented.go", op.Name)
		}
		if impl {
			continue
		}
		missing++
		req, _ := http.NewRequest(http.MethodPost, hs.URL, strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", op.Target())
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Type    string `json:"__type"`
			Message string `json:"message"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest || !strings.HasSuffix(body.Type, "#UnknownOperationException") ||
			body.Message != "An unknown operation was requested." {
			t.Errorf("%s: %d %s %q, want 400 UnknownOperationException", op.Name, resp.StatusCode, body.Type, body.Message)
		}
	}
	t.Logf("%d operations without a handler", missing)
}
