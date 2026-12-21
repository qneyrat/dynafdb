package streams_test

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/streams"
)

type testEnv struct {
	db  *fdbx.DB
	cat *catalog.Catalog
	eng *engine.Engine
	srv *server.Server
	reg *jobs.Registry
	url string
	// svc is a second streams service on the same cell (same
	// configuration), for Split and PurgeTable.
	svc *streams.Service
}

// newServer starts a full server (every feature) on a private root.
func newServer(t *testing.T, cc catalog.Config, sc streams.Config) *testEnv {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, cc)
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(cat)
	reg := jobs.NewRegistry()
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Jobs: reg, Streams: sc}, cat, eng)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	svc, err := streams.New(ctx, cat, sc)
	if err != nil {
		t.Fatal(err)
	}
	return &testEnv{db: db, cat: cat, eng: eng, srv: srv, reg: reg, url: hs.URL, svc: svc}
}
