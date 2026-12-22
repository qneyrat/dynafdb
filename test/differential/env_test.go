package differential

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// oracleURL is DynamoDB Local as seen from the dev container (the host's
// gateway); DYNAFDB_ORACLE overrides it.
func oracleURL() string {
	if u := os.Getenv("DYNAFDB_ORACLE"); u != "" {
		return u
	}
	return "http://192.168.64.1:8001"
}

// oracleSide returns DynamoDB Local, or skips the test when it does not
// answer ListTables; with DYNAFDB_REQUIRE_ORACLE=1 (CI, a run meant to
// compare) the test fails instead, so that a run without the oracle is
// never mistaken for a pass.
func oracleSide(t testing.TB) *Side {
	t.Helper()
	s := &Side{Name: "oracle", URL: oracleURL(), HTTP: &http.Client{Timeout: 60 * time.Second}}
	r := s.Call(context.Background(), "ListTables", map[string]any{"Limit": 1})
	if r.Err != nil || r.Status != 200 {
		why := fmt.Sprintf("DynamoDB Local (the oracle) unreachable at %s (DYNAFDB_ORACLE overrides it): ListTables answered status %d, error %v", s.URL, r.Status, r.Err)
		if os.Getenv("DYNAFDB_REQUIRE_ORACLE") == "1" {
			t.Fatalf("%s; DYNAFDB_REQUIRE_ORACLE=1 makes this a failure", why)
		}
		t.Skipf("SKIPPED, nothing compared: %s; set DYNAFDB_REQUIRE_ORACLE=1 to fail instead", why)
	}
	return s
}

// server is an in-process dynafdb on a private FDB root, with a worker
// running background jobs (GSI backfill, TTL sweep, drops).
type testServer struct {
	Side *Side
	DB   *fdbx.DB
	Cat  *catalog.Catalog
	stop func()
}

type serverOpts struct {
	Shards         int
	TTLSweepEvery  time.Duration
	Workers        int
	SplitThreshold int64
}

func newServer(t testing.TB, o serverOpts) *testServer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	queue, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = queue
	eng := engine.New(cat)
	reg := jobs.NewRegistry()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if os.Getenv("DIFF_LOG") != "" {
		log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	if o.Workers == 0 {
		o.Workers = 4
	}
	srv, err := server.New(server.Config{Auth: server.AuthNone, Logger: log, Jobs: reg, TTLSweepEvery: o.TTLSweepEvery,
		Streams: streams.Config{Shards: o.Shards, SplitThreshold: o.SplitThreshold}}, cat, eng)
	if err != nil {
		t.Fatal(err)
	}
	runner := &jobs.Runner{Queue: queue, Registry: reg, Concurrency: o.Workers, Poll: 50 * time.Millisecond, Logger: log}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("runner: %v", err)
		}
	}()
	hs := httptest.NewServer(srv)
	tr := &http.Transport{MaxIdleConnsPerHost: 64}
	ts := &testServer{Side: &Side{Name: "dynafdb", URL: hs.URL, HTTP: &http.Client{Transport: tr, Timeout: 60 * time.Second}}, DB: db, Cat: cat}
	stopped := false
	ts.stop = func() {
		if stopped {
			return
		}
		stopped = true
		tr.CloseIdleConnections()
		hs.Close()
		cancel()
		<-done
	}
	t.Cleanup(ts.stop)
	return ts
}
