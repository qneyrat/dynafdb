package migrate_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// The second cell runs on a second FDB cluster when DYNAFDB_TEST_CLUSTER2
// names its cluster file (scripts/dev-fdb-solo start), on the shared
// cluster otherwise (another root). The fallback is logged by every test
// that takes it rather than skipped: a move between two roots of one
// cluster runs every step (copy, rounds, fence, drain, publish), but the
// target's commit versions then follow the source's, so what only two
// clusters exercise (streams' Gen.SeqOffset above zero, two journals'
// unrelated versionstamps) goes unchecked, and the log says so.
func cluster2(t testing.TB) *fdbx.DB {
	if f := os.Getenv("DYNAFDB_TEST_CLUSTER2"); f != "" {
		return fdbtest.OpenCluster(t, f)
	}
	t.Log("DYNAFDB_TEST_CLUSTER2 unset: cell b runs on the shared cluster (another root), not on a second cluster; cross-cluster versions are not exercised")
	return fdbtest.Open(t)
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type testCell struct {
	name   string
	db     *fdbx.DB
	srv    *server.Server
	queue  *jobs.Queue
	reg    *jobs.Registry
	cancel context.CancelFunc
	done   chan struct{}
}

func newTestCell(t testing.TB, name string, db *fdbx.DB, cfg server.Config) *testCell {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	q, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	reg := jobs.NewRegistry()
	cfg.Logger, cfg.Jobs = quiet, reg
	srv, err := server.New(cfg, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	return &testCell{name: name, db: db, srv: srv, queue: q, reg: reg}
}

// start runs the cell's job runner (after the migrator registered its
// handlers); stop kills it, as a crash would.
func (c *testCell) start(t testing.TB) {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel, c.done = cancel, make(chan struct{})
	go func() {
		defer close(c.done)
		_ = (&jobs.Runner{Queue: c.queue, Registry: c.reg, Concurrency: 4, Lease: 2 * time.Second, Poll: 50 * time.Millisecond, Logger: quiet}).Run(ctx)
	}()
	t.Cleanup(c.stop)
}

func (c *testCell) stop() {
	if c.cancel != nil {
		c.cancel()
		<-c.done
		c.cancel = nil
	}
}

type env struct {
	a, b   *testCell
	global *fdbx.DB
	dir    *placement.Directory
	router *placement.Router
	m      *migrate.Migrator
	url    string
}

type envOpts struct {
	cfg    server.Config
	mcfg   func(*migrate.Config)
	policy placement.Policy
	noRun  bool // do not start the supervisor loop
}

func newEnv(t testing.TB, o envOpts) *env {
	t.Helper()
	return newEnvOn(t, fdbtest.Open(t), cluster2(t), o)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func newEnvOn(t testing.TB, da, db *fdbx.DB, o envOpts) *env {
	t.Helper()
	ctx := context.Background()
	g := fdbtest.Open(t)
	dir, err := placement.OpenDirectory(ctx, g)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{global: g, dir: dir}
	e.a = newTestCell(t, "a", da, o.cfg)
	e.b = newTestCell(t, "b", db, o.cfg)
	p := o.policy
	if p == nil {
		p = placement.First{}
	}
	e.router, err = placement.New(ctx, placement.Config{Cells: []placement.Cell{{Name: "a", Server: e.a.srv}, {Name: "b", Server: e.b.srv}},
		Directory: dir, Policy: p, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	mc := migrate.Config{Router: e.router, Logger: quiet,
		Cells: []migrate.Cell{{Name: "a", Server: e.a.srv, Queue: e.a.queue, Registry: e.a.reg}, {Name: "b", Server: e.b.srv, Queue: e.b.queue, Registry: e.b.reg}},
		Lease: 3 * time.Second, Poll: 50 * time.Millisecond, CleanupGrace: time.Second, CleanupEvery: time.Second, ReclaimAfter: time.Second,
		StepItems: 200, StepRecords: 200, LagRecords: 50}
	if o.mcfg != nil {
		o.mcfg(&mc)
	}
	e.m, err = migrate.New(ctx, mc)
	if err != nil {
		t.Fatal(err)
	}
	e.m.Register()
	e.a.start(t)
	e.b.start(t)
	if !o.noRun {
		rctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); _ = e.m.Run(rctx) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	hs := httptest.NewServer(e.router)
	t.Cleanup(hs.Close)
	e.url = hs.URL
	return e
}

var client = &http.Client{Timeout: 60 * time.Second}

// call sends one JSON 1.0 request; it returns the status and the decoded
// body.
func call(t testing.TB, url, op string, body any) (int, map[string]any) {
	t.Helper()
	st, m, err := tryCall(url, op, body)
	if err != nil {
		t.Fatal(err)
	}
	return st, m
}

func tryCall(url, op string, body any) (int, map[string]any, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, nil, err
	}
	svc := protocol.TargetPrefixDynamoDB
	switch op {
	case "ListStreams", "DescribeStream", "GetShardIterator", "GetRecords":
		svc = protocol.TargetPrefixStreams
	}
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", svc+op)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return resp.StatusCode, nil, fmt.Errorf("%s: bad body %q", op, raw)
	}
	return resp.StatusCode, m, nil
}

func must(t testing.TB, url, op string, body any) map[string]any {
	t.Helper()
	st, m := call(t, url, op, body)
	if st != 200 {
		t.Fatalf("%s %v: %d %v", op, body, st, m)
	}
	return m
}

func errName(m map[string]any) string {
	s, _ := m["__type"].(string)
	if i := strings.LastIndexByte(s, '#'); i >= 0 {
		return s[i+1:]
	}
	return s
}

func S(v string) map[string]any { return map[string]any{"S": v} }
func N(v int) map[string]any    { return map[string]any{"N": fmt.Sprint(v)} }

// tableBody is a table with a sort key, an LSI, a GSI, a stream.
func tableBody(name string) map[string]any {
	return map[string]any{
		"TableName": name,
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "pk", "AttributeType": "S"},
			map[string]any{"AttributeName": "sk", "AttributeType": "N"},
			map[string]any{"AttributeName": "g", "AttributeType": "S"},
			map[string]any{"AttributeName": "l", "AttributeType": "N"},
		},
		"KeySchema": []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}, map[string]any{"AttributeName": "sk", "KeyType": "RANGE"}},
		"LocalSecondaryIndexes": []any{map[string]any{"IndexName": "byL",
			"KeySchema":  []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}, map[string]any{"AttributeName": "l", "KeyType": "RANGE"}},
			"Projection": map[string]any{"ProjectionType": "ALL"}}},
		"GlobalSecondaryIndexes": []any{map[string]any{"IndexName": "byG",
			"KeySchema":  []any{map[string]any{"AttributeName": "g", "KeyType": "HASH"}, map[string]any{"AttributeName": "sk", "KeyType": "RANGE"}},
			"Projection": map[string]any{"ProjectionType": "ALL"}}},
		"BillingMode":         "PAY_PER_REQUEST",
		"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
		"Tags":                []any{map[string]any{"Key": "team", "Value": "p6"}},
	}
}

func cellOf(t testing.TB, d *placement.Directory, name string) *placement.Entry {
	t.Helper()
	e, err := d.Get(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// migrateNow moves table to cell to and fails the test unless it ends DONE.
func (e *env) migrateNow(t testing.TB, table, to string) *migrate.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	r, err := e.m.Migrate(ctx, table, to)
	if err != nil {
		t.Fatalf("migrate %s to %s: %v (%+v)", table, to, err, r)
	}
	if r.State != migrate.StateDone {
		t.Fatalf("migrate %s to %s: %s %q", table, to, r.State, r.Error)
	}
	return r
}
