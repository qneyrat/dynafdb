package obs_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/obs"
	"github.com/qneyrat/dynafdb/internal/obs/otlp"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

type env struct {
	t      *testing.T
	db     *fdbx.DB
	cat    *catalog.Catalog
	queue  *jobs.Queue
	reg    *jobs.Registry
	o      *obs.Obs
	url    string
	admin  string
	logBuf *syncBuffer
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type envOpts struct {
	maxTables int
	tracer    *otlp.Tracer
	extra     []server.Interceptor
	throttle  bool
}

func newEnv(t *testing.T, opts envOpts) *env {
	t.Helper()
	ctx := context.Background()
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
	buf := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	o := obs.New(obs.Config{Logger: log, MaxTables: opts.maxTables, Tracer: opts.tracer})
	o.WatchDB(db)
	o.WatchCatalog(cat)
	reg := jobs.NewRegistry()
	ics := append([]server.Interceptor{o.Interceptor()}, opts.extra...)
	cfg := server.Config{Logger: log, Metrics: o.Metrics(), Interceptors: ics, Jobs: reg}
	if opts.throttle {
		tctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel) // before fdbtest's cleanup: the heartbeat stops first
		cfg.Throttle = &throttle.Config{Context: tctx, Logger: log}
	}
	srv, err := server.New(cfg, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	o.WatchThrottle(srv.Throttler())
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	as := httptest.NewServer(o.Handler(&obs.Readiness{DB: db.FDB, Catalog: cat}))
	t.Cleanup(as.Close)
	return &env{t: t, db: db, cat: cat, queue: queue, reg: reg, o: o, url: hs.URL, admin: as.URL, logBuf: buf}
}

// call sends a DynamoDB request; it returns the status and the decoded
// body.
func (e *env) call(op, body string, hdr ...string) (int, map[string]any) {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	return resp.StatusCode, m
}

func (e *env) must(op, body string) map[string]any {
	e.t.Helper()
	st, m := e.call(op, body)
	if st != 200 {
		e.t.Fatalf("%s: %d %v", op, st, m)
	}
	return m
}

// scrape returns the series of /metrics: "name{labels}" -> value, labels
// as the text format prints them (sorted by name).
func (e *env) scrape() map[string]float64 {
	e.t.Helper()
	resp, err := http.Get(e.admin + "/metrics")
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		e.t.Fatalf("/metrics: %d", resp.StatusCode)
	}
	out := map[string]float64{}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			e.t.Fatalf("bad line %q", line)
		}
		out[line[:i]] = v
	}
	return out
}

func createTable(e *env, name string, extra string) {
	e.t.Helper()
	defs := `{"AttributeName":"pk","AttributeType":"S"}`
	if strings.Contains(extra, "GlobalSecondaryIndexes") {
		defs += `,{"AttributeName":"g","AttributeType":"S"}`
	}
	e.must("CreateTable", fmt.Sprintf(`{"TableName":%q,"BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[%s],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]%s}`, name, defs, extra))
}

const gsi = `,"GlobalSecondaryIndexes":[{"IndexName":"byG","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]`

func units(m map[string]any) (table float64, idx map[string]float64) {
	idx = map[string]float64{}
	add := func(cc map[string]any) {
		if t, ok := cc["Table"].(map[string]any); ok {
			table += t["CapacityUnits"].(float64)
		} else if u, ok := cc["CapacityUnits"].(float64); ok { // TOTAL
			table += u
		}
		if g, ok := cc["GlobalSecondaryIndexes"].(map[string]any); ok {
			for k, v := range g {
				idx[k] += v.(map[string]any)["CapacityUnits"].(float64)
			}
		}
	}
	switch cc := m["ConsumedCapacity"].(type) {
	case map[string]any:
		add(cc)
	case []any:
		for _, c := range cc {
			add(c.(map[string]any))
		}
	}
	return table, idx
}

// TestMetricsAfterRequests checks the scraped values against what the
// requests did and what DynamoDB's ConsumedCapacity said.
func TestMetricsAfterRequests(t *testing.T) {
	e := newEnv(t, envOpts{})
	createTable(e, "obs_t1", gsi)
	var wTable, rTable, wGSI float64
	var putBytes int
	for i := range 3 {
		body := fmt.Sprintf(`{"TableName":"obs_t1","Item":{"pk":{"S":"k%d"},"g":{"S":"x"},"v":{"S":%q}},"ReturnConsumedCapacity":"INDEXES"}`, i, strings.Repeat("v", 1500*i))
		putBytes += len(body)
		tb, ix := units(e.must("PutItem", body))
		wTable += tb
		wGSI += ix["byG"]
	}
	// A failed condition consumes write units too.
	body := `{"TableName":"obs_t1","Item":{"pk":{"S":"k0"}},"ConditionExpression":"attribute_not_exists(pk)","ReturnConsumedCapacity":"INDEXES"}`
	putBytes += len(body)
	if st, m := e.call("PutItem", body); st != 400 || m["__type"] != "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException" {
		t.Fatalf("conditional put: %d %v", st, m)
	}
	wTable++ // not returned with the error: 1 WCU (item under 1 KB), as recorded by the engine
	tb, _ := units(e.must("GetItem", `{"TableName":"obs_t1","Key":{"pk":{"S":"k2"}},"ReturnConsumedCapacity":"TOTAL"}`))
	rTable += tb
	tb, _ = units(e.must("Query", `{"TableName":"obs_t1","KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"k1"}},"ReturnConsumedCapacity":"TOTAL"}`))
	rTable += tb
	// Unknown target: refused before any handler, seen by protocol.Metrics.
	req, _ := http.NewRequest(http.MethodPost, e.url, strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.NoSuchOperation")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	m := e.scrape()
	want := map[string]float64{
		`dynafdb_requests_total{error="",operation="PutItem",status="200"}`:                                3,
		`dynafdb_requests_total{error="ConditionalCheckFailedException",operation="PutItem",status="400"}`: 1,
		`dynafdb_requests_total{error="",operation="CreateTable",status="200"}`:                            1,
		`dynafdb_requests_total{error="",operation="GetItem",status="200"}`:                                1,
		`dynafdb_requests_total{error="",operation="Query",status="200"}`:                                  1,
		`dynafdb_requests_total{error="UnknownOperationException",operation="unknown",status="400"}`:       1,
		`dynafdb_request_duration_seconds_count{operation="PutItem"}`:                                      4,
		`dynafdb_request_bytes_total{operation="PutItem"}`:                                                 float64(putBytes),
		`dynafdb_consumed_capacity_units_total{index="",kind="write",table="obs_t1"}`:                      wTable,
		`dynafdb_consumed_capacity_units_total{index="byG",kind="write",table="obs_t1"}`:                   wGSI,
		`dynafdb_consumed_capacity_units_total{index="",kind="read",table="obs_t1"}`:                       rTable,
		`dynafdb_requests_in_flight`:                                        0,
		`dynafdb_catalog_cache_lookups_total{result="hit"}`:                 -1, // > 0
		`dynafdb_fdb_commits_total`:                                         -1,
		`dynafdb_fdb_loops_total`:                                           -1,
		`dynafdb_fdb_commit_duration_seconds_count{result="ok"}`:            -1,
		`dynafdb_fdb_transaction_bytes_count`:                               -1,
		`dynafdb_fdb_loop_duration_seconds_count{result="ok",type="write"}`: -1,
		`go_goroutines`:                 -1,
		`process_resident_memory_bytes`: -1,
	}
	if wTable != 7 || wGSI != 6 || rTable != 1 { // 1+2+3 WCU, +1 failed; reads 0.5+0.5
		t.Errorf("returned units: write %v gsi %v read %v", wTable, wGSI, rTable)
	}
	for k, v := range want {
		got, ok := m[k]
		switch {
		case !ok:
			t.Errorf("missing %s", k)
		case v < 0 && got <= 0:
			t.Errorf("%s = %v, want > 0", k, got)
		case v >= 0 && got != v:
			t.Errorf("%s = %v, want %v", k, got, v)
		}
	}
	if m[`dynafdb_response_bytes_total{operation="GetItem"}`] <= 0 {
		t.Error("no response bytes for GetItem")
	}
	// The commit size histogram saw the 3 KB item.
	if m[`dynafdb_fdb_transaction_bytes_sum`] < 3000 {
		t.Errorf("transaction bytes sum = %v", m[`dynafdb_fdb_transaction_bytes_sum`])
	}

	// One debug line per request with its ID; a 500 is logged at error
	// with its cause (protocol package).
	logs := e.logBuf.String()
	if !strings.Contains(logs, `level=DEBUG msg=request request_id=`) || !strings.Contains(logs, `op=PutItem status=400`) {
		t.Errorf("request lines missing:\n%s", logs)
	}
}

// Internal errors: a 500 is logged at error level with its cause and the
// request ID, and counted.
func TestInternalErrorLogged(t *testing.T) {
	boom := server.Interceptor{Name: "boom", Order: server.InterceptAdmit, Before: func(ctx context.Context, c *server.Call) (context.Context, error) {
		if c.Operation == "DescribeLimits" {
			return nil, errors.New("disk on fire")
		}
		return nil, nil
	}}
	e := newEnv(t, envOpts{extra: []server.Interceptor{boom}})
	st, _ := e.call("DescribeLimits", "{}")
	if st != 500 {
		t.Fatalf("status %d", st)
	}
	logs := e.logBuf.String()
	found := false
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "level=ERROR") && strings.Contains(l, `msg="internal error"`) && strings.Contains(l, `err="disk on fire"`) && strings.Contains(l, "request_id=") {
			found = true
		}
	}
	if !found {
		t.Errorf("no error line with the cause:\n%s", logs)
	}
	if v := e.scrape()[`dynafdb_requests_total{error="InternalServerError",operation="DescribeLimits",status="500"}`]; v != 1 {
		t.Errorf("500 count = %v", v)
	}
}

// TestCardinality: beyond MaxTables, tables are "~other"; names of tables
// that do not exist never become labels.
func TestCardinality(t *testing.T) {
	throttle := server.Interceptor{Name: "fake-throttle", Order: server.InterceptAdmit, Before: func(ctx context.Context, c *server.Call) (context.Context, error) {
		if c.Operation == "GetItem" {
			return nil, protocol.NewProvisionedThroughputExceededException("")
		}
		return nil, nil
	}}
	e := newEnv(t, envOpts{maxTables: 3, extra: []server.Interceptor{throttle}})
	for i := range 5 {
		name := fmt.Sprintf("obs_c%d", i)
		createTable(e, name, "")
		e.must("PutItem", fmt.Sprintf(`{"TableName":%q,"Item":{"pk":{"S":"a"}}}`, name))
	}
	for i := range 50 {
		st, m := e.call("PutItem", fmt.Sprintf(`{"TableName":"garbage_%d","Item":{"pk":{"S":"a"}}}`, i))
		if st != 400 {
			t.Fatalf("%d %v", st, m)
		}
	}
	for _, name := range []string{"obs_c0", "obs_c4", "garbage_x"} {
		if st, _ := e.call("GetItem", fmt.Sprintf(`{"TableName":%q,"Key":{"pk":{"S":"a"}}}`, name)); st != 400 {
			t.Fatalf("throttle: %d", st)
		}
	}
	m := e.scrape()
	tables := map[string]bool{}
	for k := range m {
		if strings.Contains(k, "garbage") {
			t.Errorf("garbage table name in %s", k)
		}
		if i := strings.Index(k, `table="`); i >= 0 {
			rest := k[i+7:]
			tables[rest[:strings.IndexByte(rest, '"')]] = true
		}
	}
	if len(tables) != 4 || !tables[obs.Other] || !tables["obs_c0"] || !tables["obs_c2"] || tables["obs_c3"] {
		t.Errorf("table labels = %v", tables)
	}
	if v := m[`dynafdb_consumed_capacity_units_total{index="",kind="write",table="~other"}`]; v != 2 {
		t.Errorf("other write units = %v", v)
	}
	want := map[string]float64{
		`dynafdb_throttled_requests_total{error="ProvisionedThroughputExceededException",operation="GetItem",table="obs_c0"}`: 1,
		`dynafdb_throttled_requests_total{error="ProvisionedThroughputExceededException",operation="GetItem",table="~other"}`: 2,
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
	// Operations are bounded by the API model: an unknown target is
	// "unknown", never its name.
	for i := range 20 {
		req, _ := http.NewRequest(http.MethodPost, e.url, strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", fmt.Sprintf("DynamoDB_20120810.Bogus%d", i))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	for k := range e.scrape() {
		if strings.Contains(k, "Bogus") {
			t.Errorf("unknown operation name in %s", k)
		}
	}
}

func TestReadyz(t *testing.T) {
	e := newEnv(t, envOpts{})
	get := func(url string) (int, string) {
		resp, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if st, b := get(e.admin + "/readyz"); st != 200 || b != "ok\n" {
		t.Fatalf("readyz: %d %q", st, b)
	}
	if st, _ := get(e.admin + "/healthz"); st != 200 {
		t.Fatalf("healthz: %d", st)
	}
	if st, b := get(e.admin + "/debug/pprof/heap?debug=1"); st != 200 || b == "" {
		t.Fatalf("pprof: %d", st)
	}
	if m := e.scrape(); m["dynafdb_ready"] != 1 {
		t.Errorf("dynafdb_ready = %v", m["dynafdb_ready"])
	}

	// A cluster file naming a coordinator nobody listens on: FDB is
	// unreachable, readyz answers 503 within the check's timeout.
	cf := filepath.Join(t.TempDir(), "bad.cluster")
	if err := os.WriteFile(cf, []byte("bad:bad@127.0.0.1:1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bad, err := fdb.OpenDatabase(cf)
	if err != nil {
		t.Fatal(err)
	}
	r := &obs.Readiness{DB: bad, Catalog: e.cat, Timeout: 500 * time.Millisecond}
	as := httptest.NewServer(e.o.Handler(r))
	defer as.Close()
	start := time.Now()
	st, b := get(as.URL + "/readyz")
	if st != 503 || !strings.HasPrefix(b, "not ready: ") {
		t.Fatalf("unreachable FDB: %d %q", st, b)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("readyz took %v", d)
	}
	t.Logf("unreachable: %q in %v", b, time.Since(start).Round(time.Millisecond))
	// Cached: a second probe right away does not wait again.
	start = time.Now()
	if st, _ := get(as.URL + "/readyz"); st != 503 || time.Since(start) > 200*time.Millisecond {
		t.Errorf("second probe: %d in %v", st, time.Since(start))
	}
	if st, _ := get(as.URL + "/healthz"); st != 200 {
		t.Errorf("healthz with FDB down: %d", st)
	}

	good := &obs.Readiness{DB: e.db.FDB, Catalog: e.cat}
	good.SetDraining()
	ds := httptest.NewServer(e.o.Handler(good))
	defer ds.Close()
	if st, b := get(ds.URL + "/readyz"); st != 503 || b != "not ready: draining\n" {
		t.Errorf("draining: %d %q", st, b)
	}
}

// TestRealThrottle: the throttle package's refusals (single writes and
// transactions) are counted per table, and its decisions exported.
func TestRealThrottle(t *testing.T) {
	e := newEnv(t, envOpts{throttle: true})
	e.must("CreateTable", `{"TableName":"obs_thr","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}`)
	refused := 0
	for i := range 20 {
		st, m := e.call("PutItem", fmt.Sprintf(`{"TableName":"obs_thr","Item":{"pk":{"S":"k%d"}}}`, i))
		if st == 400 && strings.HasSuffix(fmt.Sprint(m["__type"]), "#ProvisionedThroughputExceededException") {
			refused++
		} else if st != 200 {
			t.Fatalf("put: %d %v", st, m)
		}
	}
	if refused == 0 {
		t.Fatal("never throttled at 1 WCU")
	}
	st, m := e.call("TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"obs_thr","Item":{"pk":{"S":"tx"}}}}]}`)
	if st != 400 || !strings.HasSuffix(fmt.Sprint(m["__type"]), "#TransactionCanceledException") {
		t.Fatalf("transaction: %d %v", st, m)
	}
	ms := e.scrape()
	want := map[string]float64{
		`dynafdb_throttled_requests_total{error="ProvisionedThroughputExceededException",operation="PutItem",table="obs_thr"}`:  float64(refused),
		`dynafdb_throttled_requests_total{error="TransactionCanceledException",operation="TransactWriteItems",table="obs_thr"}`: 1,
		`dynafdb_throttle_decisions_total{decision="refused"}`:                                                                  float64(refused + 1),
		`dynafdb_throttle_decisions_total{decision="admitted"}`:                                                                 float64(20 - refused),
		`dynafdb_throttle_pods`: 1,
	}
	for k, v := range want {
		if got, ok := ms[k]; !ok || got != v {
			t.Errorf("%s = %v (present %v), want %v", k, got, ok, v)
		}
	}
}

// The cell poller does not take label slots from tables without TTL or
// stream: traffic does.
func TestPollerKeepsLabelsForTraffic(t *testing.T) {
	e := newEnv(t, envOpts{maxTables: 1})
	for i := range 3 {
		createTable(e, fmt.Sprintf("obs_p%d", i), "")
	}
	e.o.WatchCell(obs.CellConfig{DB: e.db, Catalog: e.cat}).Poll(context.Background())
	e.must("PutItem", `{"TableName":"obs_p2","Item":{"pk":{"S":"a"}}}`)
	m := e.scrape()
	if m[`dynafdb_consumed_capacity_units_total{index="",kind="write",table="obs_p2"}`] != 1 {
		t.Errorf("obs_p2 lost its label to the poller: %v", m[`dynafdb_consumed_capacity_units_total{index="",kind="write",table="~other"}`])
	}
}
