package placement_test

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
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/export"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// The second cell runs on a second FDB cluster when DYNAFDB_TEST_CLUSTER2
// names its cluster file (scripts/dev-fdb-solo start; then
// container exec -e DYNAFDB_TEST_CLUSTER2=/tmp/solo-fdb-4700/fdb.cluster ...),
// on the shared cluster otherwise (another root: same routing, one
// cluster). The fallback is logged by every test that takes it rather than
// skipped: what these tests check (routing, splits, moves of names) holds
// on one cluster; only what depends on two clusters (unrelated commit
// versions, a cell unreachable alone) goes unexercised, and the log says
// so.
func cluster2(t *testing.T) *fdbx.DB {
	if f := os.Getenv("DYNAFDB_TEST_CLUSTER2"); f != "" {
		return fdbtest.OpenCluster(t, f)
	}
	t.Log("DYNAFDB_TEST_CLUSTER2 unset: cell b runs on the shared cluster (another root), not on a second cluster")
	return fdbtest.Open(t)
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// newCell builds a complete cell server on db.
// objects is the S3 store of every test cell (exports, imports).
var objects = export.NewMemStore()

func newCell(t testing.TB, db *fdbx.DB) *server.Server {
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
	srv, err := server.New(server.Config{Logger: quiet, Jobs: reg, Export: export.Config{Objects: objects}}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = (&jobs.Runner{Queue: q, Registry: reg, Concurrency: 2, Logger: quiet}).Run(rctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return srv
}

type cells struct {
	a, b   *server.Server
	global *fdbx.DB
	dir    *placement.Directory
}

func newCells(t *testing.T) *cells {
	t.Helper()
	g := fdbtest.Open(t)
	dir, err := placement.OpenDirectory(context.Background(), g)
	if err != nil {
		t.Fatal(err)
	}
	return &cells{a: newCell(t, fdbtest.Open(t)), b: newCell(t, cluster2(t)), global: g, dir: dir}
}

func (c *cells) router(t *testing.T, p placement.Policy, mod ...func(*placement.Config)) (*placement.Router, string) {
	t.Helper()
	cfg := placement.Config{Cells: []placement.Cell{{Name: "a", Server: c.a}, {Name: "b", Server: c.b}},
		Directory: c.dir, Policy: p, Logger: quiet}
	for _, m := range mod {
		m(&cfg)
	}
	r, err := placement.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(r)
	t.Cleanup(hs.Close)
	return r, hs.URL
}

// call sends one JSON 1.0 request; it returns the status and the decoded
// body.
func call(t *testing.T, url, op string, body any) (int, map[string]any) {
	t.Helper()
	return callAs(t, url, "", op, body)
}

// callAs signs (as -auth signed reads it: the access key only) with key
// when it is not empty.
func callAs(t *testing.T, url, key, op string, body any) (int, map[string]any) {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	svc := protocol.TargetPrefixDynamoDB
	switch op {
	case "ListStreams", "DescribeStream", "GetShardIterator", "GetRecords":
		svc = protocol.TargetPrefixStreams
	}
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", svc+op)
	if key != "" {
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+key+"/20261222/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusOK && len(raw) == 0 {
		return resp.StatusCode, nil // TagResource, UntagResource
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("%s: bad body %q", op, raw)
	}
	return resp.StatusCode, m
}

func must(t *testing.T, url, op string, body any) map[string]any {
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

func createBody(name string, stream bool) map[string]any {
	b := map[string]any{
		"TableName":             name,
		"AttributeDefinitions":  []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "sk", "AttributeType": "N"}},
		"KeySchema":             []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}, map[string]any{"AttributeName": "sk", "KeyType": "RANGE"}},
		"ProvisionedThroughput": map[string]any{"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
	}
	if stream {
		b["StreamSpecification"] = map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}
	}
	return b
}

func item(pk string, sk int, v string) map[string]any {
	return map[string]any{"pk": map[string]any{"S": pk}, "sk": map[string]any{"N": fmt.Sprint(sk)}, "v": map[string]any{"S": v}}
}

func key(pk string, sk int) map[string]any {
	return map[string]any{"pk": map[string]any{"S": pk}, "sk": map[string]any{"N": fmt.Sprint(sk)}}
}

func cellOf(t *testing.T, d *placement.Directory, name string) string {
	t.Helper()
	e, err := d.Get(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	if e == nil {
		return ""
	}
	return e.Cell
}

// TestRouting: round robin spreads the tables over two cells (two FDB
// clusters with DYNAFDB_TEST_CLUSTER2); every operation reaches its
// table, listings merge, a dropped name is released and can move.
func TestRouting(t *testing.T) {
	c := newCells(t)
	_, url := c.router(t, placement.RoundRobin{})
	names := []string{"tab-a1", "tab-b2", "tab-c3", "tab-d4", "tab-e5"}
	per := map[string]int{}
	for _, n := range names {
		must(t, url, "CreateTable", createBody(n, false))
		per[cellOf(t, c.dir, n)]++
	}
	if per["a"] == 0 || per["b"] == 0 {
		t.Fatalf("round robin placed %v", per)
	}
	for i, n := range names {
		must(t, url, "PutItem", map[string]any{"TableName": n, "Item": item("p", i, n)})
	}
	for i, n := range names {
		m := must(t, url, "GetItem", map[string]any{"TableName": n, "Key": key("p", i)})
		if got := m["Item"].(map[string]any)["v"].(map[string]any)["S"]; got != n {
			t.Fatalf("GetItem %s: %v", n, m)
		}
	}
	// The table is in exactly one cell.
	for _, n := range names {
		_, okA := c.a.Catalog.Get(context.Background(), n)
		_, okB := c.b.Catalog.Get(context.Background(), n)
		if (okA == nil) == (okB == nil) {
			t.Fatalf("%s: in a %v, in b %v", n, okA == nil, okB == nil)
		}
	}
	// ListTables, one name per page, across cells.
	var listed []string
	start := ""
	for page := 0; page < 10; page++ {
		in := map[string]any{"Limit": 2}
		if start != "" {
			in["ExclusiveStartTableName"] = start
		}
		m := must(t, url, "ListTables", in)
		for _, x := range m["TableNames"].([]any) {
			listed = append(listed, x.(string))
		}
		s, ok := m["LastEvaluatedTableName"].(string)
		if !ok {
			break
		}
		start = s
	}
	if strings.Join(listed, ",") != strings.Join(names, ",") {
		t.Fatalf("ListTables: %v", listed)
	}
	// A second CreateTable of a name is refused by its cell, as with one cell.
	if st, m := call(t, url, "CreateTable", createBody(names[1], false)); st != 400 || errName(m) != "ResourceInUseException" {
		t.Fatalf("duplicate CreateTable: %d %v", st, m)
	}
	// DeleteTable releases the name; recreated, it gets a new epoch.
	e0, _ := c.dir.Get(context.Background(), names[0])
	must(t, url, "DeleteTable", map[string]any{"TableName": names[0]})
	if e, _ := c.dir.Get(context.Background(), names[0]); e != nil {
		t.Fatalf("binding kept after DeleteTable: %+v", e)
	}
	must(t, url, "CreateTable", createBody(names[0], false))
	e1, _ := c.dir.Get(context.Background(), names[0])
	if e1 == nil || e1.Epoch <= e0.Epoch {
		t.Fatalf("rebinding: before %+v after %+v", e0, e1)
	}
	// Unknown table: the default cell's error.
	if st, m := call(t, url, "GetItem", map[string]any{"TableName": "nope-nope", "Key": key("p", 1)}); st != 400 || errName(m) != "ResourceNotFoundException" {
		t.Fatalf("unknown table: %d %v", st, m)
	}
}

// TestBatchesAndTransactions: batches split between cells, transactions
// refused across cells, with the single-cell validation errors first.
func TestBatchesAndTransactions(t *testing.T) {
	c := newCells(t)
	r, url := c.router(t, placement.RoundRobin{})
	must(t, url, "CreateTable", createBody("bt-one", false))
	must(t, url, "CreateTable", createBody("bt-two", false))
	if cellOf(t, c.dir, "bt-one") == cellOf(t, c.dir, "bt-two") {
		t.Fatal("expected two cells")
	}
	var reqs []any
	for i := 0; i < 5; i++ {
		reqs = append(reqs, map[string]any{"PutRequest": map[string]any{"Item": item("p", i, "x")}})
	}
	m := must(t, url, "BatchWriteItem", map[string]any{"RequestItems": map[string]any{"bt-one": reqs, "bt-two": reqs}, "ReturnConsumedCapacity": "TOTAL"})
	if u := m["UnprocessedItems"].(map[string]any); len(u) != 0 {
		t.Fatalf("unprocessed: %v", u)
	}
	if cc := m["ConsumedCapacity"].([]any); len(cc) != 2 {
		t.Fatalf("ConsumedCapacity: %v", cc)
	}
	if r.Stats().Splits.Load() == 0 {
		t.Fatal("no split counted")
	}
	var keys []any
	for i := 0; i < 5; i++ {
		keys = append(keys, key("p", i))
	}
	m = must(t, url, "BatchGetItem", map[string]any{"RequestItems": map[string]any{"bt-one": map[string]any{"Keys": keys}, "bt-two": map[string]any{"Keys": keys}}})
	resp := m["Responses"].(map[string]any)
	if len(resp["bt-one"].([]any)) != 5 || len(resp["bt-two"].([]any)) != 5 {
		t.Fatalf("BatchGetItem: %v", m)
	}
	// A validation error of the share of one cell: nothing written anywhere.
	bad := []any{map[string]any{"PutRequest": map[string]any{"Item": map[string]any{"pk": map[string]any{"S": "only-pk"}}}}}
	good := []any{map[string]any{"PutRequest": map[string]any{"Item": item("new", 1, "y")}}}
	st, em := call(t, url, "BatchWriteItem", map[string]any{"RequestItems": map[string]any{"bt-one": good, "bt-two": bad}})
	if st != 400 || errName(em) != "ValidationException" {
		t.Fatalf("invalid share: %d %v", st, em)
	}
	if g := must(t, url, "GetItem", map[string]any{"TableName": "bt-one", "Key": key("new", 1)}); g["Item"] != nil {
		t.Fatal("the valid share was written although the batch was refused")
	}
	// Too many items: the global check, before the cells.
	var many []any
	for i := 0; i < 26; i++ {
		many = append(many, map[string]any{"PutRequest": map[string]any{"Item": item("m", i, "z")}})
	}
	st, em = call(t, url, "BatchWriteItem", map[string]any{"RequestItems": map[string]any{"bt-one": many[:13], "bt-two": many[13:]}})
	if st != 400 || !strings.Contains(fmt.Sprint(em["message"]), "Too many items") {
		t.Fatalf("26 items: %d %v", st, em)
	}
	// Transactions: one cell fine, two cells refused.
	upd := func(table string) map[string]any {
		return map[string]any{"Update": map[string]any{"TableName": table, "Key": key("p", 1), "UpdateExpression": "SET v = :v",
			"ExpressionAttributeValues": map[string]any{":v": map[string]any{"S": "t"}}}}
	}
	must(t, url, "TransactWriteItems", map[string]any{"TransactItems": []any{upd("bt-one")}})
	st, em = call(t, url, "TransactWriteItems", map[string]any{"TransactItems": []any{upd("bt-one"), upd("bt-two")}})
	if st != 400 || errName(em) != "ValidationException" || !strings.HasPrefix(fmt.Sprint(em["message"]), placement.MsgCrossCellTransaction) {
		t.Fatalf("cross-cell transaction: %d %v", st, em)
	}
	// With a table that does not exist: ResourceNotFound, as one cell.
	st, em = call(t, url, "TransactWriteItems", map[string]any{"TransactItems": []any{upd("bt-one"), upd("bt-missing")}})
	if st != 400 || errName(em) != "ResourceNotFoundException" {
		t.Fatalf("missing table in transaction: %d %v", st, em)
	}
	st, em = call(t, url, "TransactGetItems", map[string]any{"TransactItems": []any{
		map[string]any{"Get": map[string]any{"TableName": "bt-one", "Key": key("p", 1)}},
		map[string]any{"Get": map[string]any{"TableName": "bt-two", "Key": key("p", 1)}}}})
	if st != 400 || !strings.HasPrefix(fmt.Sprint(em["message"]), placement.MsgCrossCellTransaction) {
		t.Fatalf("cross-cell TransactGetItems: %d %v", st, em)
	}
	// PartiQL: statements of two cells in one batch.
	m = must(t, url, "BatchExecuteStatement", map[string]any{"Statements": []any{
		map[string]any{"Statement": `SELECT * FROM "bt-one" WHERE pk = 'p' AND sk = 2`},
		map[string]any{"Statement": `SELECT * FROM "bt-two" WHERE pk = 'p' AND sk = 3`},
		map[string]any{"Statement": `SELECT * FROM "bt-none" WHERE pk = 'p' AND sk = 3`}}})
	rs := m["Responses"].([]any)
	if rs[0].(map[string]any)["Item"] == nil || rs[1].(map[string]any)["Item"] == nil || rs[2].(map[string]any)["Error"] == nil {
		t.Fatalf("BatchExecuteStatement: %v", m)
	}
	st, em = call(t, url, "BatchExecuteStatement", map[string]any{"Statements": []any{
		map[string]any{"Statement": `SELECT * FROM "bt-one" WHERE pk = 'p' AND sk = 2`},
		map[string]any{"Statement": `DELETE FROM "bt-two" WHERE pk = 'p' AND sk = 3`}}})
	if st != 400 || fmt.Sprint(em["message"]) != "Read and write requests together in the same batch is not supported." {
		t.Fatalf("mixed batch across cells: %d %v", st, em)
	}
	// Duplicates among a secondary cell's statements: answered per
	// statement, the primary's statements ran (known difference, doc.go).
	m = must(t, url, "BatchExecuteStatement", map[string]any{"Statements": []any{
		map[string]any{"Statement": `UPDATE "bt-one" SET v = 'd1' WHERE pk = 'p' AND sk = 3`},
		map[string]any{"Statement": `UPDATE "bt-two" SET v = 'd2' WHERE pk = 'p' AND sk = 3`},
		map[string]any{"Statement": `UPDATE "bt-two" SET v = 'd3' WHERE pk = 'p' AND sk = 3`}}})
	rs = m["Responses"].([]any)
	if rs[0].(map[string]any)["Error"] != nil || rs[1].(map[string]any)["Error"] == nil || rs[2].(map[string]any)["Error"] == nil {
		t.Fatalf("duplicates in a secondary share: %v", m)
	}
	must(t, url, "ExecuteStatement", map[string]any{"Statement": `UPDATE "bt-two" SET v = 'pq' WHERE pk = 'p' AND sk = 4`})
	g := must(t, url, "GetItem", map[string]any{"TableName": "bt-two", "Key": key("p", 4)})
	if g["Item"].(map[string]any)["v"].(map[string]any)["S"] != "pq" {
		t.Fatalf("ExecuteStatement: %v", g)
	}
}

// TestUniqueNames: concurrent creations of one name through two routers
// (separate caches) create one table, in one cell.
func TestUniqueNames(t *testing.T) {
	c := newCells(t)
	_, url1 := c.router(t, placement.RoundRobin{})
	_, url2 := c.router(t, placement.RoundRobin{})
	for round := 0; round < 3; round++ {
		name := fmt.Sprintf("uniq-%d", round)
		var wg sync.WaitGroup
		var mu sync.Mutex
		ok, inUse := 0, 0
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				u := url1
				if i%2 == 1 {
					u = url2
				}
				st, m := call(t, u, "CreateTable", createBody(name, false))
				mu.Lock()
				defer mu.Unlock()
				switch {
				case st == 200:
					ok++
				case errName(m) == "ResourceInUseException":
					inUse++
				default:
					t.Errorf("CreateTable: %d %v", st, m)
				}
			}(i)
		}
		wg.Wait()
		if ok != 1 || inUse != 7 {
			t.Fatalf("%s: %d created, %d in use", name, ok, inUse)
		}
		_, errA := c.a.Catalog.Get(context.Background(), name)
		_, errB := c.b.Catalog.Get(context.Background(), name)
		if (errA == nil) == (errB == nil) {
			t.Fatalf("%s in a: %v, in b: %v", name, errA == nil, errB == nil)
		}
	}
}

// move moves a table from one cell to the other by hand, the way the
// migration must: directory MOVING, source fenced (binding tombstoned and
// table dropped in one transaction of the source), target created and
// filled under the new epoch, directory switched. between runs after the
// fence.
//
// The migration publishes the target's descriptor and data in one
// transaction (package migrate); here the table is created, then filled.
// The entry therefore names no target (To empty) until the fill is done,
// so a router never reads the half-filled table; then it names the target
// while still MOVING, the window where the migration's target is published
// and the directory not yet switched.
func move(t *testing.T, c *cells, r *placement.Router, name, from, to string, items map[string]any, between func()) {
	t.Helper()
	ctx := context.Background()
	src, dst := r.Server(from), r.Server(to)
	e, err := c.dir.Update(ctx, name, func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
		cur.State, cur.To = placement.StateMoving, ""
		return cur, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Fence: the source refuses the table from now on.
	cur, err := src.Catalog.Get(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fdbx.Run(ctx, src.Catalog.DB(), func(tr fdb.Transaction) (struct{}, error) {
		if err := r.Binder(from).TombstoneTx(tr, name, e.Epoch, to); err != nil {
			return struct{}{}, err
		}
		t2 := cur.Clone()
		t2.Status = catalog.StatusDeleting
		if err := src.Catalog.Save(tr, t2); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, src.Catalog.DropTx(tr, name, cur.ID)
	}); err != nil {
		t.Fatal(err)
	}
	if between != nil {
		between()
	}
	// Target: created under a new epoch, filled, then the directory flips.
	var epoch int64
	if _, err := fdbx.Run(ctx, c.global, func(tr fdb.Transaction) (struct{}, error) {
		rv, err := tr.GetReadVersion().Get()
		epoch = rv
		return struct{}{}, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Binder(to).Ensure(ctx, name, epoch); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(createBody(name, false))
	var in api.CreateTableInput
	if err := protocol.Unmarshal(b, &in); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Catalog.CreateTable(ctx, &in); err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		b, _ := json.Marshal(map[string]any{"TableName": name, "Item": it})
		var pin api.PutItemInput
		if err := protocol.Unmarshal(b, &pin); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Engine.PutItem(ctx, &pin); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.dir.Update(ctx, name, func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
		cur.To = to
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.dir.Update(ctx, name, func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
		return &placement.Entry{Cell: to, Epoch: epoch, State: placement.StateBound}, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestStaleCache: a router whose cache still places a table in its old
// cell never serves it from there (the source refuses it) and replays the
// request in the new cell; during the move it waits for the directory.
func TestStaleCache(t *testing.T) {
	c := newCells(t)
	r1, url1 := c.router(t, placement.First{})
	must(t, url1, "CreateTable", createBody("mv-tab", false))
	must(t, url1, "PutItem", map[string]any{"TableName": "mv-tab", "Item": item("p", 1, "old")})
	if g := must(t, url1, "GetItem", map[string]any{"TableName": "mv-tab", "Key": key("p", 1)}); g["Item"] == nil {
		t.Fatal("no item")
	}
	if cellOf(t, c.dir, "mv-tab") != "a" {
		t.Fatal("not in a")
	}
	// Move a -> b while r1 waits on the fenced source: its GetItem must
	// answer the new value once the directory flips, never the old one.
	done := make(chan map[string]any, 1)
	move(t, c, r1, "mv-tab", "a", "b", map[string]any{"1": item("p", 1, "new")}, func() {
		go func() { done <- must(t, url1, "GetItem", map[string]any{"TableName": "mv-tab", "Key": key("p", 1)}) }()
		// A creation of the name during the move: taken, the entry kept.
		if st, m := call(t, url1, "CreateTable", createBody("mv-tab", false)); st != 400 || errName(m) != "ResourceInUseException" {
			t.Errorf("CreateTable during the move: %d %v", st, m)
		}
		if e, _ := c.dir.Get(context.Background(), "mv-tab"); e == nil || e.State != placement.StateMoving {
			t.Errorf("entry during the move: %+v", e)
		}
		time.Sleep(150 * time.Millisecond)
	})
	select {
	case g := <-done:
		if v := g["Item"].(map[string]any)["v"].(map[string]any)["S"]; v != "new" {
			t.Fatalf("GetItem during the move: %v", g)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("GetItem did not finish after the move")
	}
	// A second move back, r1's cache still saying b: write through it.
	r2, url2 := c.router(t, placement.First{})
	must(t, url2, "GetItem", map[string]any{"TableName": "mv-tab", "Key": key("p", 1)}) // r2 caches b
	move(t, c, r1, "mv-tab", "b", "a", map[string]any{"1": item("p", 1, "back")}, nil)
	before := r2.Stats().Reroutes.Load()
	must(t, url2, "PutItem", map[string]any{"TableName": "mv-tab", "Item": item("p", 2, "via-r2")})
	if r2.Stats().Reroutes.Load() == before {
		t.Fatal("no reroute counted")
	}
	g := must(t, url1, "GetItem", map[string]any{"TableName": "mv-tab", "Key": key("p", 2), "ConsistentRead": true})
	if g["Item"] == nil {
		t.Fatal("write through the stale router was lost")
	}
	if _, err := c.b.Catalog.Get(context.Background(), "mv-tab"); err == nil {
		t.Fatal("the old cell still serves the table")
	}
	// A stale creation in the fenced cell is refused by its guard.
	b, _ := json.Marshal(createBody("mv-tab", false))
	var in api.CreateTableInput
	_ = protocol.Unmarshal(b, &in)
	if _, err := c.b.Catalog.CreateTable(context.Background(), &in); err == nil || !strings.Contains(err.Error(), "not bound") {
		t.Fatalf("create in the old cell: %v", err)
	}
}

// TestRecovery: a binding left by a creation that crashed is released by
// the reconciler; a creation racing a release is refused by the guard and
// retried; unknown commit results on the directory and on the cell create
// the table once.
func TestRecovery(t *testing.T) {
	ctx := context.Background()
	c := newCells(t)
	r, url := c.router(t, placement.RoundRobin{}, func(cfg *placement.Config) { cfg.ReconcileGrace = time.Millisecond })
	// Crash after the bind (and the cell's binding), before the create.
	e, _, err := c.dir.Bind(ctx, "crashed", "", func(fdb.Transaction) (string, error) { return "b", nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Binder("b").Ensure(ctx, "crashed", e.Epoch); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := r.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if cellOf(t, c.dir, "crashed") != "" {
		t.Fatal("reconciler kept the unused binding")
	}
	// The slow creator of the released epoch can no longer create there.
	b, _ := json.Marshal(createBody("crashed", false))
	var in api.CreateTableInput
	_ = protocol.Unmarshal(b, &in)
	if _, err := c.b.Catalog.CreateTable(ctx, &in); err == nil {
		t.Fatal("creation under a released binding succeeded")
	}
	if err := r.Binder("b").Ensure(ctx, "crashed", e.Epoch); err == nil {
		t.Fatal("Ensure revived a released epoch")
	}
	// Through the router it works (new binding, new epoch).
	must(t, url, "CreateTable", createBody("crashed", false))
	// The reconciler leaves a used binding alone.
	if err := r.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if cellOf(t, c.dir, "crashed") == "" {
		t.Fatal("reconciler released a used binding")
	}
	// A failed creation (invalid schema) releases its binding at once.
	bad := createBody("badschema", false)
	bad["KeySchema"] = []any{map[string]any{"AttributeName": "nope", "KeyType": "HASH"}}
	if st, _ := call(t, url, "CreateTable", bad); st != 400 {
		t.Fatal("invalid CreateTable accepted")
	}
	if cellOf(t, c.dir, "badschema") != "" {
		t.Fatal("failed creation kept its binding")
	}
	// Unknown commit results (D11).
	f := &fdbx.Faults{}
	c.global.SetFaults(f)
	f.UnknownNext(1)
	must(t, url, "CreateTable", createBody("d11-global", false))
	c.global.SetFaults(nil)
	for _, cell := range []*server.Server{c.a, c.b} {
		fc := &fdbx.Faults{}
		cell.Catalog.DB().SetFaults(fc)
		fc.UnknownNext(1)
	}
	must(t, url, "CreateTable", createBody("d11-cell", false))
	for _, cell := range []*server.Server{c.a, c.b} {
		cell.Catalog.DB().SetFaults(nil)
	}
	for _, n := range []string{"d11-global", "d11-cell"} {
		_, errA := c.a.Catalog.Get(ctx, n)
		_, errB := c.b.Catalog.Get(ctx, n)
		if (errA == nil) == (errB == nil) {
			t.Fatalf("%s in a: %v, in b: %v", n, errA == nil, errB == nil)
		}
		if cellOf(t, c.dir, n) == "" {
			t.Fatalf("%s unbound", n)
		}
	}
}

// TestAdopt: tables created by a single-cell process are bound to their
// cell when a router starts.
func TestAdopt(t *testing.T) {
	c := newCells(t)
	hs := httptest.NewServer(c.b)
	defer hs.Close()
	must(t, hs.URL, "CreateTable", createBody("legacy", false))
	must(t, hs.URL, "PutItem", map[string]any{"TableName": "legacy", "Item": item("p", 1, "l")})
	_, url := c.router(t, placement.First{})
	if cellOf(t, c.dir, "legacy") != "b" {
		t.Fatal("not adopted")
	}
	if g := must(t, url, "GetItem", map[string]any{"TableName": "legacy", "Key": key("p", 1)}); g["Item"] == nil {
		t.Fatal("adopted table not served")
	}
	if st, m := call(t, url, "CreateTable", createBody("legacy", false)); st != 400 || errName(m) != "ResourceInUseException" {
		t.Fatalf("CreateTable of an adopted name: %d %v", st, m)
	}
}

// TestStreamsAndBackups: streams and backups of both cells listed and
// paginated together; shard iterators, backups and restores reach the
// cell that holds them.
func TestStreamsAndBackups(t *testing.T) {
	c := newCells(t)
	_, url := c.router(t, placement.RoundRobin{})
	tables := []string{"st-1", "st-2", "st-3", "st-4"}
	for _, n := range tables {
		must(t, url, "CreateTable", createBody(n, true))
		must(t, url, "PutItem", map[string]any{"TableName": n, "Item": item("p", 1, n)})
	}
	var arns []string
	start := ""
	for page := 0; page < 10; page++ {
		in := map[string]any{"Limit": 1}
		if start != "" {
			in["ExclusiveStartStreamArn"] = start
		}
		m := must(t, url, "ListStreams", in)
		for _, s := range m["Streams"].([]any) {
			arns = append(arns, s.(map[string]any)["TableName"].(string))
		}
		s, ok := m["LastEvaluatedStreamArn"].(string)
		if !ok {
			break
		}
		start = s
	}
	if strings.Join(arns, ",") != strings.Join(tables, ",") {
		t.Fatalf("ListStreams pages: %v", arns)
	}
	if m := must(t, url, "ListStreams", map[string]any{"ExclusiveStartStreamArn": strings.Replace(start, "st-", "zz-", 1)}); len(m["Streams"].([]any)) != 0 {
		t.Fatalf("start stream nowhere: %v", m)
	}
	for _, n := range tables {
		d := must(t, url, "DescribeTable", map[string]any{"TableName": n})
		sarn := d["Table"].(map[string]any)["LatestStreamArn"].(string)
		ds := must(t, url, "DescribeStream", map[string]any{"StreamArn": sarn})
		shard := ds["StreamDescription"].(map[string]any)["Shards"].([]any)
		got := 0
		for _, sh := range shard {
			it := must(t, url, "GetShardIterator", map[string]any{"StreamArn": sarn, "ShardId": sh.(map[string]any)["ShardId"], "ShardIteratorType": "TRIM_HORIZON"})
			rec := must(t, url, "GetRecords", map[string]any{"ShardIterator": it["ShardIterator"]})
			got += len(rec["Records"].([]any))
		}
		if got != 1 {
			t.Fatalf("%s: %d records", n, got)
		}
	}
	// Backups in both cells.
	var backups []string
	for _, n := range tables[:2] {
		m := must(t, url, "CreateBackup", map[string]any{"TableName": n, "BackupName": "bk-" + n})
		backups = append(backups, m["BackupDetails"].(map[string]any)["BackupArn"].(string))
	}
	m := must(t, url, "ListBackups", map[string]any{})
	var listed []string
	for _, s := range m["BackupSummaries"].([]any) {
		listed = append(listed, s.(map[string]any)["BackupArn"].(string))
	}
	sorted := append([]string(nil), backups...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i][strings.LastIndex(sorted[i], "/")+1:] < sorted[j][strings.LastIndex(sorted[j], "/")+1:]
	})
	if strings.Join(listed, ",") != strings.Join(sorted, ",") {
		t.Fatalf("ListBackups: %v, want %v", listed, sorted)
	}
	p1 := must(t, url, "ListBackups", map[string]any{"Limit": 1})
	if p1["LastEvaluatedBackupArn"] == nil {
		t.Fatalf("ListBackups page: %v", p1)
	}
	p2 := must(t, url, "ListBackups", map[string]any{"Limit": 1, "ExclusiveStartBackupArn": p1["LastEvaluatedBackupArn"]})
	if len(p2["BackupSummaries"].([]any)) != 1 || p2["LastEvaluatedBackupArn"] != nil {
		t.Fatalf("ListBackups second page: %v", p2)
	}
	for i, arn := range backups {
		for wait := 0; ; wait++ {
			d := must(t, url, "DescribeBackup", map[string]any{"BackupArn": arn})
			st := d["BackupDescription"].(map[string]any)["BackupDetails"].(map[string]any)["BackupStatus"]
			if st == "AVAILABLE" {
				break
			}
			if wait > 100 {
				t.Fatalf("backup %s still %v", arn, st)
			}
			time.Sleep(100 * time.Millisecond)
		}
		target := fmt.Sprintf("restored-%d", i)
		must(t, url, "RestoreTableFromBackup", map[string]any{"BackupArn": arn, "TargetTableName": target})
		if cellOf(t, c.dir, target) != cellOf(t, c.dir, tables[i]) {
			t.Fatalf("restore of %s placed in %s", tables[i], cellOf(t, c.dir, target))
		}
	}
	for i := range backups { // restores done: the backups are free again
		for wait := 0; ; wait++ {
			d := must(t, url, "DescribeTable", map[string]any{"TableName": fmt.Sprintf("restored-%d", i)})
			if d["Table"].(map[string]any)["TableStatus"] == "ACTIVE" {
				break
			}
			if wait > 100 {
				t.Fatalf("restored-%d still %v", i, d["Table"].(map[string]any)["TableStatus"])
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	// A restore whose target name is taken in the other cell.
	other := tables[1]
	if cellOf(t, c.dir, other) == cellOf(t, c.dir, tables[0]) {
		t.Fatal("expected two cells")
	}
	st, em := call(t, url, "RestoreTableFromBackup", map[string]any{"BackupArn": backups[0], "TargetTableName": other})
	if st != 400 || errName(em) != "TableAlreadyExistsException" {
		t.Fatalf("restore onto a name of the other cell: %d %v", st, em)
	}
	// After the table is dropped, its backups stay reachable.
	must(t, url, "DeleteTable", map[string]any{"TableName": tables[1]})
	must(t, url, "DescribeBackup", map[string]any{"BackupArn": backups[1]})
}

// TestDifferential replays one scenario against a single-cell server and
// against a router over two cells (round robin, so that consecutive tables
// land in different cells) and compares the answers, volatile members
// aside: placement must not change what a client sees, except for
// transactions across cells (not in the scenario).
func TestDifferential(t *testing.T) {
	single := httptest.NewServer(newCell(t, fdbtest.Open(t)))
	defer single.Close()
	c := newCells(t)
	_, multi := c.router(t, placement.RoundRobin{})

	type step struct {
		op   string
		body map[string]any
	}
	var steps []step
	add := func(op string, body map[string]any) { steps = append(steps, step{op, body}) }
	tables := []string{"dt-1", "dt-2", "dt-3", "dt-4"}
	for i, n := range tables {
		add("CreateTable", createBody(n, i%2 == 1))
	}
	add("CreateTable", createBody("dt-1", false))
	add("CreateTable", createBody("x", false))
	for i, n := range tables {
		for k := 0; k < 3; k++ {
			add("PutItem", map[string]any{"TableName": n, "Item": item("p", k, fmt.Sprint(n, k, i))})
		}
	}
	add("UpdateItem", map[string]any{"TableName": "dt-2", "Key": key("p", 1), "UpdateExpression": "SET v = :v", "ReturnValues": "ALL_OLD",
		"ExpressionAttributeValues": map[string]any{":v": map[string]any{"S": "u"}}})
	add("DeleteItem", map[string]any{"TableName": "dt-3", "Key": key("p", 2), "ReturnValues": "ALL_OLD"})
	var writes = map[string]any{}
	for _, n := range tables {
		var l []any
		for k := 10; k < 15; k++ {
			l = append(l, map[string]any{"PutRequest": map[string]any{"Item": item("b", k, n)}})
		}
		writes[n] = l
	}
	add("BatchWriteItem", map[string]any{"RequestItems": writes, "ReturnConsumedCapacity": "INDEXES"})
	add("BatchWriteItem", map[string]any{"RequestItems": map[string]any{"dt-1": writes["dt-1"], "dt-2": []any{
		map[string]any{"PutRequest": map[string]any{"Item": item("d", 1, "a")}}, map[string]any{"PutRequest": map[string]any{"Item": item("d", 1, "b")}}}}})
	add("BatchWriteItem", map[string]any{"RequestItems": map[string]any{"dt-1": writes["dt-1"], "dt-nope": writes["dt-2"]}})
	add("BatchWriteItem", map[string]any{"RequestItems": map[string]any{"arn:aws:dynamodb:us-east-1:123456789012:table/dt-3": writes["dt-3"], "dt-4": writes["dt-4"]}})
	add("BatchWriteItem", map[string]any{"RequestItems": map[string]any{"dt-1": []any{map[string]any{"PutRequest": map[string]any{"Item": item("z", 1, "a")}}},
		"dt-2": []any{map[string]any{"DeleteRequest": map[string]any{"Key": map[string]any{"pk": map[string]any{"N": "1"}, "sk": map[string]any{"N": "1"}}}}}}})
	gets := map[string]any{}
	for _, n := range tables {
		gets[n] = map[string]any{"Keys": []any{key("p", 0), key("p", 1), key("b", 12), key("none", 1)}, "ProjectionExpression": "v, pk"}
	}
	add("BatchGetItem", map[string]any{"RequestItems": gets, "ReturnConsumedCapacity": "TOTAL"})
	add("BatchGetItem", map[string]any{"RequestItems": map[string]any{"dt-1": gets["dt-1"], "dt-zzz": gets["dt-2"]}})
	add("BatchGetItem", map[string]any{"RequestItems": map[string]any{"dt-1": gets["dt-1"], "dt-2": map[string]any{"Keys": []any{key("p", 0)}, "AttributesToGet": []any{"v"}}}})
	for _, n := range tables {
		add("Query", map[string]any{"TableName": n, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": map[string]any{":p": map[string]any{"S": "b"}}, "Limit": 3})
		add("Scan", map[string]any{"TableName": n, "Limit": 4})
	}
	for _, l := range []int{1, 2, 3, 100} {
		add("ListTables", map[string]any{"Limit": l})
		add("ListTables", map[string]any{"Limit": l, "ExclusiveStartTableName": "dt-1"})
		add("ListTables", map[string]any{"Limit": l, "ExclusiveStartTableName": "dt-25"})
	}
	add("ListTables", map[string]any{"Limit": 0})
	add("ListTables", map[string]any{})
	add("ListStreams", map[string]any{})
	add("ListStreams", map[string]any{"Limit": 1})
	add("ListStreams", map[string]any{"TableName": "dt-4"})
	add("ListStreams", map[string]any{"TableName": "dt-3"})
	add("ListStreams", map[string]any{"Limit": 0})
	add("DescribeTable", map[string]any{"TableName": "dt-9"})
	add("DeleteTable", map[string]any{"TableName": "dt-9"})
	upd := func(table string, sk int) map[string]any {
		return map[string]any{"Update": map[string]any{"TableName": table, "Key": key("p", sk), "UpdateExpression": "SET v = :v",
			"ExpressionAttributeValues": map[string]any{":v": map[string]any{"S": "t"}}}}
	}
	add("TransactWriteItems", map[string]any{"TransactItems": []any{upd("dt-2", 0), upd("dt-2", 1)}, "ReturnConsumedCapacity": "TOTAL"})
	add("TransactWriteItems", map[string]any{"TransactItems": []any{}})
	add("TransactWriteItems", map[string]any{"TransactItems": []any{upd("dt-nope", 0)}})
	add("TransactGetItems", map[string]any{"TransactItems": []any{map[string]any{"Get": map[string]any{"TableName": "dt-3", "Key": key("p", 0)}}}})
	add("ExecuteStatement", map[string]any{"Statement": `SELECT v FROM "dt-4" WHERE pk = 'p' AND sk = 1`})
	add("ExecuteStatement", map[string]any{"Statement": `SELEC v FROM "dt-4"`})
	add("ExecuteStatement", map[string]any{"Statement": `SELECT * FROM "dt-none" WHERE pk = 'p'`})
	var sel, ins []any
	for _, n := range tables {
		sel = append(sel, map[string]any{"Statement": fmt.Sprintf(`SELECT * FROM "%s" WHERE pk = 'p' AND sk = 0`, n)})
		ins = append(ins, map[string]any{"Statement": fmt.Sprintf(`INSERT INTO "%s" VALUE {'pk': 'i', 'sk': 1, 'v': 'ins'}`, n)})
	}
	sel = append(sel, map[string]any{"Statement": `SELECT * FROM "dt-none" WHERE pk = 'p' AND sk = 0`}, map[string]any{"Statement": `SELEC`})
	add("BatchExecuteStatement", map[string]any{"Statements": sel, "ReturnConsumedCapacity": "TOTAL"})
	add("BatchExecuteStatement", map[string]any{"Statements": ins})
	add("BatchExecuteStatement", map[string]any{"Statements": ins})
	add("BatchExecuteStatement", map[string]any{"Statements": []any{sel[0], ins[1]}})
	add("BatchExecuteStatement", map[string]any{"Statements": []any{
		map[string]any{"Statement": `DELETE FROM "dt-1" WHERE pk = 'p' AND sk = 1`}, map[string]any{"Statement": `DELETE FROM "dt-1" WHERE pk = 'p' AND sk = 1`}}})
	add("ExecuteTransaction", map[string]any{"TransactStatements": []any{map[string]any{"Statement": `UPDATE "dt-1" SET v = 'x' WHERE pk = 'p' AND sk = 0`}}})
	add("TagResource", map[string]any{"ResourceArn": "arn:aws:dynamodb:us-east-1:123456789012:table/dt-3", "Tags": []any{map[string]any{"Key": "k", "Value": "v"}}})
	add("ListTagsOfResource", map[string]any{"ResourceArn": "arn:aws:dynamodb:us-east-1:123456789012:table/dt-3"})
	add("ListTagsOfResource", map[string]any{"ResourceArn": "arn:aws:dynamodb:us-east-1:123456789012:table/dt-33"})
	add("UpdateTimeToLive", map[string]any{"TableName": "dt-2", "TimeToLiveSpecification": map[string]any{"Enabled": true, "AttributeName": "exp"}})
	add("DescribeTimeToLive", map[string]any{"TableName": "dt-2"})
	add("UpdateTable", map[string]any{"TableName": "dt-4", "ProvisionedThroughput": map[string]any{"ReadCapacityUnits": 7, "WriteCapacityUnits": 7}})
	add("DeleteTable", map[string]any{"TableName": "dt-1"})
	add("GetItem", map[string]any{"TableName": "dt-1", "Key": key("p", 0)})
	add("CreateTable", createBody("dt-1", true))
	add("ListTables", map[string]any{"Limit": 2})
	add("ListStreams", map[string]any{})
	add("DescribeLimits", map[string]any{})
	add("DescribeEndpoints", map[string]any{})
	add("CreateGlobalTable", map[string]any{"GlobalTableName": "dt-1", "ReplicationGroup": []any{}})
	for _, n := range tables {
		add("Scan", map[string]any{"TableName": n})
		add("DescribeTable", map[string]any{"TableName": n})
	}

	errs := 0
	for i, s := range steps {
		st1, b1 := call(t, single.URL, s.op, s.body)
		st2, b2 := call(t, multi, s.op, s.body)
		n1, n2 := normalize(b1), normalize(b2)
		if s.op == "DescribeEndpoints" { // each names its own address
			n1 = strings.Replace(n1, strings.TrimPrefix(single.URL, "http://"), "self", 1)
			n2 = strings.Replace(n2, strings.TrimPrefix(multi, "http://"), "self", 1)
		}
		if st1 != st2 || n1 != n2 {
			t.Errorf("step %d %s %v:\n single %d %s\n multi  %d %s", i, s.op, s.body, st1, n1, st2, n2)
		}
		if st1 != 200 {
			errs++
		}
		if testing.Verbose() {
			t.Logf("step %d %s: %d %.200s", i, s.op, st2, n2)
		}
	}
	t.Logf("%d steps, %d answered with an error", len(steps), errs)
	per := map[string]int{}
	for _, n := range tables {
		per[cellOf(t, c.dir, n)]++
	}
	if per["a"] == 0 || per["b"] == 0 {
		t.Fatalf("tables not spread: %v", per)
	}
}

var volatile = map[string]bool{"TableId": true, "CreationDateTime": true, "LastIncreaseDateTime": true, "LastDecreaseDateTime": true,
	"LastUpdateToPayPerRequestDateTime": true, "LatestStreamLabel": true, "LatestStreamArn": true, "StreamArn": true, "StreamLabel": true,
	"LastEvaluatedStreamArn": true}

func normalize(m map[string]any) string {
	var walk func(v any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			out := map[string]any{}
			for k, vv := range x {
				if volatile[k] {
					out[k] = "<volatile>"
					continue
				}
				out[k] = walk(vv)
			}
			return out
		case []any:
			out := make([]any, len(x))
			for i, vv := range x {
				out[i] = walk(vv)
			}
			// ConsumedCapacity lists: order by table.
			sort.SliceStable(out, func(i, j int) bool {
				a, _ := out[i].(map[string]any)
				b, _ := out[j].(map[string]any)
				ta, _ := a["TableName"].(string)
				tb, _ := b["TableName"].(string)
				if _, ok := a["CapacityUnits"]; !ok {
					return false
				}
				return ta < tb
			})
			return out
		}
		return v
	}
	b, _ := json.Marshal(walk(m))
	return string(b)
}

// TestPolicies: co-location by account (signed requests: the access key
// is the group), least loaded for a group's first table, homes, pins that
// the reconciler keeps.
func TestPolicies(t *testing.T) {
	ctx := context.Background()
	c := newCells(t)
	r, url := c.router(t, placement.Colocated{Base: placement.LeastLoaded{}}, func(cfg *placement.Config) {
		cfg.Auth = server.AuthSigned
		cfg.ReconcileGrace = time.Millisecond
	})
	for _, n := range []string{"k1-a", "k1-b", "k1-c"} {
		if st, m := callAs(t, url, "KEYONE", "CreateTable", createBody(n, false)); st != 200 {
			t.Fatalf("%s: %d %v", n, st, m)
		}
	}
	home1 := cellOf(t, c.dir, "k1-a")
	for _, n := range []string{"k1-b", "k1-c"} {
		if cellOf(t, c.dir, n) != home1 {
			t.Fatalf("%s not co-located with k1-a", n)
		}
	}
	for _, n := range []string{"k2-a", "k2-b"} {
		if st, m := callAs(t, url, "KEYTWO", "CreateTable", createBody(n, false)); st != 200 {
			t.Fatalf("%s: %d %v", n, st, m)
		}
	}
	home2 := cellOf(t, c.dir, "k2-a")
	if home2 == home1 || cellOf(t, c.dir, "k2-b") != home2 {
		t.Fatalf("least loaded / co-location: k1 in %s, k2-a in %s, k2-b in %s", home1, home2, cellOf(t, c.dir, "k2-b"))
	}
	// A group's transaction across its own tables works.
	put := func(table string) map[string]any {
		return map[string]any{"Put": map[string]any{"TableName": table, "Item": item("p", 1, "x")}}
	}
	if st, m := callAs(t, url, "KEYONE", "TransactWriteItems", map[string]any{"TransactItems": []any{put("k1-a"), put("k1-b"), put("k1-c")}}); st != 200 {
		t.Fatalf("co-located transaction: %d %v", st, m)
	}
	// Home set by the operator.
	if err := c.dir.SetHome(ctx, placement.GroupOf(sigv4Principal("KEYTHREE")), home1); err != nil {
		t.Fatal(err)
	}
	callAs(t, url, "KEYTHREE", "CreateTable", createBody("k3-a", false))
	if cellOf(t, c.dir, "k3-a") != home1 {
		t.Fatal("home not followed")
	}
	if homes, err := c.dir.Homes(ctx); err != nil || len(homes) != 3 {
		t.Fatalf("homes: %v %v", homes, err)
	}
	// Pin, kept by the reconciler past its grace, followed by CreateTable.
	if _, _, err := c.dir.Pin(ctx, "pinned-t", home2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := r.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if cellOf(t, c.dir, "pinned-t") != home2 {
		t.Fatal("reconciler released a pin")
	}
	callAs(t, url, "KEYONE", "CreateTable", createBody("pinned-t", false))
	if _, err := r.Server(home2).Catalog.Get(ctx, "pinned-t"); err != nil {
		t.Fatalf("pinned table not created in %s: %v", home2, err)
	}
	// Counts follow the bindings.
	cs, err := c.dir.Cells(ctx)
	if err != nil {
		t.Fatal(err)
	}
	total := int64(0)
	for _, ci := range cs {
		total += ci.Tables
	}
	if total != 7 {
		t.Fatalf("cells: %+v", cs)
	}
	if g := placement.GroupOf(sigv4.Principal{AccountID: "111122223333", AccessKeyID: "K"}); g != "account:111122223333" {
		t.Fatalf("GroupOf: %q", g)
	}
}

func sigv4Principal(key string) sigv4.Principal { return sigv4.Principal{AccessKeyID: key} }

// TestExportsImports: exports and imports of both cells listed and
// paginated together, newest first; Describe* reach the cell that holds
// them, also after the table is dropped.
func TestExportsImports(t *testing.T) {
	c := newCells(t)
	_, url := c.router(t, placement.RoundRobin{})
	objects.CreateBucket("plbkt")
	if _, err := objects.Put(context.Background(), "plbkt", "src/data.csv", []byte("pk,sk,v\np,1,a\n")); err != nil {
		t.Fatal(err)
	}
	tables := []string{"ex-1", "ex-2"}
	var exports []string
	for _, n := range tables {
		must(t, url, "CreateTable", createBody(n, false))
		must(t, url, "UpdateContinuousBackups", map[string]any{"TableName": n, "PointInTimeRecoverySpecification": map[string]any{"PointInTimeRecoveryEnabled": true}})
	}
	for _, n := range tables {
		for wait := 0; ; wait++ {
			st, m := call(t, url, "ExportTableToPointInTime", map[string]any{"TableArn": "arn:aws:dynamodb:us-east-1:123456789012:table/" + n, "S3Bucket": "plbkt", "ExportTime": 0})
			if st == 200 || errName(m) != "PointInTimeRecoveryUnavailableException" {
				break // ready (an ExportTime of 0 is refused otherwise)
			}
			if wait > 150 {
				t.Fatalf("PITR of %s not enabled: %v", n, m)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	for round := 0; round < 2; round++ {
		for _, n := range tables {
			m := must(t, url, "ExportTableToPointInTime", map[string]any{"TableArn": "arn:aws:dynamodb:us-east-1:123456789012:table/" + n, "S3Bucket": "plbkt"})
			exports = append(exports, m["ExportDescription"].(map[string]any)["ExportArn"].(string))
			time.Sleep(3 * time.Millisecond) // distinct milliseconds in the IDs
		}
	}
	var listed []string
	token := ""
	for page := 0; page < 10; page++ {
		in := map[string]any{"MaxResults": 1}
		if token != "" {
			in["NextToken"] = token
		}
		m := must(t, url, "ListExports", in)
		for _, s := range m["ExportSummaries"].([]any) {
			listed = append(listed, s.(map[string]any)["ExportArn"].(string))
		}
		tk, ok := m["NextToken"].(string)
		if !ok {
			break
		}
		token = tk
	}
	want := append([]string(nil), exports...)
	sort.Slice(want, func(i, j int) bool {
		return want[i][strings.LastIndex(want[i], "/")+1:] > want[j][strings.LastIndex(want[j], "/")+1:]
	})
	if strings.Join(listed, ",") != strings.Join(want, ",") {
		t.Fatalf("ListExports pages:\n %v\nwant\n %v", listed, want)
	}
	if m := must(t, url, "ListExports", map[string]any{"TableArn": "arn:aws:dynamodb:us-east-1:123456789012:table/ex-2"}); len(m["ExportSummaries"].([]any)) != 2 {
		t.Fatalf("ListExports of one table: %v", m)
	}
	var imports []string
	for i := 0; i < 3; i++ {
		params := createBody(fmt.Sprintf("im-%d", i), false)
		delete(params, "ProvisionedThroughput")
		params["BillingMode"] = "PAY_PER_REQUEST"
		m := must(t, url, "ImportTable", map[string]any{"InputFormat": "CSV", "S3BucketSource": map[string]any{"S3Bucket": "plbkt", "S3KeyPrefix": "src/"},
			"TableCreationParameters": params})
		imports = append(imports, m["ImportTableDescription"].(map[string]any)["ImportArn"].(string))
		time.Sleep(3 * time.Millisecond)
	}
	if cellOf(t, c.dir, "im-0") == cellOf(t, c.dir, "im-1") {
		t.Fatal("imports not spread")
	}
	listed, token = nil, ""
	for page := 0; page < 10; page++ {
		in := map[string]any{"PageSize": 2}
		if token != "" {
			in["NextToken"] = token
		}
		m := must(t, url, "ListImports", in)
		for _, s := range m["ImportSummaryList"].([]any) {
			listed = append(listed, s.(map[string]any)["ImportArn"].(string))
		}
		tk, ok := m["NextToken"].(string)
		if !ok {
			break
		}
		token = tk
	}
	want = append([]string(nil), imports...)
	sort.Slice(want, func(i, j int) bool {
		return want[i][strings.LastIndex(want[i], "/")+1:] > want[j][strings.LastIndex(want[j], "/")+1:]
	})
	if strings.Join(listed, ",") != strings.Join(want, ",") {
		t.Fatalf("ListImports pages:\n %v\nwant\n %v", listed, want)
	}
	for _, arn := range imports {
		must(t, url, "DescribeImport", map[string]any{"ImportArn": arn})
	}
	must(t, url, "DeleteTable", map[string]any{"TableName": "ex-2"})
	must(t, url, "CreateTable", createBody("ex-2", false)) // the name may move to the other cell
	for _, arn := range exports {
		must(t, url, "DescribeExport", map[string]any{"ExportArn": arn})
	}
}
