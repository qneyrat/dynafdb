package txn_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

type env struct {
	db  *fdbx.DB
	cat *catalog.Catalog
	eng *engine.Engine
	x   *txn.Executor
}

func newEnv(t *testing.T, tables ...string) *env {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(cat)
	x, err := txn.New(ctx, eng)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range tables {
		_, err := cat.CreateTable(ctx, &api.CreateTableInput{
			TableName:            api.Ptr(name),
			AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
			KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			BillingMode:          api.Ptr(api.BillingModePayPerRequest),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return &env{db: db, cat: cat, eng: eng, x: x}
}

func key(pk string) types.Item { return types.Item{"pk": types.S(pk)} }

func addN(table, pk string, n int) api.TransactWriteItem {
	return api.TransactWriteItem{Update: &api.Update{TableName: api.Ptr(table), Key: key(pk), UpdateExpression: api.Ptr("ADD n :d"),
		ExpressionAttributeValues: types.Values{":d": types.N(fmt.Sprint(n))}}}
}

func (e *env) getN(t *testing.T, table, pk string) string {
	t.Helper()
	out, err := e.eng.GetItem(context.Background(), &api.GetItemInput{TableName: api.Ptr(table), Key: key(pk)})
	if err != nil {
		t.Fatal(err)
	}
	if out.Item == nil {
		return ""
	}
	return out.Item["n"].N
}

func reasonCodes(err error) []string {
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "TransactionCanceledException" {
		return nil
	}
	b, _ := json.Marshal(pe.Extra["CancellationReasons"])
	var rs []protocol.CancellationReason
	_ = json.Unmarshal(b, &rs)
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Code
	}
	return out
}

// Every attempt of a transaction commits for real then reports
// commit_unknown_result: the marker (anonymous or token) answers, nothing
// is applied twice.
func TestUnknownResultAppliedOnce(t *testing.T) {
	for _, withToken := range []bool{false, true} {
		t.Run(fmt.Sprint("token=", withToken), func(t *testing.T) {
			ctx := context.Background()
			e := newEnv(t, "tta", "ttb")
			f := &fdbx.Faults{}
			e.db.SetFaults(f)
			const n = 20
			for i := 0; i < n; i++ {
				f.UnknownNext(1 + i%3) // the retries are maybe-committed too
				in := &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "c", 1), addN("ttb", "c", 2)},
					ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)}
				if withToken {
					in.ClientRequestToken = api.Ptr(fmt.Sprintf("tok-%d", i))
				}
				out, err := e.x.TransactWriteItems(ctx, in, nil)
				if err != nil {
					t.Fatalf("#%d: %v", i, err)
				}
				if len(out.ConsumedCapacity) != 2 || *out.ConsumedCapacity[0].CapacityUnits != 2 {
					t.Fatalf("#%d: consumed %+v", i, out.ConsumedCapacity)
				}
			}
			e.db.SetFaults(nil)
			if a, b := e.getN(t, "tta", "c"), e.getN(t, "ttb", "c"); a != fmt.Sprint(n) || b != fmt.Sprint(2*n) {
				t.Fatalf("counters %s %s, want %d %d", a, b, n, 2*n)
			}
			if f.MarkerHits.Load() < n || f.InjectedUnknown.Load() < n {
				t.Fatalf("marker hits %d, injected %d", f.MarkerHits.Load(), f.InjectedUnknown.Load())
			}
		})
	}
}

// deleter deletes an item in its own transaction during the first write
// it sees: the transaction being applied then conflicts.
type deleter struct {
	e    *env
	done atomic.Bool
}

func (d *deleter) Name() string { return "deleter" }
func (d *deleter) OnMutation(ctx context.Context, m *engine.Mutation) error {
	if d.done.CompareAndSwap(false, true) {
		_, err := d.e.eng.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("tta"), Key: key("x")})
		return err
	}
	return nil
}

// A failure decided by a retry (a previous attempt may have committed late
// after commit_unknown_result) is committed as the request's record, so a
// late commit of the earlier attempt would conflict: the answer is the
// cancellation and nothing is applied.
func TestRetryThenCancelled(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: key("x")}); err != nil {
		t.Fatal(err)
	}
	e.eng.AddHook(&deleter{e: e})
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	// Attempt 1: x exists, the hook deletes it meanwhile, the commit
	// conflicts. Attempt 2: the condition is false.
	_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
		{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr("tta"), Key: key("x"), ConditionExpression: api.Ptr("attribute_exists(pk)")}},
		addN("tta", "c", 1),
	}}, nil)
	if got := reasonCodes(err); fmt.Sprint(got) != "[ConditionalCheckFailed None]" {
		t.Fatalf("got %v (%v)", got, err)
	}
	if c := f.Commits.Load(); c != 2 {
		t.Fatalf("%d commits, want 2 (the hook's delete, the failure record)", c)
	}
	e.db.SetFaults(nil)
	if n := e.getN(t, "tta", "c"); n != "" {
		t.Fatalf("applied: %s", n)
	}
}

// Past MaxAttempts, the request is cancelled with TransactionConflict
// reasons and nothing is applied.
func TestConflictLimit(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	e.x.MaxAttempts = 3
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.ConflictNext(3)
	_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "c", 1), addN("tta", "d", 1)}}, nil)
	if got := reasonCodes(err); fmt.Sprint(got) != "[TransactionConflict TransactionConflict]" {
		t.Fatalf("got %v (%v)", got, err)
	}
	pe, _ := protocol.AsError(err)
	if pe.Message != "Transaction cancelled, please refer cancellation reasons for specific reasons [TransactionConflict, TransactionConflict]" {
		t.Fatalf("message %q", pe.Message)
	}
	e.db.SetFaults(nil)
	if n := e.getN(t, "tta", "c"); n != "" {
		t.Fatalf("applied: %s", n)
	}
	// Within the limit, conflicts are retried transparently.
	e.db.SetFaults(f)
	f.ConflictNext(2)
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "c", 1)}}, nil); err != nil {
		t.Fatal(err)
	}
	e.db.SetFaults(nil)
	if n := e.getN(t, "tta", "c"); n != "1" {
		t.Fatalf("counter %q", n)
	}
}

// Concurrent transactions on the same items conflict in FoundationDB and
// are retried: every increment lands exactly once, or is reported as a
// TransactionConflict cancellation (then not applied).
func TestConcurrentIncrements(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	var ok, conflicts atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "a", 1), addN("tta", "b", -1)}}, nil)
				switch {
				case err == nil:
					ok.Add(1)
				case reasonCodes(err) != nil:
					conflicts.Add(1)
				default:
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	a, b := e.getN(t, "tta", "a"), e.getN(t, "tta", "b")
	if a != fmt.Sprint(ok.Load()) || b != fmt.Sprint(-ok.Load()) {
		t.Fatalf("a=%s b=%s, %d successes, %d conflicts", a, b, ok.Load(), conflicts.Load())
	}
	t.Logf("%d successes, %d TransactionConflict", ok.Load(), conflicts.Load())
}

func TestToken(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	now := time.Now()
	e.x.Now = func() time.Time { return now }
	in := func(tok string, d int) *api.TransactWriteItemsInput {
		return &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr(tok), TransactItems: []api.TransactWriteItem{addN("tta", "c", d)},
			ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)}
	}
	if _, err := e.x.TransactWriteItems(ctx, in("a", 1), nil); err != nil {
		t.Fatal(err)
	}
	out, err := e.x.TransactWriteItems(ctx, in("a", 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	if u := *out.ConsumedCapacity[0].CapacityUnits; u != 2 {
		t.Fatalf("replay units %v", u)
	}
	_, err = e.x.TransactWriteItems(ctx, in("a", 2), nil)
	if !protocol.IsError(err, "IdempotentParameterMismatchException") {
		t.Fatalf("got %v", err)
	}
	if n := e.getN(t, "tta", "c"); n != "1" {
		t.Fatalf("counter %s", n)
	}
	// After 10 minutes the token is free again.
	now = now.Add(txn.TokenTTL + time.Second)
	if _, err := e.x.TransactWriteItems(ctx, in("a", 2), nil); err != nil {
		t.Fatal(err)
	}
	if n := e.getN(t, "tta", "c"); n != "3" {
		t.Fatalf("counter %s", n)
	}
	// A cancelled request does not bind its token.
	cin := &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("b"), TransactItems: []api.TransactWriteItem{
		{Put: &api.Put{TableName: api.Ptr("tta"), Item: key("x"), ConditionExpression: api.Ptr("attribute_exists(pk)")}}}}
	if _, err := e.x.TransactWriteItems(ctx, cin, nil); reasonCodes(err) == nil {
		t.Fatalf("got %v", err)
	}
	if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: key("x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.x.TransactWriteItems(ctx, cin, nil); err != nil {
		t.Fatal(err)
	}
}

// A token bound to another request is reported before the required
// members, the tables, the keys and the duplicate-item rule, but after the
// expressions and the sizes (DynamoDB Local, found by test/differential).
func TestTokenMismatchOrder(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tto")
	tok := api.Ptr("tok")
	put := func(table, pk string) api.TransactWriteItem {
		return api.TransactWriteItem{Put: &api.Put{TableName: api.Ptr(table), Item: key(pk)}}
	}
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: tok, TransactItems: []api.TransactWriteItem{put("tto", "a")}}, nil); err != nil {
		t.Fatal(err)
	}
	mismatch := map[string][]api.TransactWriteItem{
		"duplicate item": {put("tto", "b"), {Delete: &api.Delete{TableName: api.Ptr("tto"), Key: key("b")}}},
		"missing table":  {put("tto-missing", "b")},
		"null item":      {{Put: &api.Put{TableName: api.Ptr("tto")}}},
		"null condition": {{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr("tto"), Key: key("a")}}},
		"bad on failure": {{Put: &api.Put{TableName: api.Ptr("tto"), Item: key("b"), ReturnValuesOnConditionCheckFailure: api.Ptr(api.ReturnValuesOnConditionCheckFailure("BAD"))}}},
		"key type":       {{Put: &api.Put{TableName: api.Ptr("tto"), Item: types.Item{"pk": types.N("1")}}}},
	}
	for name, items := range mismatch {
		_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: tok, TransactItems: items}, nil)
		if !protocol.IsError(err, "IdempotentParameterMismatchException") {
			t.Errorf("%s: got %v, want IdempotentParameterMismatchException", name, err)
		}
	}
	// Expression errors and sizes come first.
	cond := api.TransactWriteItem{Put: &api.Put{TableName: api.Ptr("tto"), Item: key("b"), ConditionExpression: api.Ptr("attribute_exists(")}}
	big := api.TransactWriteItem{Put: &api.Put{TableName: api.Ptr("tto"), Item: types.Item{"pk": types.S("b"), "big": types.S(strings.Repeat("x", 410000))}}}
	// So does a bad TableName: a constraint of the API model (Amazon
	// DynamoDB; DynamoDB Local reports the mismatch).
	for name, it := range map[string]api.TransactWriteItem{"syntax": cond, "item size": big, "invalid name": put("x", "b")} {
		_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: tok, TransactItems: []api.TransactWriteItem{it}}, nil)
		if !protocol.IsError(err, "ValidationException") {
			t.Errorf("%s: got %v, want ValidationException", name, err)
		}
	}
}

// The same token sent concurrently is applied once; every caller succeeds.
func TestTokenConcurrent(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("same"),
				TransactItems: []api.TransactWriteItem{addN("tta", "c", 1)}}, nil)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := e.getN(t, "tta", "c"); n != "1" {
		t.Fatalf("counter %s", n)
	}
}

// recorder is a mutation hook that records what it sees.
type recorder struct {
	mu   sync.Mutex
	seen []string
}

func (r *recorder) Name() string { return "recorder" }
func (r *recorder) OnMutation(_ context.Context, m *engine.Mutation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, fmt.Sprintf("%s %s %s %s #%d", m.Tx.Origin.Op, m.Table.Name, m.Kind, m.Key["pk"].S, m.Tx.NextRecordIndex()))
	return nil
}

// The actions go through the engine's write path in one transaction: the
// mutation hooks see each write with the same Tx (record indexes 0, 1, ...),
// a ConditionCheck is not a mutation.
func TestHooks(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta", "ttb")
	r := &recorder{}
	e.eng.AddHook(r)
	if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: key("old")}); err != nil {
		t.Fatal(err)
	}
	r.seen = nil
	_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
		{Put: &api.Put{TableName: api.Ptr("tta"), Item: key("p")}},
		{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr("tta"), Key: key("old"), ConditionExpression: api.Ptr("attribute_exists(pk)")}},
		{Delete: &api.Delete{TableName: api.Ptr("tta"), Key: key("old")}},
		addN("ttb", "u", 1),
	}}, nil)
	if err == nil || !protocol.IsError(err, "ValidationException") {
		t.Fatalf("duplicate: %v", err)
	}
	_, err = e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
		{Put: &api.Put{TableName: api.Ptr("tta"), Item: key("p")}},
		{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr("ttb"), Key: key("none"), ConditionExpression: api.Ptr("attribute_not_exists(pk)")}},
		{Delete: &api.Delete{TableName: api.Ptr("tta"), Key: key("old")}},
		addN("ttb", "u", 1),
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := "[TransactWriteItems tta Put p #0 TransactWriteItems tta Delete old #1 TransactWriteItems ttb Update u #2]"
	if got := fmt.Sprint(r.seen); got != want {
		t.Fatalf("hooks saw %s\nwant %s", got, want)
	}
}

// The GC job clears tokens and markers older than TokenTTL (by commit time).
func TestGC(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("g"),
		TransactItems: []api.TransactWriteItem{addN("tta", "c", 1)}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "c", 1)}}, nil); err != nil {
		t.Fatal(err)
	}
	// Age the records: rewrite their commit time.
	space, err := e.db.Dir(ctx, txn.Dir)
	if err != nil {
		t.Fatal(err)
	}
	count := func() int {
		n, err := fdbx.Read(ctx, e.db, func(tr fdb.ReadTransaction) (int, error) {
			kvs, err := fdbx.ReadAll(tr, space.Bytes(), append(space.Bytes(), 0xFF))
			return len(kvs), err
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count(); n != 2 {
		t.Fatalf("%d records", n)
	}
	reg := jobs.NewRegistry()
	reg.Register(txn.KindTokenGC, e.x.GCHandler())
	q, err := jobs.NewQueue(ctx, e.db)
	if err != nil {
		t.Fatal(err)
	}
	runGC := func() {
		if _, err := q.Enqueue(ctx, txn.KindTokenGC, nil, nil); err != nil {
			t.Fatal(err)
		}
		r := &jobs.Runner{Queue: q, Registry: reg, Owner: "test"}
		for i := 0; i < 10; i++ {
			if _, err := r.RunOnce(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	runGC()
	if n := count(); n != 2 {
		t.Fatalf("fresh records cleared: %d left", n)
	}
	_, err = fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (bool, error) {
		kvs, err := fdbx.ReadAll(tr, space.Bytes(), append(space.Bytes(), 0xFF))
		if err != nil {
			return false, err
		}
		for _, kv := range kvs {
			tr.Set(kv.Key, fdbx.MarkerValue(time.Now().Add(-txn.TokenTTL-time.Minute), fdbx.MarkerPayload(kv.Value)))
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	runGC()
	if n := count(); n != 0 {
		t.Fatalf("%d records left", n)
	}
}

// flagger rewrites the big item with a flag, in its own transaction,
// during the first write it sees.
type flagger struct {
	e    *env
	item types.Item
	done atomic.Bool
}

func (f *flagger) Name() string { return "flagger" }
func (f *flagger) OnMutation(ctx context.Context, m *engine.Mutation) error {
	if f.done.CompareAndSwap(false, true) {
		it := types.CloneItem(f.item)
		it["flag"] = types.Bool(true)
		_, err := f.e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: it})
		return err
	}
	return nil
}

// A failure record committed under a token (here several FDB values long,
// with the ALL_OLD item) is replaced whole by the next success: its stale
// pieces must not corrupt the record, or the replay would apply again.
func TestTokenFailureRecordReplaced(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta")
	big := types.Item{"pk": types.S("big"), "d": types.S(strings.Repeat("x", 150_000))}
	if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: big}); err != nil {
		t.Fatal(err)
	}
	e.eng.AddHook(&flagger{e: e, item: big})
	in := &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("tok"), TransactItems: []api.TransactWriteItem{
		{Update: &api.Update{TableName: api.Ptr("tta"), Key: key("big"), UpdateExpression: api.Ptr("SET touched = :t"),
			ConditionExpression:                 api.Ptr("attribute_not_exists(flag)"),
			ExpressionAttributeValues:           types.Values{":t": types.Bool(true)},
			ReturnValuesOnConditionCheckFailure: api.Ptr(api.ReturnValuesOnConditionCheckFailureAllOld)}},
		addN("tta", "c", 1),
	}}
	// Attempt 1 conflicts with the hook's write, attempt 2 sees the flag:
	// the cancellation (with the 150 KB item) is committed under the token.
	if _, err := e.x.TransactWriteItems(ctx, in, nil); fmt.Sprint(reasonCodes(err)) != "[ConditionalCheckFailed None]" {
		t.Fatalf("got %v", err)
	}
	if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: big}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := e.x.TransactWriteItems(ctx, in, nil); err != nil {
			t.Fatalf("#%d: %v", i, err)
		}
	}
	if n := e.getN(t, "tta", "c"); n != "1" {
		t.Fatalf("counter %s, want 1", n)
	}
}

// 100 actions on two tables in one transaction, every commit reported as
// commit_unknown_result; then 100 Get of them in one read.
func TestHundredActions(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tta", "ttb")
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.UnknownNext(2)
	var items []api.TransactWriteItem
	var gets []api.TransactGetItem
	for i := 0; i < txn.MaxItems; i++ {
		table := []string{"tta", "ttb"}[i%2]
		items = append(items, addN(table, fmt.Sprint("k", i), i))
		gets = append(gets, api.TransactGetItem{Get: &api.Get{TableName: api.Ptr(table), Key: key(fmt.Sprint("k", i)), ProjectionExpression: api.Ptr("n")}})
	}
	out, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: items, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.ConsumedCapacity) != 2 || *out.ConsumedCapacity[0].TableName != "tta" || *out.ConsumedCapacity[0].CapacityUnits != 100 || *out.ConsumedCapacity[1].CapacityUnits != 100 {
		t.Fatalf("consumed %+v", out.ConsumedCapacity)
	}
	if f.MarkerHits.Load() != 1 {
		t.Fatalf("marker hits %d", f.MarkerHits.Load())
	}
	e.db.SetFaults(nil)
	g, err := e.x.TransactGetItems(ctx, &api.TransactGetItemsInput{TransactItems: gets, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range g.Responses {
		if len(r.Item) != 1 || r.Item["n"].N != fmt.Sprint(i) {
			t.Fatalf("#%d: %v", i, r.Item)
		}
	}
	if *g.ConsumedCapacity[0].CapacityUnits != 100 {
		t.Fatalf("get consumed %+v", g.ConsumedCapacity)
	}
	items = append(items, addN("tta", "k100", 1))
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: items}, nil); !protocol.IsError(err, "ValidationException") {
		t.Fatalf("101 actions: %v", err)
	}
}

// TransactGetItems: an empty key value is a plain ValidationException, every
// other key error a cancellation with a ValidationError reason (ExtendDB
// suite, tests/test_transaction_key_size_validation.py).
func TestGetKeyErrors(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "tgk")
	get := func(k types.Item) *api.TransactGetItemsInput {
		return &api.TransactGetItemsInput{TransactItems: []api.TransactGetItem{
			{Get: &api.Get{TableName: api.Ptr("tgk"), Key: key("a")}}, {Get: &api.Get{TableName: api.Ptr("tgk"), Key: k}}}}
	}
	for name, k := range map[string]types.Item{
		"empty": {"pk": types.S("")},
	} {
		_, err := e.x.TransactGetItems(ctx, get(k))
		if !protocol.IsError(err, "ValidationException") {
			t.Errorf("%s: got %v, want ValidationException", name, err)
		}
	}
	for name, k := range map[string]types.Item{
		"invalid type":  {"pk": types.Bool(true)},
		"too large":     {"pk": types.S(strings.Repeat("x", 2049))},
		"type mismatch": {"pk": types.N("1")},
		"extra":         {"pk": types.S("b"), "x": types.S("y")},
	} {
		_, err := e.x.TransactGetItems(ctx, get(k))
		if c := reasonCodes(err); len(c) != 2 || c[1] != "ValidationError" {
			t.Errorf("%s: got %v, want a ValidationError reason", name, err)
		}
	}
}

// A token replay naming a table that was deleted and recreated with another
// key schema answers the key error as DynamoDB Local does, not an internal
// error (found by test/differential).
func TestTokenReplayRecreatedTable(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "ttr")
	in := &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("tok"), TransactItems: []api.TransactWriteItem{
		{Put: &api.Put{TableName: api.Ptr("ttr"), Item: key("a")}}}, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)}
	if _, err := e.x.TransactWriteItems(ctx, in, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.cat.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr("ttr")}); err != nil {
		t.Fatal(err)
	}
	_, err := e.cat.CreateTable(ctx, &api.CreateTableInput{
		TableName:            api.Ptr("ttr"),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))}},
		KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
		BillingMode:          api.Ptr(api.BillingModePayPerRequest),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.x.TransactWriteItems(ctx, in, nil)
	if !protocol.IsError(err, "ValidationException") {
		t.Fatalf("replay: got %v, want ValidationException (DynamoDB Local)", err)
	}
	// A key that still fits replays the first answer.
	in2 := &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("tok2"), TransactItems: []api.TransactWriteItem{
		{Put: &api.Put{TableName: api.Ptr("ttr"), Item: types.Item{"pk": types.N("1")}}}}, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)}
	for i := 0; i < 2; i++ {
		out, err := e.x.TransactWriteItems(ctx, in2, nil)
		if err != nil || len(out.ConsumedCapacity) != 1 {
			t.Fatalf("#%d: %v %+v", i, err, out)
		}
	}
}

// The phases of TransactWriteItems: the tables, then the keys with their
// first fault alone, then the duplicates, and only then the items, whose
// faults are reasons (ExtendDB suite, tests/test_transact_write_phase_order.py).
func TestWritePhases(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "phase")
	put := func(table string, it types.Item) api.TransactWriteItem {
		return api.TransactWriteItem{Put: &api.Put{TableName: api.Ptr(table), Item: it}}
	}
	update := func(pk, u string, vals types.Values) api.TransactWriteItem {
		return api.TransactWriteItem{Update: &api.Update{TableName: api.Ptr("phase"), Key: key(pk), UpdateExpression: api.Ptr(u), ExpressionAttributeValues: vals}}
	}
	fails := api.TransactWriteItem{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr("phase"), Key: key("absent"), ConditionExpression: api.Ptr("attribute_exists(pk)")}}
	badKey := put("phase", types.Item{"pk": types.N("1")})
	one := types.Values{":n": types.N("1")}
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
		put("phase", types.Item{"pk": types.S("s"), "s": types.S("text")})}}, nil); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		items []api.TransactWriteItem
		typ   string
		codes []string
	}{
		{"a missing table before a wrong key", []api.TransactWriteItem{badKey, put("nowhere", key("a"))}, "ResourceNotFoundException", nil},
		{"the first key fault alone", []api.TransactWriteItem{fails, badKey, badKey}, "TransactionCanceledException", []string{"None", "ValidationError", "None"}},
		{"a wrong key before duplicates", []api.TransactWriteItem{put("phase", key("a")), put("phase", key("a")), badKey}, "TransactionCanceledException", []string{"None", "None", "ValidationError"}},
		{"duplicates before the items", []api.TransactWriteItem{fails, put("phase", key("a")), put("phase", key("a"))}, "ValidationException", nil},
		{"an update of the key", []api.TransactWriteItem{fails, update("a", "SET pk = :n", one)}, "TransactionCanceledException", []string{"None", "ValidationError"}},
		{"an update that cannot apply, with the other reasons", []api.TransactWriteItem{fails, update("s", "ADD s :n", one), update("b", "SET x = y", nil)},
			"TransactionCanceledException", []string{"ConditionalCheckFailed", "ValidationError", "ValidationError"}},
	} {
		c.items = append(c.items[:len(c.items):len(c.items)], put("phase", key("written")))
		if c.codes != nil {
			c.codes = append(c.codes, "None")
		}
		_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: c.items}, nil)
		if !protocol.IsError(err, c.typ) || !slices.Equal(reasonCodes(err), c.codes) {
			t.Errorf("%s: got %v %v, want %s %v", c.name, err, reasonCodes(err), c.typ, c.codes)
		}
	}
	out, err := e.eng.GetItem(ctx, &api.GetItemInput{TableName: api.Ptr("phase"), Key: key("written")})
	if err != nil || out.Item != nil {
		t.Errorf("a cancelled transaction wrote %v (%v)", out, err)
	}
	for _, tok := range []string{"", strings.Repeat("x", 37)} {
		if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: &tok, TransactItems: []api.TransactWriteItem{put("phase", key("a"))}}, nil); !protocol.IsError(err, "ValidationException") {
			t.Errorf("token of %d characters: got %v", len(tok), err)
		}
	}
}

// TransactGetItems leaves out an Item of which the projection keeps
// nothing; a SELECT of a transaction gives an empty one.
func TestEmptyProjection(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "proj")
	if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("proj", "a", 1)}}, nil); err != nil {
		t.Fatal(err)
	}
	in := &api.TransactGetItemsInput{TransactItems: []api.TransactGetItem{
		{Get: &api.Get{TableName: api.Ptr("proj"), Key: key("a"), ProjectionExpression: api.Ptr("nothing")}},
		{Get: &api.Get{TableName: api.Ptr("proj"), Key: key("absent")}}}}
	out, err := e.x.TransactGetItems(ctx, in)
	if err != nil || out.Responses[0].Item != nil || out.Responses[1].Item != nil {
		t.Errorf("TransactGetItems: %+v %v", out, err)
	}
	out, err = e.x.ReadPartiQL(ctx, in)
	if err != nil || out.Responses[0].Item == nil || len(out.Responses[0].Item) != 0 || out.Responses[1].Item != nil {
		t.Errorf("ReadPartiQL: %+v %v", out, err)
	}
}
