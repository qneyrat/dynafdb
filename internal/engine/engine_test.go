package engine_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

func createTable(t *testing.T, cat *catalog.Catalog, name string, withSort bool) *catalog.Table {
	t.Helper()
	in := &api.CreateTableInput{
		TableName:            api.Ptr(name),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
		BillingMode:          api.Ptr(api.BillingModePayPerRequest),
	}
	if withSort {
		in.AttributeDefinitions = append(in.AttributeDefinitions, api.AttributeDefinition{AttributeName: api.Ptr("sk"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))})
		in.KeySchema = append(in.KeySchema, api.KeySchemaElement{AttributeName: api.Ptr("sk"), KeyType: api.Ptr(api.KeyType("RANGE"))})
	}
	if _, err := cat.CreateTable(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	tb, err := cat.Get(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func get(t *testing.T, e *engine.Engine, table string, key types.Item) types.Item {
	t.Helper()
	out, err := e.GetItem(context.Background(), &api.GetItemInput{TableName: api.Ptr(table), Key: key, ConsistentRead: api.Ptr(true)})
	if err != nil {
		t.Fatal(err)
	}
	return out.Item
}

func chunkCount(t *testing.T, e *engine.Engine, tb *catalog.Table, key types.Item) int {
	t.Helper()
	b, en, err := keys.ItemRange(tb.Prefix, tb.KeySchema, key)
	if err != nil {
		t.Fatal(err)
	}
	n, err := fdbx.Read(context.Background(), e.DB, func(tr fdb.ReadTransaction) (int, error) {
		kvs, err := fdbx.ReadAll(tr, b, en)
		return len(kvs), err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestLargeItemsChunked(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	tb := createTable(t, cat, "big", false)
	key := types.Item{"pk": types.S("k")}
	big := types.Item{"pk": types.S("k"), "data": types.S(strings.Repeat("x", 409600-7))} // exactly 409600 bytes
	if err := types.ValidateItemSize(big); err != nil {
		t.Fatalf("test item: %v", err)
	}
	out, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("big"), Item: big, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
	if err != nil {
		t.Fatal(err)
	}
	if *out.ConsumedCapacity.CapacityUnits != 400 {
		t.Fatalf("capacity %v", *out.ConsumedCapacity.CapacityUnits)
	}
	if n := chunkCount(t, e, tb, key); n != 5 {
		t.Fatalf("%d chunks, want 5", n)
	}
	if got := get(t, e, "big", key); !types.EqualItems(got, big) {
		t.Fatal("big item differs")
	}
	// Shrink it: no stale chunk is left.
	small := types.Item{"pk": types.S("k"), "data": types.S("y")}
	if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("big"), Item: small}); err != nil {
		t.Fatal(err)
	}
	if n := chunkCount(t, e, tb, key); n != 1 {
		t.Fatalf("%d chunks after shrink", n)
	}
	if got := get(t, e, "big", key); !types.EqualItems(got, small) {
		t.Fatalf("got %v", got)
	}
	// One byte too many.
	big["data"] = types.S(strings.Repeat("x", 409600-6)) // 409601 bytes
	_, err = e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("big"), Item: big})
	if pe, ok := protocol.AsError(err); !ok || pe.Message != types.MsgItemTooLarge {
		t.Fatalf("err %v", err)
	}
	// UpdateItem growing past 400 KB.
	_, err = e.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("big"), Key: key, UpdateExpression: api.Ptr("SET d2 = :v"),
		ExpressionAttributeValues: types.Values{":v": types.S(strings.Repeat("z", 409600))}})
	if pe, ok := protocol.AsError(err); !ok || pe.Message != types.MsgUpdateItemTooLarge {
		t.Fatalf("err %v", err)
	}
	// Delete clears every chunk.
	if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("big"), Item: types.Item{"pk": types.S("k"), "data": types.S(strings.Repeat("x", 300000))}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("big"), Key: key}); err != nil {
		t.Fatal(err)
	}
	if n := chunkCount(t, e, tb, key); n != 0 {
		t.Fatalf("%d chunks after delete", n)
	}
}

// An UpdateItem ADD whose commit result is unknown is applied once and
// answers the response stored in its marker.
func TestUpdateIdempotentOnUnknownResult(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "ctr", false)
	key := types.Item{"pk": types.S("c")}
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	for i := 1; i <= 3; i++ {
		f.UnknownNext(1)
		ctx := protocolCtx(fmt.Sprintf("req-%d", i))
		out, err := e.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("ctr"), Key: key,
			UpdateExpression: api.Ptr("ADD n :one"), ExpressionAttributeValues: types.Values{":one": types.N("1")},
			ReturnValues: api.Ptr(api.ReturnValueUpdatedNew), ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
		if err != nil {
			t.Fatal(err)
		}
		if out.Attributes["n"].N != fmt.Sprint(i) || out.ConsumedCapacity == nil {
			t.Fatalf("round %d: %v", i, out.Attributes)
		}
	}
	if got := get(t, e, "ctr", key)["n"].N; got != "3" {
		t.Fatalf("n = %s, want 3", got)
	}
	if f.MarkerHits.Load() != 3 {
		t.Fatalf("marker hits %d", f.MarkerHits.Load())
	}
	// A conditional put after an unknown result does not fail on its own write.
	f.UnknownNext(1)
	_, err := e.PutItem(protocolCtx("req-put"), &api.PutItemInput{TableName: api.Ptr("ctr"), Item: types.Item{"pk": types.S("new")},
		ConditionExpression: api.Ptr("attribute_not_exists(pk)")})
	if err != nil {
		t.Fatalf("conditional put: %v", err)
	}
	_ = ctx
}

// protocolCtx stands for a request context; without one the engine
// generates a request ID per call, which is all the marker needs.
func protocolCtx(string) context.Context { return context.Background() }

func TestConcurrentAdds(t *testing.T) {
	e, cat := newEngine(t)
	createTable(t, cat, "ctr", false)
	key := types.Item{"pk": types.S("c")}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.UpdateItem(context.Background(), &api.UpdateItemInput{TableName: api.Ptr("ctr"), Key: key,
				UpdateExpression: api.Ptr("ADD n :one"), ExpressionAttributeValues: types.Values{":one": types.N("1")}})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := get(t, e, "ctr", key)["n"].N; got != "20" {
		t.Fatalf("n = %s", got)
	}
}

type recHook struct {
	mu   sync.Mutex
	muts []string
	fail error
}

func (h *recHook) Name() string { return "rec" }

func (h *recHook) OnMutation(_ context.Context, m *engine.Mutation) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.fail != nil {
		return h.fail
	}
	h.muts = append(h.muts, fmt.Sprintf("%s %s old=%v new=%v rec=%d", m.Kind, m.Key["pk"].S, m.Old != nil, m.New != nil, m.Tx.NextRecordIndex()))
	m.Consumed.AddGSI("g", 1)
	// Hooks write in the same transaction.
	m.Tx.Tr.Set(fdb.Key(append(append([]byte(nil), m.Table.Prefix...), 'z')), []byte(m.Kind.String()))
	return nil
}

func TestMutationHooks(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	h := &recHook{}
	e.AddHook(h)
	createTable(t, cat, "hooked", false)
	key := types.Item{"pk": types.S("a")}
	if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("hooked"), Item: types.Item{"pk": types.S("a"), "v": types.N("1")}}); err != nil {
		t.Fatal(err)
	}
	out, err := e.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("hooked"), Key: key, UpdateExpression: api.Ptr("SET v = :v"),
		ExpressionAttributeValues: types.Values{":v": types.N("2")}, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityIndexes)})
	if err != nil {
		t.Fatal(err)
	}
	if out.ConsumedCapacity.GlobalSecondaryIndexes["g"].CapacityUnits == nil || *out.ConsumedCapacity.CapacityUnits != 2 {
		t.Fatalf("capacity %+v", out.ConsumedCapacity)
	}
	if _, err := e.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("hooked"), Key: key}); err != nil {
		t.Fatal(err)
	}
	// Deleting a missing item calls no hook.
	if _, err := e.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("hooked"), Key: key}); err != nil {
		t.Fatal(err)
	}
	want := []string{"Put a old=false new=true rec=0", "Update a old=true new=true rec=0", "Delete a old=true new=false rec=0"}
	if fmt.Sprint(h.muts) != fmt.Sprint(want) {
		t.Fatalf("mutations %v", h.muts)
	}
	// A hook error aborts the write.
	h.fail = protocol.NewValidationException("index key bad")
	_, err = e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("hooked"), Item: types.Item{"pk": types.S("b")}})
	if !protocol.IsError(err, "ValidationException") {
		t.Fatalf("err %v", err)
	}
	h.fail = nil
	if get(t, e, "hooked", types.Item{"pk": types.S("b")}) != nil {
		t.Fatal("aborted write was applied")
	}
	// Stats hook: DescribeTable counts.
	if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("hooked"), Item: types.Item{"pk": types.S("c"), "v": types.S("12345")}}); err != nil {
		t.Fatal(err)
	}
	d, err := cat.DescribeTable(ctx, &api.DescribeTableInput{TableName: api.Ptr("hooked")})
	if err != nil {
		t.Fatal(err)
	}
	if *d.Table.ItemCount != 1 || *d.Table.TableSizeBytes != int64(types.ItemSize(types.Item{"pk": types.S("c"), "v": types.S("12345")})) {
		t.Fatalf("count %d size %d", *d.Table.ItemCount, *d.Table.TableSizeBytes)
	}
}

func TestScanItems(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	tb := createTable(t, cat, "rng", true)
	for i := 0; i < 6; i++ {
		item := types.Item{"pk": types.S("p"), "sk": types.N(fmt.Sprint(i))}
		if i%2 == 0 { // chunked items in between
			item["blob"] = types.S(strings.Repeat("b", 200000))
		}
		if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("rng"), Item: item}); err != nil {
			t.Fatal(err)
		}
	}
	b, en, err := keys.PartitionRange(tb.Prefix, types.S("p"))
	if err != nil {
		t.Fatal(err)
	}
	scan := func(o engine.RangeOptions) ([]string, engine.ScanResult) {
		var got []string
		res, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (engine.ScanResult, error) {
			got = got[:0]
			return engine.ScanItems(tr, tb, o, func(r engine.ItemRecord) (bool, error) {
				got = append(got, r.Item["sk"].N)
				return true, nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		return got, res
	}
	got, res := scan(engine.RangeOptions{Begin: b, End: en})
	if fmt.Sprint(got) != "[0 1 2 3 4 5]" || res.More {
		t.Fatalf("forward %v %+v", got, res)
	}
	got, _ = scan(engine.RangeOptions{Begin: b, End: en, Reverse: true})
	if fmt.Sprint(got) != "[5 4 3 2 1 0]" {
		t.Fatalf("reverse %v", got)
	}
	// Pages of 4 then the rest, forward and backward.
	got, res = scan(engine.RangeOptions{Begin: b, End: en, Limit: 4})
	if fmt.Sprint(got) != "[0 1 2 3]" || !res.More {
		t.Fatalf("page %v %+v", got, res)
	}
	got, res = scan(engine.RangeOptions{Begin: res.ResumeBegin, End: res.ResumeEnd})
	if fmt.Sprint(got) != "[4 5]" || res.More {
		t.Fatalf("page 2 %v", got)
	}
	got, res = scan(engine.RangeOptions{Begin: b, End: en, Reverse: true, Limit: 3, Snapshot: true})
	if fmt.Sprint(got) != "[5 4 3]" || !res.More {
		t.Fatalf("reverse page %v", got)
	}
	got, _ = scan(engine.RangeOptions{Begin: res.ResumeBegin, End: res.ResumeEnd, Reverse: true})
	if fmt.Sprint(got) != "[2 1 0]" {
		t.Fatalf("reverse page 2 %v", got)
	}
	// Byte budget: stops after the item that crosses it.
	got, res = scan(engine.RangeOptions{Begin: b, End: en, MaxBytes: 250000})
	if fmt.Sprint(got) != "[0 1 2]" || !res.More {
		t.Fatalf("bytes %v", got)
	}
	// ReadItems in parallel.
	st, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) ([]engine.Stored, error) {
		return engine.ReadItems(tr, tb, []types.Item{{"pk": types.S("p"), "sk": types.N("2")}, {"pk": types.S("p"), "sk": types.N("9")}})
	})
	if err != nil || st[0].Item == nil || st[1].Item != nil || st[0].Size == 0 {
		t.Fatalf("ReadItems %v %v", st, err)
	}
}

func TestTableRecreatedDuringWrite(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	tb := createTable(t, cat, "gone", false)
	op, err := e.PreparePut(tb, &api.PutItemInput{TableName: api.Ptr("gone"), Item: types.Item{"pk": types.S("a")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr("gone")}); err != nil {
		t.Fatal(err)
	}
	createTable(t, cat, "gone", false)
	_, err = e.Write(ctx, engine.Origin{Op: "PutItem"}, op)
	if !protocol.IsError(err, "ResourceNotFoundException") {
		t.Fatalf("err %v", err)
	}
}

func TestMarkerGC(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	for _, name := range []string{"gc-a", "gc-b"} {
		createTable(t, cat, name, false)
		// One fresh marker from a real write, one old marker written by hand.
		if _, err := e.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr(name), Key: types.Item{"pk": types.S("k")},
			UpdateExpression: api.Ptr("ADD n :one"), ExpressionAttributeValues: types.Values{":one": types.N("1")}}); err != nil {
			t.Fatal(err)
		}
		tb, _ := cat.Get(ctx, name)
		if _, err := fdbx.Run(ctx, e.DB, func(tr fdb.Transaction) (struct{}, error) {
			tr.Set(fdb.Key(keys.MarkerKey(tb.Prefix, []byte("old-request"))), fdbx.MarkerValue(time.Now().Add(-time.Hour), []byte("{}")))
			// An expired time-ordered marker (MarkerID) in two pieces:
			// cleared by one ClearRange, not by the scan.
			old := keys.MarkerKey(tb.Prefix, []byte(engine.MarkerID(time.Now().Add(-engine.MarkerTTL-time.Minute))))
			tr.Set(fdb.Key(old), fdbx.MarkerValue(time.Now(), []byte("{}")))
			tr.Set(fdb.Key(keys.AppendUint(append([]byte(nil), old...), 1)), []byte("piece"))
			return struct{}{}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	count := func() int {
		n := 0
		for _, name := range []string{"gc-a", "gc-b"} {
			tb, _ := cat.Get(ctx, name)
			b, en := keys.SpaceRange(tb.Prefix, keys.TagMarker)
			c, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (int, error) {
				kvs, err := fdbx.ReadAll(tr, b, en)
				return len(kvs), err
			})
			if err != nil {
				t.Fatal(err)
			}
			n += c
		}
		return n
	}
	if n := count(); n != 8 {
		t.Fatalf("%d marker keys before GC", n)
	}
	q, err := jobs.NewQueue(ctx, e.DB)
	if err != nil {
		t.Fatal(err)
	}
	reg := jobs.NewRegistry()
	reg.Register(engine.KindMarkerGC, e.MarkerGCHandler())
	reg.Schedule(jobs.Schedule{Kind: engine.KindMarkerGC, Every: time.Hour})
	if n, err := (&jobs.Runner{Queue: q, Registry: reg}).RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("gc run %d %v", n, err)
	}
	if n := count(); n != 2 {
		t.Fatalf("%d markers after GC, want the 2 fresh ones", n)
	}
}

// The markers the cell keeps (batch groups, CreateTable, DeleteTable) are
// collected once old, and only then.
func TestCellMarkerGC(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "one", false)
	createTable(t, cat, "two", false)
	for i := range 40 { // over several shards
		it := types.Item{"pk": types.S(fmt.Sprint(i))}
		if _, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{
			"one": {{PutRequest: &api.PutRequest{Item: it}}}, "two": {{PutRequest: &api.PutRequest{Item: it}}}}}); err != nil {
			t.Fatal(err)
		}
	}
	dir, err := e.DB.Dir(ctx, "markers")
	if err != nil {
		t.Fatal(err)
	}
	count := func() int {
		n, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (int, error) {
			b, en := dir.FDBRangeKeys()
			kvs, err := fdbx.ReadAll(tr, b.FDBKey(), en.FDBKey())
			return len(kvs), err
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	gc := func(ahead time.Duration) {
		t.Helper()
		e.MarkerGCNow = func() time.Time { return time.Now().Add(ahead) }
		q, err := jobs.NewQueue(ctx, e.DB)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := q.Enqueue(ctx, engine.KindMarkerGC, nil, nil); err != nil {
			t.Fatal(err)
		}
		reg := jobs.NewRegistry()
		reg.Register(engine.KindMarkerGC, e.MarkerGCHandler())
		if n, err := (&jobs.Runner{Queue: q, Registry: reg}).RunOnce(ctx); err != nil || n != 1 {
			t.Fatalf("gc run %d %v", n, err)
		}
	}
	if n := count(); n != 42 {
		t.Fatalf("%d markers, want 40 batches and 2 CreateTable", n)
	}
	gc(engine.MarkerTTL - time.Minute)
	if n := count(); n != 42 {
		t.Errorf("%d markers after an early GC, want 42", n)
	}
	gc(engine.MarkerTTL + time.Minute)
	if n := count(); n != 0 {
		t.Errorf("%d markers after the GC, want none", n)
	}
}

// A non-idempotent write returning a 400 KB item: its marker spans several
// FDB values, survives an unknown commit result and is collected whole.
func TestLargeResponseMarker(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	tb := createTable(t, cat, "bigmark", false)
	key := types.Item{"pk": types.S("k")}
	if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("bigmark"),
		Item: types.Item{"pk": types.S("k"), "data": types.S(strings.Repeat("d", 300000)), "n": types.N("1")}}); err != nil {
		t.Fatal(err)
	}
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	f.UnknownNext(1)
	out, err := e.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("bigmark"), Key: key, UpdateExpression: api.Ptr("ADD n :one"),
		ExpressionAttributeValues: types.Values{":one": types.N("1")}, ReturnValues: api.Ptr(api.ReturnValueAllNew)})
	if err != nil {
		t.Fatal(err)
	}
	if out.Attributes["n"].N != "2" || len(out.Attributes["data"].S) != 300000 || f.MarkerHits.Load() != 1 {
		t.Fatalf("n=%s hits=%d", out.Attributes["n"].N, f.MarkerHits.Load())
	}
	if got := get(t, e, "bigmark", key)["n"].N; got != "2" {
		t.Fatalf("n = %s after unknown result", got)
	}
	// Conditional delete returning the big item.
	f.UnknownNext(1)
	del, err := e.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("bigmark"), Key: key, ConditionExpression: api.Ptr("attribute_exists(pk)"),
		ReturnValues: api.Ptr(api.ReturnValueAllOld)})
	if err != nil || len(del.Attributes["data"].S) != 300000 {
		t.Fatalf("delete: %v", err)
	}
	e.DB.SetFaults(nil)
	b, en := keys.SpaceRange(tb.Prefix, keys.TagMarker)
	countKeys := func() int {
		n, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (int, error) {
			kvs, err := fdbx.ReadAll(tr, b, en)
			return len(kvs), err
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := countKeys(); n < 6 {
		t.Fatalf("%d marker keys, want two markers of several pieces", n)
	}
	// Age every marker, then collect.
	if _, err := fdbx.Run(ctx, e.DB, func(tr fdb.Transaction) (struct{}, error) {
		kvs, err := fdbx.ReadAll(tr, b, en)
		if err != nil {
			return struct{}{}, err
		}
		for _, kv := range kvs {
			if _, err := keys.DecodeMarkerKey(tb.Prefix, kv.Key); err == nil {
				v := fdbx.MarkerValue(time.Now().Add(-time.Hour), fdbx.MarkerPayload(kv.Value))
				tr.Set(kv.Key, v)
			}
		}
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	e.MarkerGCNow = func() time.Time { return time.Now().Add(time.Hour) } // time-ordered IDs (MarkerID) age with the clock
	q, _ := jobs.NewQueue(ctx, e.DB)
	reg := jobs.NewRegistry()
	reg.Register(engine.KindMarkerGC, e.MarkerGCHandler())
	if _, err := q.Enqueue(ctx, engine.KindMarkerGC, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := (&jobs.Runner{Queue: q, Registry: reg}).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countKeys(); n != 0 {
		t.Fatalf("%d marker keys left", n)
	}
}

// ScanIndex over GSI and LSI entries written by hand with keys.GSIKey and
// keys.LSIKey (the index hook belongs to the index package).
func TestScanIndex(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	_, err := cat.CreateTable(ctx, &api.CreateTableInput{
		TableName: api.Ptr("idx"),
		AttributeDefinitions: []api.AttributeDefinition{
			{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))},
			{AttributeName: api.Ptr("sk"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))},
			{AttributeName: api.Ptr("g"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))},
			{AttributeName: api.Ptr("l"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))},
		},
		KeySchema: []api.KeySchemaElement{
			{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))},
			{AttributeName: api.Ptr("sk"), KeyType: api.Ptr(api.KeyType("RANGE"))},
		},
		GlobalSecondaryIndexes: []api.GlobalSecondaryIndex{{IndexName: api.Ptr("byg"),
			KeySchema:  []api.KeySchemaElement{{AttributeName: api.Ptr("g"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("ALL"))}}},
		LocalSecondaryIndexes: []api.LocalSecondaryIndex{{IndexName: api.Ptr("byl"),
			KeySchema: []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))},
				{AttributeName: api.Ptr("l"), KeyType: api.Ptr(api.KeyType("RANGE"))}},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("KEYS_ONLY"))}}},
		BillingMode: api.Ptr(api.BillingModePayPerRequest),
	})
	if err != nil {
		t.Fatal(err)
	}
	tb, _ := cat.Get(ctx, "idx")
	gsi, lsi := tb.Index("byg"), tb.Index("byl")
	var items []types.Item
	for i := 0; i < 5; i++ {
		item := types.Item{"pk": types.S("p"), "sk": types.N(fmt.Sprint(i)), "g": types.S("G"), "l": types.N(fmt.Sprint(10 - i))}
		if i == 2 {
			item["blob"] = types.S(strings.Repeat("b", 150000)) // chunked base item
		}
		items = append(items, item)
		if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("idx"), Item: item}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := fdbx.Run(ctx, e.DB, func(tr fdb.Transaction) (struct{}, error) {
		for _, it := range items {
			gk, ok, err := keys.GSIKey(tb.Prefix, gsi.Num, gsi.KeySchema, tb.KeySchema, it)
			if err != nil || !ok {
				return struct{}{}, fmt.Errorf("gsi key: %v", err)
			}
			tr.Set(fdb.Key(gk), nil)
			lk, ok, err := keys.LSIKey(tb.Prefix, lsi.Num, lsi.KeySchema, tb.KeySchema, it)
			if err != nil || !ok {
				return struct{}{}, fmt.Errorf("lsi key: %v", err)
			}
			tr.Set(fdb.Key(lk), nil)
		}
		// A dangling pointer is skipped.
		gk, _, _ := keys.GSIKey(tb.Prefix, gsi.Num, gsi.KeySchema, tb.KeySchema, types.Item{"pk": types.S("p"), "sk": types.N("99"), "g": types.S("G")})
		tr.Set(fdb.Key(gk), nil)
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	scan := func(ix *catalog.Index, o engine.RangeOptions) ([]string, engine.ScanResult) {
		var got []string
		res, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (engine.ScanResult, error) {
			got = got[:0]
			return engine.ScanIndex(tr, tb, ix, o, func(r engine.IndexRecord) (bool, error) {
				if r.Key["pk"].S != "p" || r.Item == nil || r.Size == 0 {
					return false, fmt.Errorf("bad record %+v", r.Key)
				}
				got = append(got, r.Item["sk"].N)
				return true, nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		return got, res
	}
	gb, ge, _ := keys.GSIPartitionRange(tb.Prefix, gsi.Num, types.S("G"))
	got, res := scan(gsi, engine.RangeOptions{Begin: gb, End: ge})
	if fmt.Sprint(got) != "[0 1 2 3 4]" || res.More {
		t.Fatalf("gsi %v %+v", got, res)
	}
	got, res = scan(gsi, engine.RangeOptions{Begin: gb, End: ge, Limit: 2})
	if fmt.Sprint(got) != "[0 1]" || !res.More {
		t.Fatalf("gsi page %v", got)
	}
	got, _ = scan(gsi, engine.RangeOptions{Begin: res.ResumeBegin, End: res.ResumeEnd})
	if fmt.Sprint(got) != "[2 3 4]" {
		t.Fatalf("gsi page 2 %v", got)
	}
	// LSI sorted by l = 10 - sk: sk descending when reading forward.
	lb, le, _ := keys.LSIPartitionRange(tb.Prefix, lsi.Num, types.S("p"))
	got, _ = scan(lsi, engine.RangeOptions{Begin: lb, End: le})
	if fmt.Sprint(got) != "[4 3 2 1 0]" {
		t.Fatalf("lsi %v", got)
	}
	got, res = scan(lsi, engine.RangeOptions{Begin: lb, End: le, Reverse: true, Limit: 3, Snapshot: true})
	if fmt.Sprint(got) != "[0 1 2]" || !res.More {
		t.Fatalf("lsi reverse %v", got)
	}
	got, _ = scan(lsi, engine.RangeOptions{Begin: res.ResumeBegin, End: res.ResumeEnd, Reverse: true})
	if fmt.Sprint(got) != "[3 4]" {
		t.Fatalf("lsi reverse page 2 %v", got)
	}
}
