package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// failHook fails the write of the item whose pk is "boom": with a plain
// error (an internal failure of that transaction) or with a client error.
type failHook struct{ client bool }

func (failHook) Name() string { return "fail" }

func (h failHook) OnMutation(_ context.Context, m *engine.Mutation) error {
	if m.Key["pk"].S != "boom" {
		return nil
	}
	if h.client {
		return protocol.NewValidationException("refused by hook")
	}
	return errors.New("hook failure")
}

// junkHook writes 3 MB beside every item (inside the table's prefix, so
// inside the test's root): five such writes do not fit in one transaction.
type junkHook struct{}

func (junkHook) Name() string { return "junk" }

func (junkHook) OnMutation(_ context.Context, m *engine.Mutation) error {
	if m.New == nil {
		return nil
	}
	v := make([]byte, 90000)
	for i := 0; i < 34; i++ {
		k := append(append([]byte(nil), m.Table.Prefix...), []byte(fmt.Sprintf("zjunk/%s/%02d", m.Key["pk"].S, i))...)
		m.Tx.Tr.Set(fdb.Key(k), v)
	}
	return nil
}

func bigPut(pk string, size int) api.WriteRequest {
	return api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S(pk), "v": types.S(strings.Repeat("q", size))}}}
}

func count(t *testing.T, e *engine.Engine, table string) int {
	t.Helper()
	n := 0
	var esk types.Item
	for {
		out, err := e.Scan(context.Background(), &api.ScanInput{TableName: api.Ptr(table), Select: api.Ptr(api.SelectCount), ExclusiveStartKey: esk})
		if err != nil {
			t.Fatal(err)
		}
		n += int(out.Count)
		if out.LastEvaluatedKey == nil {
			return n
		}
		esk = out.LastEvaluatedKey
	}
}

// 25 items of 390 KB (about 9.75 MB) are written by several transactions;
// each item is charged separately.
func TestBatchWriteLarge(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "bwbig", false)
	var reqs []api.WriteRequest
	for i := 0; i < 25; i++ {
		reqs = append(reqs, bigPut(fmt.Sprintf("k%02d", i), 390000))
	}
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwbig": reqs},
		ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.UnprocessedItems) != 0 || out.UnprocessedItems == nil {
		t.Fatalf("unprocessed %v", out.UnprocessedItems)
	}
	// 390 005 bytes: 381 units each.
	if len(out.ConsumedCapacity) != 1 || *out.ConsumedCapacity[0].CapacityUnits != 25*381 {
		t.Fatalf("capacity %+v", out.ConsumedCapacity)
	}
	if n := count(t, e, "bwbig"); n != 25 {
		t.Fatalf("%d items", n)
	}
}

// A transaction that fails while others committed leaves exactly its
// requests in UnprocessedItems; a failure of every transaction is an error;
// a client error from a hook is returned as is.
func TestBatchWriteUnprocessed(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	e.AddHook(failHook{})
	createTable(t, cat, "bwfail", false)
	var reqs []api.WriteRequest
	for i := 0; i < 12; i++ {
		reqs = append(reqs, bigPut(fmt.Sprintf("k%02d", i), 390000))
	}
	reqs = append(reqs, bigPut("boom", 390000))
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwfail": reqs}})
	if err != nil {
		t.Fatal(err)
	}
	un := out.UnprocessedItems["bwfail"]
	// Transactions of at most 2 MB of items: 5, 5, then k10, k11 and boom.
	if len(un) != 3 || un[2].PutRequest.Item["pk"].S != "boom" || un[0].PutRequest.Item["pk"].S != "k10" {
		t.Fatalf("unprocessed %d", len(un))
	}
	if n := count(t, e, "bwfail"); n != 10 {
		t.Fatalf("%d items written", n)
	}
	// Nothing committed: the error itself.
	_, err = e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwfail": {bigPut("boom", 10)}}})
	if err == nil || err.Error() != "hook failure" {
		t.Fatalf("err %v", err)
	}

	e2, cat2 := newEngine(t)
	e2.AddHook(failHook{client: true})
	createTable(t, cat2, "bwfail", false)
	_, err = e2.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwfail": {bigPut("a", 10), bigPut("boom", 10)}}})
	wantMessage(t, err, "refused by hook")
}

// A group of writes too large for one transaction (hooks add their own
// writes) is split until it fits.
func TestBatchWriteSplitsTooLarge(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	e.AddHook(junkHook{})
	createTable(t, cat, "bwsplit", false)
	var reqs []api.WriteRequest
	for i := 0; i < 5; i++ {
		reqs = append(reqs, bigPut(fmt.Sprintf("k%d", i), 300000))
	}
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwsplit": reqs}})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.UnprocessedItems) != 0 {
		t.Fatalf("unprocessed %v", out.UnprocessedItems)
	}
	if n := count(t, e, "bwsplit"); n != 5 {
		t.Fatalf("%d items", n)
	}
}

// BatchGetItem stops before 16 MB of items: the other keys come back in
// UnprocessedKeys with the table's parameters, and a second call gets them.
func TestBatchGetUnprocessed(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "bgbig", false)
	var keyList []types.Item
	for i := 0; i < 45; i += 5 {
		var reqs []api.WriteRequest
		for j := i; j < i+5; j++ {
			reqs = append(reqs, bigPut(fmt.Sprintf("k%02d", j), 399000))
			keyList = append(keyList, types.Item{"pk": types.S(fmt.Sprintf("k%02d", j))})
		}
		if _, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bgbig": reqs}}); err != nil {
			t.Fatal(err)
		}
	}
	in := &api.BatchGetItemInput{RequestItems: map[string]api.KeysAndAttributes{"bgbig": {Keys: keyList, ProjectionExpression: api.Ptr("pk"),
		ConsistentRead: api.Ptr(true)}}, ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)}
	out, err := e.BatchGetItem(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	// 16 MB / 399 005 bytes: 42 items (as DynamoDB Local), whole item sizes
	// count even with a projection.
	got := out.Responses["bgbig"]
	un := out.UnprocessedKeys["bgbig"]
	if len(got) != 42 || len(un.Keys) != 3 || *un.ProjectionExpression != "pk" || !*un.ConsistentRead {
		t.Fatalf("%d items, unprocessed %+v", len(got), un)
	}
	if *out.ConsumedCapacity[0].CapacityUnits != 42*98 {
		t.Fatalf("capacity %v", *out.ConsumedCapacity[0].CapacityUnits)
	}
	out, err = e.BatchGetItem(ctx, &api.BatchGetItemInput{RequestItems: out.UnprocessedKeys})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Responses["bgbig"]) != 3 || len(out.UnprocessedKeys) != 0 || len(out.Responses["bgbig"][0]) != 1 {
		t.Fatalf("second call %+v", out)
	}
}

// A batch whose transaction keeps conflicting until its retry budget is
// spent leaves its requests in UnprocessedItems, without an error (it used
// to answer 500; found by test/differential's load test). Its commits all
// failed as conflicts (fdbx.RetryError.MaybeCommitted is false): nothing
// to settle (see also TestBatchWriteConflictsOnlyNotSettled).
func TestBatchWriteContended(t *testing.T) {
	ctx := fdbx.WithRetryDeadline(context.Background(), time.Now())
	e, cat := newEngine(t)
	createTable(t, cat, "bwcont", false)
	f := &fdbx.Faults{}
	f.ConflictNext(1)
	e.DB.SetFaults(f)
	defer e.DB.SetFaults(nil)
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwcont": {
		{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S("a")}}},
		{DeleteRequest: &api.DeleteRequest{Key: types.Item{"pk": types.S("b")}}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(out.UnprocessedItems["bwcont"]); n != 2 || f.InjectedConflicts.Load() != 1 {
		t.Fatalf("unprocessed: %+v (conflicts %d)", out.UnprocessedItems, f.InjectedConflicts.Load())
	}
	if get(t, e, "bwcont", types.Item{"pk": types.S("a")}) != nil {
		t.Fatal("an unprocessed put was applied")
	}
}

// A group that committed, then got commit_unknown_result with its retry
// budget spent, is processed: its marker is read back, its capacity is
// charged, and it never comes back in UnprocessedItems (the client would
// resend it after the writes made since and undo them). It used to be
// answered unprocessed.
func TestBatchWriteUnknownCommitted(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "bwunk", false)
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	defer e.DB.SetFaults(nil)
	// The first attempt of each group still runs; a retry does not.
	spent := fdbx.WithRetryDeadline(ctx, time.Now())

	f.UnknownNext(1)
	out, err := e.BatchWriteItem(spent, &api.BatchWriteItemInput{
		RequestItems:           map[string][]api.WriteRequest{"bwunk": {{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S("one"), "v": types.S("A")}}}}},
		ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
	if err != nil {
		t.Fatal(err)
	}
	// Two commits: the group's, then the settling transaction's
	// (settleGroup), which found the marker and wrote nothing.
	if f.InjectedUnknown.Load() != 1 || f.Commits.Load() != 2 {
		t.Fatalf("unknown %d, commits %d", f.InjectedUnknown.Load(), f.Commits.Load())
	}
	if len(out.UnprocessedItems) != 0 {
		t.Fatalf("unprocessed %v", out.UnprocessedItems)
	}
	if len(out.ConsumedCapacity) != 1 || *out.ConsumedCapacity[0].CapacityUnits != 1 {
		t.Fatalf("capacity %+v", out.ConsumedCapacity)
	}

	// Several groups (5, 5 and 2 items of 390 KB): only the first one gets
	// the unknown result, every one is processed.
	var reqs []api.WriteRequest
	for i := 0; i < 12; i++ {
		reqs = append(reqs, bigPut(fmt.Sprintf("k%02d", i), 390000))
	}
	f.UnknownNext(1)
	out, err = e.BatchWriteItem(spent, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwunk": reqs},
		ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
	if err != nil {
		t.Fatal(err)
	}
	// Three groups and one settling transaction more.
	if f.InjectedUnknown.Load() != 2 || f.Commits.Load() != 6 {
		t.Fatalf("unknown %d, commits %d", f.InjectedUnknown.Load(), f.Commits.Load())
	}
	if len(out.UnprocessedItems) != 0 {
		t.Fatalf("unprocessed %d", len(out.UnprocessedItems["bwunk"]))
	}
	if len(out.ConsumedCapacity) != 1 || *out.ConsumedCapacity[0].CapacityUnits != 12*381 {
		t.Fatalf("capacity %+v", out.ConsumedCapacity)
	}
	if n := count(t, e, "bwunk"); n != 13 {
		t.Fatalf("%d items", n)
	}
}
