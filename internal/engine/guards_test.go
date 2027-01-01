package engine_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Record indexes do not wrap past 65536 in one transaction: the next
// allocation reports ErrTooManyRecords.
func TestRecordIndexLimit(t *testing.T) {
	tx := engine.NewTx(fdb.Transaction{}, engine.Origin{}, time.Time{})
	for i := range engine.MaxRecords {
		if got := tx.NextRecordIndex(); int(got) != i {
			t.Fatalf("index %d allocated as %d", i, got)
		}
	}
	if err := tx.Err(); err != nil {
		t.Fatalf("after %d records: %v", engine.MaxRecords, err)
	}
	if got := tx.NextRecordIndex(); got != 0xFFFF {
		t.Fatalf("index past the limit: %d, want 65535 (no wrap to 0)", got)
	}
	if err := tx.Err(); !errors.Is(err, engine.ErrTooManyRecords) {
		t.Fatalf("past the limit: %v", err)
	}
	tx.NextRecordIndex()
	if err := tx.Err(); !errors.Is(err, engine.ErrTooManyRecords) {
		t.Fatalf("further past the limit: %v", err)
	}
}

// recordHog allocates n record indexes per mutation.
type recordHog struct{ n int }

func (recordHog) Name() string { return "record-hog" }
func (h recordHog) OnMutation(_ context.Context, m *engine.Mutation) error {
	for range h.n {
		m.Tx.NextRecordIndex()
	}
	return nil
}

// A write whose hooks allocate more record indexes than a versionstamp
// can tell apart fails in Apply and is not committed.
func TestApplyTooManyRecords(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "hog", false)
	e.AddHook(recordHog{n: engine.MaxRecords + 1})
	_, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("hog"), Item: types.Item{"pk": types.S("a")}})
	if !errors.Is(err, engine.ErrTooManyRecords) {
		t.Fatalf("got %v, want ErrTooManyRecords", err)
	}
	if it := get(t, e, "hog", types.Item{"pk": types.S("a")}); it != nil {
		t.Fatalf("written: %v", it)
	}
}

// A Put prepared against a descriptor without the GSI that UpdateTable
// adds before the write transaction is refused when the item gives the
// index key another type than declared, as UpdateItem's new item is.
func TestPutRevalidatedAgainstNewGSI(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	q, err := jobs.NewQueue(ctx, e.DB)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	e.AddHook(index.Hook{})
	mgr := &index.Manager{Catalog: cat}
	cat.SetIndexHooks(mgr.CatalogHooks())
	stale := createTable(t, cat, "late", false)

	bad := types.Item{"pk": types.S("a"), "g": types.N("1")}
	put, err := e.PreparePut(stale, &api.PutItemInput{TableName: api.Ptr("late"), Item: bad})
	if err != nil {
		t.Fatal(err)
	}
	upd, err := e.PrepareUpdate(stale, &api.UpdateItemInput{TableName: api.Ptr("late"), Key: types.Item{"pk": types.S("b")},
		UpdateExpression: api.Ptr("SET g = :g"), ExpressionAttributeValues: types.Values{":g": types.N("1")}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.UpdateTable(ctx, &api.UpdateTableInput{
		TableName:            api.Ptr("late"),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("g"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{
			IndexName:  api.Ptr("byg"),
			KeySchema:  []api.KeySchemaElement{{AttributeName: api.Ptr("g"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionTypeAll)},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		op   *engine.WriteOp
		key  types.Item
	}{{"put", put, types.Item{"pk": types.S("a")}}, {"update", upd, types.Item{"pk": types.S("b")}}} {
		want := types.MsgIndexKeyComputed
		if c.name == "put" {
			want = types.IndexKeyTypeError("g", types.KindS, types.KindN, "byg").Message
		}
		_, err := e.Write(ctx, engine.Origin{Op: "test"}, c.op)
		pe, ok := protocol.AsError(err)
		if !ok || pe.Name() != "ValidationException" || pe.Message != want {
			t.Errorf("%s: got %v, want ValidationException %q", c.name, err, want)
		}
		if it := get(t, e, "late", c.key); it != nil {
			t.Errorf("%s: written: %v", c.name, it)
		}
	}
}

// A group whose retry budget runs out on conflicts only is known not to
// have committed (fdbx.RetryError.MaybeCommitted is false): its requests go
// to UnprocessedItems without a settling transaction, which here would
// conflict too and turn the answer into an error.
func TestBatchWriteConflictsOnlyNotSettled(t *testing.T) {
	ctx := fdbx.WithRetryDeadline(context.Background(), time.Now().Add(100*time.Millisecond))
	e, cat := newEngine(t)
	createTable(t, cat, "bwonly", false)
	f := &fdbx.Faults{}
	f.ConflictNext(1 << 30)
	e.DB.SetFaults(f)
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwonly": {
		{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S("a")}}},
		{DeleteRequest: &api.DeleteRequest{Key: types.Item{"pk": types.S("b")}}},
	}}})
	e.DB.SetFaults(nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(out.UnprocessedItems["bwonly"]); n != 2 {
		t.Fatalf("unprocessed: %+v", out.UnprocessedItems)
	}
	if get(t, e, "bwonly", types.Item{"pk": types.S("a")}) != nil {
		t.Fatal("an unprocessed put was applied")
	}
}
