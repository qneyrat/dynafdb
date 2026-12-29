package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// fenceHook takes the table out of the catalog (catalog.FenceTx, as a move
// does at its fence) from another transaction, the first time it sees the
// item whose pk is at: the group writing it then finds no table.
type fenceHook struct {
	cat    *catalog.Catalog
	at     string
	once   sync.Once
	fenced *catalog.Table
	err    error
}

func (*fenceHook) Name() string { return "fence" }

func (h *fenceHook) OnMutation(ctx context.Context, m *engine.Mutation) error {
	if m.Key["pk"].S != h.at {
		return nil
	}
	h.once.Do(func() {
		h.fenced, h.err = fdbx.Run(ctx, h.cat.DB(), func(tr fdb.Transaction) (*catalog.Table, error) {
			return h.cat.FenceTx(tr, m.Table.Name, m.Table.ID)
		})
	})
	return h.err
}

// A BatchWriteItem whose table goes away (the fence of a move) after its
// first groups committed answers them processed and the others in
// UnprocessedItems, not ResourceNotFoundException: on that error the cells
// router replays the whole request in the table's new cell, and the early
// puts would land again over a write acknowledged in between (review M7).
func TestBatchWriteTableVanishes(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	h := &fenceHook{cat: cat, at: "k05"}
	e.AddHook(h)
	createTable(t, cat, "bwgone", false)
	var reqs []api.WriteRequest
	for i := 0; i < 13; i++ {
		reqs = append(reqs, bigPut(fmt.Sprintf("k%02d", i), 390000))
	}
	in := &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwgone": reqs}}
	// Transactions of at most 2 MB of items: k00-k04, k05-k09, whose
	// transaction finds the table fenced, then k10-k12, not run.
	out, err := e.BatchWriteItem(ctx, in)
	if h.err != nil || h.fenced == nil {
		t.Fatalf("fence: %v %v", h.fenced, h.err)
	}
	// The table is published again (the move's target now serves it).
	if _, perr := fdbx.Run(ctx, cat.DB(), func(tr fdb.Transaction) (*catalog.Table, error) { return cat.PublishTx(tr, h.fenced) }); perr != nil {
		t.Fatal(perr)
	}
	// Another client overwrites k00 (acknowledged).
	if _, perr := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("bwgone"), Item: types.Item{"pk": types.S("k00"), "v": types.S("B")}}); perr != nil {
		t.Fatal(perr)
	}
	switch {
	case protocol.IsError(err, "ResourceNotFoundException"):
		// What the router does with this answer: replay everything.
		if _, rerr := e.BatchWriteItem(ctx, in); rerr != nil {
			t.Fatal(rerr)
		}
	case err != nil:
		t.Fatal(err)
	default:
		un := out.UnprocessedItems["bwgone"]
		if len(un) != 8 || un[0].PutRequest.Item["pk"].S != "k05" || un[7].PutRequest.Item["pk"].S != "k12" {
			t.Fatalf("unprocessed %d: %+v", len(un), un)
		}
		// The client resends what it was told is unprocessed.
		if out2, rerr := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: out.UnprocessedItems}); rerr != nil || len(out2.UnprocessedItems) != 0 {
			t.Fatalf("resend: %v %+v", rerr, out2)
		}
	}
	if v := get(t, e, "bwgone", types.Item{"pk": types.S("k00")})["v"].S; v != "B" {
		t.Fatalf("the acknowledged write of k00 was lost (err of the batch: %v)", err)
	}
	if n := count(t, e, "bwgone"); n != 13 {
		t.Fatalf("%d items", n)
	}
}

// A group whose commit really happened (commit_unknown_result) and whose
// retry budget then ran out is settled from its marker: answered
// processed, not in UnprocessedItems (review C6; see also
// TestReviewBatchUnprocessedButCommitted). When even settling fails, the
// request fails: its writes may have been applied, so they are never
// reported unprocessed.
func TestBatchWriteUnknownOutcome(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "bwunk", false)
	put := func(pk string) api.WriteRequest {
		return api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S(pk), "v": types.S("A")}}}
	}

	// Settled as committed: processed, with its consumed capacity.
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	f.UnknownNext(1)
	out, err := e.BatchWriteItem(fdbx.WithRetryDeadline(ctx, time.Now()), &api.BatchWriteItemInput{
		RequestItems:           map[string][]api.WriteRequest{"bwunk": {put("a")}},
		ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal),
	})
	e.DB.SetFaults(nil)
	if err != nil {
		t.Fatal(err)
	}
	if f.InjectedUnknown.Load() != 1 || len(out.UnprocessedItems) != 0 || len(out.ConsumedCapacity) != 1 || *out.ConsumedCapacity[0].CapacityUnits != 1 {
		t.Fatalf("unknown %d, out %+v", f.InjectedUnknown.Load(), out)
	}

	// Not settled (every commit after the group's loop conflicts, so the
	// settling transaction's one attempt does too): an error, the spent
	// retry budget.
	f = &fdbx.Faults{}
	f.UnknownNext(1)
	var once sync.Once
	e.DB.SetObserver(fdbx.ObserverFunc(func(_ context.Context, ev fdbx.Event) {
		if ev.Kind == fdbx.EventDone && ev.Err != nil {
			once.Do(func() { f.ConflictNext(1 << 30) })
		}
	}))
	e.DB.SetFaults(f)
	out, err = e.BatchWriteItem(fdbx.WithRetryDeadline(ctx, time.Now()), &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwunk": {put("b")}}})
	e.DB.SetFaults(nil)
	e.DB.SetObserver(nil)
	var re *fdbx.RetryError
	if !errors.As(err, &re) {
		t.Fatalf("err %v, out %+v (injected conflicts %d)", err, out, f.InjectedConflicts.Load())
	}
	// It did commit: UnprocessedItems would have been a lie.
	if get(t, e, "bwunk", types.Item{"pk": types.S("b")}) == nil {
		t.Fatal("b not written")
	}
}

// A group fenced out (its table moved) after an attempt that may have
// committed, and that cannot be settled, fails the request with the spent
// budget, not with ResourceNotFoundException: the cells router would
// replay the whole request, the committed groups included.
func TestBatchWriteUnsettledAfterFence(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	h := &fenceHook{cat: cat, at: "k05"}
	e.AddHook(h)
	createTable(t, cat, "bwfence", false)
	var reqs []api.WriteRequest
	for i := 0; i < 8; i++ {
		reqs = append(reqs, bigPut(fmt.Sprintf("k%02d", i), 390000))
	}
	// The second group's first attempt conflicts on the descriptor (the
	// fence), the next finds no table; from then on every commit
	// conflicts, the settling transaction's too.
	f := &fdbx.Faults{}
	var once sync.Once
	e.DB.SetObserver(fdbx.ObserverFunc(func(_ context.Context, ev fdbx.Event) {
		if ev.Kind == fdbx.EventDone && ev.Err != nil {
			once.Do(func() { f.ConflictNext(1 << 30) })
		}
	}))
	e.DB.SetFaults(f)
	_, err := e.BatchWriteItem(fdbx.WithRetryDeadline(ctx, time.Now().Add(300*time.Millisecond)),
		&api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwfence": reqs}})
	e.DB.SetFaults(nil)
	e.DB.SetObserver(nil)
	if h.err != nil || h.fenced == nil {
		t.Fatalf("fence: %v %v", h.fenced, h.err)
	}
	var re *fdbx.RetryError
	if protocol.IsError(err, "ResourceNotFoundException") || !errors.As(err, &re) {
		t.Fatalf("err %v (injected conflicts %d)", err, f.InjectedConflicts.Load())
	}
}
