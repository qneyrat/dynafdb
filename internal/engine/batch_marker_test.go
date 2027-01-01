package engine_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/types"
)

// dropOnRetry deletes table the first time a loop of e retries (after the
// injected commit_unknown_result), then runs after.
func dropOnRetry(t *testing.T, e *engine.Engine, table string, arm func(ev fdbx.Event), after func()) {
	t.Helper()
	var once sync.Once
	e.DB.SetObserver(fdbx.ObserverFunc(func(_ context.Context, ev fdbx.Event) {
		arm(ev)
		if ev.Kind == fdbx.EventRetry && ev.Code == fdbx.CodeCommitUnknownResult {
			once.Do(func() {
				if _, err := e.Catalog.DeleteTable(context.Background(), &api.DeleteTableInput{TableName: api.Ptr(table)}); err != nil {
					t.Errorf("DeleteTable: %v", err)
				}
				after()
			})
		}
	}))
	t.Cleanup(func() { e.DB.SetObserver(nil) })
}

func putV(pk, v string) api.WriteRequest {
	return api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S(pk), "v": types.S(v)}}}
}

// A group of a batch writes two tables and commits with an unknown result;
// one of the tables is deleted before the retry. The group did commit: its
// writes to the other table must not come back in UnprocessedItems, which the
// client would send again over newer writes.
func TestBatchMarkerOutlivesTable(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "aaa", false)
	createTable(t, cat, "bbb", false)
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	// Group 1: k00..k04 of aaa (2 MB). Group 2: k05 of aaa, x of bbb.
	var a []api.WriteRequest
	for i := range 6 {
		a = append(a, bigPut(fmt.Sprintf("k%02d", i), 390000))
	}
	var armed sync.Once
	dropOnRetry(t, e, "aaa", func(ev fdbx.Event) {
		if ev.Kind == fdbx.EventDone && !ev.ReadOnly && ev.Err == nil { // group 1 committed
			armed.Do(func() { f.UnknownNext(1) }) // group 2: a real commit, reported unknown
		}
	}, func() {
		// Group 2 did commit: x is there. Another client overwrites it.
		if v := get(t, e, "bbb", types.Item{"pk": types.S("x")})["v"].S; v != "batch" {
			t.Errorf("premise: x = %q, want the batch's value", v)
		}
		if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("bbb"), Item: types.Item{"pk": types.S("x"), "v": types.S("newer")}}); err != nil {
			t.Error(err)
		}
	})
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"aaa": a, "bbb": {putV("x", "batch")}}})
	if err != nil {
		t.Fatalf("batch: %v", err)
	}
	if un := out.UnprocessedItems["bbb"]; len(un) != 0 {
		t.Errorf("x of bbb was committed, and answered in UnprocessedItems")
		if _, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bbb": un}}); err != nil {
			t.Fatal(err)
		}
	}
	if v := get(t, e, "bbb", types.Item{"pk": types.S("x")})["v"].S; v != "newer" {
		t.Errorf("x = %q: the acknowledged write \"newer\" is lost once the client resends its UnprocessedItems", v)
	}
}

// Same, with one group: the request must not answer ResourceNotFoundException,
// which says that nothing was written.
func TestBatchMarkerOutlivesTableAlone(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "aaa", false)
	createTable(t, cat, "bbb", false)
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	dropOnRetry(t, e, "aaa", func(fdbx.Event) {}, func() {})
	f.UnknownNext(1)
	_, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"aaa": {putV("k", "batch")}, "bbb": {putV("x", "batch")}}})
	if err != nil {
		t.Errorf("the batch answered %v, and it committed", err)
	}
	if get(t, e, "bbb", types.Item{"pk": types.S("x")}) == nil {
		t.Error("x is not in bbb")
	}
}
