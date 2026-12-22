package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Review: a BatchWriteItem group that really committed, then got
// commit_unknown_result and ran out of retry budget, is answered in
// UnprocessedItems. DynamoDB's contract is that UnprocessedItems were not
// processed: the client resends them, after a write made by another
// client in between, which is then lost.
func TestReviewBatchUnprocessedButCommitted(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "rvbatch", false)
	f := &fdbx.Faults{}
	e.DB.SetFaults(f)
	f.UnknownNext(1) // the group commits, the loop sees commit_unknown_result
	// Budget already spent: the loop gives up after the unknown result.
	bctx := fdbx.WithRetryDeadline(ctx, time.Now())
	put := func(v string) api.WriteRequest {
		return api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S("k"), "v": types.S(v)}}}
	}
	out, err := e.BatchWriteItem(bctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"rvbatch": {put("A")}}})
	e.DB.SetFaults(nil)
	if err != nil {
		t.Fatalf("BatchWriteItem: %v (faults: unknown %d)", err, f.InjectedUnknown.Load())
	}
	unprocessed := len(out.UnprocessedItems["rvbatch"])
	got, gerr := e.GetItem(ctx, &api.GetItemInput{TableName: api.Ptr("rvbatch"), Key: types.Item{"pk": types.S("k")}, ConsistentRead: api.Ptr(true)})
	if gerr != nil {
		t.Fatal(gerr)
	}
	t.Logf("injected unknown %d, commits %d, unprocessed %d, item after the call: %v", f.InjectedUnknown.Load(), f.Commits.Load(), unprocessed, got.Item)
	if unprocessed == 1 && got.Item != nil {
		// Another client writes B (acknowledged), then the first client
		// resends what it was told is unprocessed.
		if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("rvbatch"), Item: types.Item{"pk": types.S("k"), "v": types.S("B")}}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: out.UnprocessedItems}); err != nil {
			t.Fatal(err)
		}
		final, _ := e.GetItem(ctx, &api.GetItemInput{TableName: api.Ptr("rvbatch"), Key: types.Item{"pk": types.S("k")}, ConsistentRead: api.Ptr(true)})
		t.Errorf("a committed put was returned in UnprocessedItems; after the client's resend, the acknowledged write B is lost: final item %v", final.Item)
	}
}
