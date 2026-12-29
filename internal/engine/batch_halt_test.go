package engine_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// gsiHook creates a GSI on g (type S) from another transaction the first
// time it sees the item whose pk is at: the group writing it retries and
// its puts, whose g is a number, are refused by the new index.
type gsiHook struct {
	cat  *catalog.Catalog
	at   string
	once sync.Once
	err  error
}

func (*gsiHook) Name() string { return "gsi" }

func (h *gsiHook) OnMutation(ctx context.Context, m *engine.Mutation) error {
	if m.Key["pk"].S != h.at {
		return nil
	}
	h.once.Do(func() {
		_, h.err = h.cat.UpdateTable(ctx, &api.UpdateTableInput{
			TableName:            api.Ptr(m.Table.Name),
			AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("g"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
			GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{
				IndexName:  api.Ptr("byg"),
				KeySchema:  []api.KeySchemaElement{{AttributeName: api.Ptr("g"), KeyType: api.Ptr(api.KeyType("HASH"))}},
				Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionTypeAll)},
			}}},
		})
	})
	return h.err
}

// A BatchWriteItem group refused with a client error (here an index that
// UpdateTable created between two groups refuses its puts) after an
// earlier group committed answers the committed writes processed and the
// rest in UnprocessedItems, not ValidationException: that error would say
// nothing was written. Resent, the refused puts get the error.
func TestBatchWriteClientErrorAfterCommit(t *testing.T) {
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
	h := &gsiHook{cat: cat, at: "k05"}
	e.AddHook(h)
	createTable(t, cat, "bwhalt", false)
	var reqs []api.WriteRequest
	for i := 0; i < 13; i++ {
		reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{
			"pk": types.S(fmt.Sprintf("k%02d", i)), "g": types.N("1"), "v": types.S(strings.Repeat("q", 390000))}}})
	}
	// Groups of at most 2 MB of items: k00-k04 commits, k05-k09 is
	// refused once the index exists, k10-k12 does not run.
	out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"bwhalt": reqs}})
	if h.err != nil {
		t.Fatalf("UpdateTable: %v", h.err)
	}
	if err != nil {
		t.Fatalf("got %v after a committed group, want UnprocessedItems", err)
	}
	un := out.UnprocessedItems["bwhalt"]
	if len(un) != 8 || un[0].PutRequest.Item["pk"].S != "k05" || un[7].PutRequest.Item["pk"].S != "k12" {
		t.Fatalf("unprocessed %d: %+v", len(un), un)
	}
	if n := count(t, e, "bwhalt"); n != 5 {
		t.Fatalf("%d items, want the 5 of the committed group", n)
	}
	// Resent, nothing commits before the refused group: the error.
	_, err = e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: out.UnprocessedItems})
	if pe, ok := protocol.AsError(err); !ok || pe.Name() != "ValidationException" {
		t.Fatalf("resend: %v, want ValidationException", err)
	}
}
