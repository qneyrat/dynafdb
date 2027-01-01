package engine_test

import (
	"context"
	"sync"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/types"
)

// One DeleteTable whose marking commit is reported unknown. Before its
// retry, a worker finishes the deletion (the KindDropTable job enqueued by
// that very commit), another client creates the table again and writes in it.
// The retry must not take the new table for the one it deleted.
func TestDeleteTableRetryLeavesNewTable(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	q, err := jobs.NewQueue(ctx, e.DB)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	reg := jobs.NewRegistry()
	reg.Register(catalog.KindDropTable, cat.DropTableHandler())
	createTable(t, cat, "again", false)
	old, err := cat.Get(ctx, "again")
	if err != nil {
		t.Fatal(err)
	}
	f := &fdbx.Faults{}
	var once sync.Once
	var newID string
	e.DB.SetObserver(fdbx.ObserverFunc(func(_ context.Context, ev fdbx.Event) {
		if ev.Kind != fdbx.EventRetry || ev.Code != fdbx.CodeCommitUnknownResult {
			return
		}
		once.Do(func() {
			if _, err := (&jobs.Runner{Queue: q, Registry: reg, Owner: "worker"}).RunOnce(ctx); err != nil {
				t.Errorf("worker: %v", err)
			}
			newID = createTable(t, cat, "again", false).ID
			if _, err := e.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("again"), Item: types.Item{"pk": types.S("k"), "v": types.S("acknowledged")}}); err != nil {
				t.Errorf("put in the new table: %v", err)
			}
		})
	}))
	t.Cleanup(func() { e.DB.SetObserver(nil) })
	e.DB.SetFaults(f)
	f.UnknownNext(1)
	out, err := cat.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr("again")})
	if err != nil {
		t.Fatalf("DeleteTable: %v", err)
	}
	if got := *out.TableDescription.TableId; got != old.ID {
		t.Errorf("the answer names table %s, want the one it deleted, %s", got, old.ID)
	}
	if newID == "" || newID == old.ID {
		t.Fatal("premise: the table was not recreated")
	}
	cur, err := cat.Get(ctx, "again")
	if err != nil {
		t.Fatalf("the table created after the deletion is gone, its acknowledged item with it: %v", err)
	}
	if cur.ID != newID {
		t.Fatalf("table %s, want %s", cur.ID, newID)
	}
}

// One CreateTable whose commit is reported unknown. Another client deletes
// the table (acknowledged) before the retry, which must not create it again.
func TestCreateTableRetryLeavesTableDeleted(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	f := &fdbx.Faults{}
	var once sync.Once
	deleted := ""
	e.DB.SetObserver(fdbx.ObserverFunc(func(_ context.Context, ev fdbx.Event) {
		if ev.Kind != fdbx.EventRetry || ev.Code != fdbx.CodeCommitUnknownResult {
			return
		}
		once.Do(func() {
			out, err := cat.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr("zombie")})
			if err != nil {
				t.Errorf("DeleteTable: %v", err)
				return
			}
			deleted = *out.TableDescription.TableId
		})
	}))
	t.Cleanup(func() { e.DB.SetObserver(nil) })
	e.DB.SetFaults(f)
	f.UnknownNext(1)
	s := api.ScalarAttributeType("S")
	out, err := cat.CreateTable(ctx, &api.CreateTableInput{TableName: api.Ptr("zombie"), BillingMode: api.Ptr(api.BillingModePayPerRequest),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: &s}},
		KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}}})
	if err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	if deleted == "" {
		t.Fatal("premise: the table was not deleted")
	}
	if created := *out.TableDescription.TableId; created != deleted {
		t.Errorf("created %s, deleted %s", created, deleted)
	}
	if cur, err := cat.Get(ctx, "zombie"); err == nil {
		t.Errorf("table %s was deleted, and it is there again (%s)", deleted, cur.ID)
	}
}
