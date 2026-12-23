package catalog_test

import (
	"context"
	"errors"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// TestUpdateTableID: an update bound to a table ID leaves alone a table
// created again under the name after the caller read the ID (the
// inter-region update-table checked the ID, then updated by name in
// another transaction); the check callback refuses without changing
// anything.
func TestUpdateTableID(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	c, err := catalog.New(ctx, db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	create := func() string {
		t.Helper()
		if _, err := call(ctx, c, "CreateTable", []byte(`{"TableName":"uid","BillingMode":"PROVISIONED",
 "ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5},
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)); err != nil {
			t.Fatal(err)
		}
		x, err := c.Get(ctx, "uid")
		if err != nil || x == nil {
			t.Fatalf("get: %v %v", x, err)
		}
		return x.ID
	}
	read := func() (string, int64) {
		t.Helper()
		x, err := c.Get(ctx, "uid")
		if err != nil || x == nil {
			t.Fatalf("get: %v %v", x, err)
		}
		return x.ID, x.Billing.Read
	}
	update := func(rcu int64) *api.UpdateTableInput {
		return &api.UpdateTableInput{TableName: api.Ptr("uid"),
			ProvisionedThroughput: &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(rcu), WriteCapacityUnits: api.Ptr(int64(5))}}
	}
	notFound := func(what string, err error) {
		t.Helper()
		if !protocol.IsError(err, "ResourceNotFoundException") {
			t.Fatalf("%s: got %v, want ResourceNotFoundException", what, err)
		}
	}
	old := create()

	// The table is dropped and created again between the caller's read
	// of its ID and the update (the hook runs first in UpdateTable).
	recreate := false
	c.SetUpdateHook(func(ctx context.Context, in *api.UpdateTableInput) (*api.UpdateTableOutput, bool, error) {
		if recreate {
			recreate = false
			if _, err := c.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr("uid")}); err != nil {
				return nil, true, err
			}
			create()
		}
		return nil, false, nil
	})
	recreate = true
	_, err = c.UpdateTableID(ctx, update(7), old, nil)
	notFound("update of the old table", err)
	cur, rcu := read()
	if cur == old || rcu != 5 {
		t.Fatalf("table %s (old %s) has read capacity %d, want the new table unchanged (5)", cur, old, rcu)
	}
	// By name, the same race updates the new table: what UpdateTableID
	// closes.
	recreate = true
	if _, err := c.UpdateTable(ctx, update(7)); err != nil {
		t.Fatal(err)
	}
	if id, rcu := read(); id == cur || rcu != 7 {
		t.Fatalf("by name: table %s read capacity %d, want a new table at 7", id, rcu)
	}

	cur, _ = read()
	notFound("empty id", func() error { _, err := c.UpdateTableID(ctx, update(8), "", nil); return err }())
	notFound("other id", func() error { _, err := c.UpdateTableID(ctx, update(8), old, nil); return err }())

	// The check sees the current descriptor and its error is answered.
	refused := errors.New("refused")
	var seen []string
	_, err = c.UpdateTableID(ctx, update(8), cur, func(x *catalog.Table) error {
		seen = append(seen, x.ID)
		return refused
	})
	if !errors.Is(err, refused) || len(seen) == 0 || seen[0] != cur {
		t.Fatalf("check: err %v, saw %v (want %s)", err, seen, cur)
	}
	if _, rcu := read(); rcu != 7 {
		t.Fatalf("refused update changed the table: read capacity %d", rcu)
	}
	// Bound to the current table and accepted: applied.
	out, err := c.UpdateTableID(ctx, update(9), cur, func(x *catalog.Table) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if got := *out.TableDescription.TableId; got != cur {
		t.Fatalf("updated table %s, want %s", got, cur)
	}
	if _, rcu := read(); rcu != 9 {
		t.Fatalf("read capacity %d, want 9", rcu)
	}
}
