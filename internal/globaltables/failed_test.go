package globaltables_test

import (
	"context"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/globaltables"
)

// TestReplicaUpdateCreationFailed: a ReplicaUpdates Update of a
// CREATION_FAILED replica is refused (it would turn ACTIVE with no copy of
// the items written before); only Delete leaves CREATION_FAILED.
func TestReplicaUpdateCreationFailed(t *testing.T) {
	g := newGroup(t, false, east, west)
	ue := g.regions[east].url
	createTable(t, ue, "cfl", nil)
	ok(t, g.call(east, "UpdateTable", `{"TableName":"cfl","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "replica ACTIVE", func() bool {
		d := describe(t, ue, "cfl")
		return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[west] == "ACTIVE"
	})
	// As stepCreate's fail leaves it.
	if _, err := g.regions[east].cat.Mutate(context.Background(), "cfl", func(tr fdb.Transaction, x *catalog.Table) error {
		st := globaltables.Get(x)
		st.Replica(west).Status = globaltables.StatusCreationFailed
		return globaltables.Put(x, st)
	}); err != nil {
		t.Fatal(err)
	}
	wantErr(t, g.call(east, "UpdateTable", `{"TableName":"cfl","ReplicaUpdates":[{"Update":{"RegionName":"us-west-2","TableClassOverride":"STANDARD_INFREQUENT_ACCESS"}}]}`),
		"ValidationException", "One or more parameter values were invalid: The replica in Region us-west-2 is CREATION_FAILED: delete it, then create it again")
	if st := replicaStatuses(describe(t, ue, "cfl"))[west]; st != globaltables.StatusCreationFailed {
		t.Fatalf("replica after the refused Update: %q", st)
	}
	ok(t, g.call(east, "UpdateTable", `{"TableName":"cfl","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "replica deleted", func() bool {
		d := describe(t, ue, "cfl")
		_, in := replicaStatuses(d)[west]
		return d["TableStatus"] == "ACTIVE" && !in
	})
}
