package globaltables_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/globaltables"
)

// describedID reads the ID of table in region (a signed describe).
func describedID(t *testing.T, g *group, from, region, table string) string {
	t.Helper()
	st, raw := signed(t, "describe", from, region, map[string]string{"table": table}).send(t, g.regions[region].url)
	var d struct {
		ID string `json:"id"`
	}
	if st != http.StatusOK || json.Unmarshal([]byte(raw), &d) != nil || d.ID == "" {
		t.Fatalf("describe %s in %s: %d %s", table, region, st, raw)
	}
	return d.ID
}

// TestPeerRemoveRegionCaller: remove-region removes the caller's own
// replica: a peer naming another region (with that region's table, which
// every replica's state records) is refused and changes nothing.
func TestPeerRemoveRegionCaller(t *testing.T) {
	g, group, westID := replicated3(t)
	ueu := g.regions[eu].url
	st, raw := signed(t, "remove-region", east, eu, map[string]string{"table": "rpl", "group": group, "region": west, "regionId": westID}).send(t, ueu)
	want(t, "remove-region of us-west-2 sent by us-east-1", st, raw, http.StatusForbidden, "only removes itself")
	if _, in := replicaStatuses(describe(t, ueu, "rpl"))[west]; !in {
		t.Fatal("eu-west-1 no longer lists us-west-2")
	}
	// The region itself, without naming it: its own replica leaves.
	st, raw = signed(t, "remove-region", west, eu, map[string]string{"table": "rpl", "group": group, "regionId": westID}).send(t, ueu)
	want(t, "remove-region sent by us-west-2", st, raw, http.StatusOK, "")
	if _, in := replicaStatuses(describe(t, ueu, "rpl"))[west]; in {
		t.Fatal("eu-west-1 still lists us-west-2 after it left")
	}
}

// TestPeerUpdateTableTrust: update-table changes only the settings of a
// global table that has the caller as a replica.
func TestPeerUpdateTableTrust(t *testing.T) {
	g, _, westID := replicated3(t)
	uw := g.regions[west].url
	createTable(t, uw, "solo", nil)
	soloID := describedID(t, g, east, west, "solo")
	class := func(table string) string {
		t.Helper()
		c, _ := path(describe(t, uw, table), "TableClassSummary", "TableClass").(string)
		return c
	}
	update := func(from, table, id string, input map[string]any) (int, string) {
		t.Helper()
		input["TableName"] = table
		return signed(t, "update-table", from, west, map[string]any{"input": input, "id": id}).send(t, uw)
	}
	ia := func() map[string]any { return map[string]any{"TableClass": "STANDARD_INFREQUENT_ACCESS"} }

	st, raw := update(east, "solo", soloID, ia())
	want(t, "update-table of a regional table", st, raw, http.StatusBadRequest, "TableNotFoundException")
	if c := class("solo"); c == "STANDARD_INFREQUENT_ACCESS" {
		t.Fatal("a peer changed a regional table")
	}

	for _, m := range []map[string]any{
		{"ReplicaUpdates": []any{map[string]any{"Delete": map[string]any{"RegionName": eu}}}},
		{"StreamSpecification": map[string]any{"StreamEnabled": false}},
		{"DeletionProtectionEnabled": true},
	} {
		st, raw := update(east, "rpl", westID, m)
		want(t, "update-table with a member UpdateGlobalTableSettings does not send", st, raw, http.StatusBadRequest, "update-table cannot change")
	}
	if rs := replicaStatuses(describe(t, uw, "rpl")); len(rs) != 3 {
		t.Fatalf("us-west-2's replicas changed: %v", rs)
	}

	// eu-west-1 is no replica of the group in us-west-2's view.
	if _, err := g.regions[west].cat.Mutate(context.Background(), "rpl", func(tr fdb.Transaction, x *catalog.Table) error {
		s := globaltables.Get(x)
		s.RemoveReplica(eu)
		return globaltables.Put(x, s)
	}); err != nil {
		t.Fatal(err)
	}
	st, raw = update(eu, "rpl", westID, ia())
	want(t, "update-table from a region outside the group", st, raw, http.StatusBadRequest, "TableNotFoundException")
	if c := class("rpl"); c == "STANDARD_INFREQUENT_ACCESS" {
		t.Fatal("a region outside the group changed the replica")
	}

	// A replica of the group naming another table ID (one it described
	// before the table was created again here): not applied.
	st, raw = update(east, "rpl", soloID, ia())
	want(t, "update-table with another table's ID", st, raw, http.StatusBadRequest, "TableNotFoundException")
	if c := class("rpl"); c == "STANDARD_INFREQUENT_ACCESS" {
		t.Fatal("update-table applied to a table of another ID")
	}

	// A replica of the group, for the table it described: applied.
	st, raw = update(east, "rpl", westID, ia())
	want(t, "update-table from us-east-1", st, raw, http.StatusOK, "")
	if c := class("rpl"); c != "STANDARD_INFREQUENT_ACCESS" {
		t.Fatalf("table class %q after the update", c)
	}
}

// TestPeerUpdateGlobalTableSettings: UpdateGlobalTableSettings, the sender
// of update-table, still applies the write capacity in every member region
// of a 2017 group (the caller is a replica there).
func TestPeerUpdateGlobalTableSettings(t *testing.T) {
	g := newGroup(t, false, east, west)
	extra := map[string]any{"BillingMode": "PROVISIONED", "ProvisionedThroughput": map[string]any{"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
		"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}}
	createTable(t, g.regions[east].url, "legs", extra)
	createTable(t, g.regions[west].url, "legs", extra)
	ok(t, g.call(east, "CreateGlobalTable", `{"GlobalTableName":"legs","ReplicationGroup":[{"RegionName":"us-east-1"},{"RegionName":"us-west-2"}]}`))
	eventually(t, "ACTIVE", func() bool {
		a := ok(t, g.call(east, "DescribeGlobalTable", `{"GlobalTableName":"legs"}`))
		return path(a.Body, "GlobalTableDescription", "GlobalTableStatus") == "ACTIVE" && g.call(west, "DescribeGlobalTable", `{"GlobalTableName":"legs"}`).Status == http.StatusOK
	})
	ok(t, g.call(east, "UpdateGlobalTableSettings", `{"GlobalTableName":"legs","GlobalTableProvisionedWriteCapacityUnits":7}`))
	for _, r := range []string{east, west} {
		if w := path(describe(t, g.regions[r].url, "legs"), "ProvisionedThroughput", "WriteCapacityUnits"); w != 7.0 {
			t.Fatalf("%s: write capacity %v, want 7", r, w)
		}
	}
}
