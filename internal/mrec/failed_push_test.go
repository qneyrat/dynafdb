package mrec_test

import (
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/globaltables"
)

// TestCreationFailedPushed: the region whose replica creation fails
// pushes the state with the replica CREATION_FAILED to the other regions
// at the failure (globaltables jobs.go fail): a third region that only
// held a pin for that creation learns of it at once, drops its pinned
// link and trims its outbox, with no later state change.
func TestCreationFailedPushed(t *testing.T) {
	g := newGroup(t, opts{createTimeout: time.Second, backfillItems: 10}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "cfpush", nil)
	g.addReplicas(a, "cfpush", b)
	g.batchPut(a, "cfpush", 0, 100)
	g.regions[a].rep().Pause(c, true) // the copy does not progress: c stays CREATING
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfpush", "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": c}}}})
	eventually(t, 30*time.Second, b+" pinned to "+c, func() bool { return g.links(b, "cfpush")[c].Pinned })
	g.regions[c].sw.setDown(true)
	g.waitFailed(a, "cfpush", c)
	eventually(t, 10*time.Second, c+" CREATION_FAILED in "+b+"'s state", func() bool {
		rp := g.stateOf(b, "cfpush").Replica(c)
		return rp != nil && rp.Status == globaltables.StatusCreationFailed
	})
	if st := replicaStatuses(g.describe(b, "cfpush"))[c]; st != "CREATION_FAILED" {
		t.Fatalf("%s in %s's DescribeTable: %q", c, b, st)
	}
	g.batchPut(b, "cfpush", 100, 150)
	eventually(t, 10*time.Second, "b's link to the failed replica dropped", func() bool { _, ok := g.links(b, "cfpush")[c]; return !ok })
	eventually(t, 10*time.Second, "b's outbox trimmed", func() bool { return g.outbox(b, "cfpush") == 0 })
}

// TestCreationFailedUpdateRefused: a ReplicaUpdates Update of a
// CREATION_FAILED replica is refused (ValidationException), as its
// Create is: turning it ACTIVE would skip the copy, and the writes made
// while it was failed are in no outbox any more. Only Delete is allowed.
func TestCreationFailedUpdateRefused(t *testing.T) {
	g := newGroup(t, opts{createTimeout: time.Second}, regionNames[:2]...)
	a, c := regionNames[0], regionNames[1]
	g.createTable(a, "cfupd", nil)
	g.regions[c].sw.setDown(true)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfupd", "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": c}}}})
	g.waitFailed(a, "cfupd", c)
	eventually(t, 30*time.Second, "table ACTIVE", func() bool { return g.describe(a, "cfupd")["TableStatus"] == "ACTIVE" })
	r := g.call(a, "UpdateTable", map[string]any{"TableName": "cfupd", "ReplicaUpdates": []any{map[string]any{"Update": map[string]any{"RegionName": c, "TableClassOverride": "STANDARD_INFREQUENT_ACCESS"}}}})
	if r.errType() != "ValidationException" {
		t.Fatalf("Update of a CREATION_FAILED replica: %d %v, want ValidationException", r.Status, r.Body)
	}
	if st := replicaStatuses(g.describe(a, "cfupd"))[c]; st != "CREATION_FAILED" {
		t.Fatalf("%s after the refused Update: %q", c, st)
	}
	g.regions[c].sw.setDown(false)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfupd", "ReplicaUpdates": []any{map[string]any{"Delete": map[string]any{"RegionName": c}}}})
}
