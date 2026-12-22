package mrec_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/mrec"
)

// stateOf returns region's state of table.
func (g *group) stateOf(region, table string) *globaltables.State {
	g.t.Helper()
	st, err := fdbx.Read(g.ctx, g.regions[region].db, func(tr fdb.ReadTransaction) (*globaltables.State, error) {
		t, err := g.regions[region].cat().Lookup(tr, table)
		if err != nil || t == nil {
			return nil, err
		}
		return globaltables.Get(t), nil
	})
	if err != nil {
		g.t.Fatal(err)
	}
	return st
}

func (g *group) outbox(region, table string) int {
	g.t.Helper()
	n, err := mrec.OutboxLen(g.ctx, g.regions[region].rep(), table)
	if err != nil {
		g.t.Fatal(err)
	}
	return n
}

func (g *group) links(region, table string) map[string]mrec.LinkInfo {
	g.t.Helper()
	ls, err := mrec.Links(g.ctx, g.regions[region].rep(), table)
	if err != nil {
		g.t.Fatal(err)
	}
	return ls
}

func (g *group) deleteKeys(region, table string, from, to int) {
	g.t.Helper()
	for i := from; i < to; i++ {
		g.ok(region, "DeleteItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s("k" + strconv.Itoa(i))}})
	}
}

func (g *group) waitFailed(region, table, replica string) {
	g.t.Helper()
	eventually(g.t, 30*time.Second, replica+" CREATION_FAILED in "+region, func() bool {
		return replicaStatuses(g.describe(region, table))[replica] == "CREATION_FAILED"
	})
}

func (g *group) count(region, table string) int {
	g.t.Helper()
	sc := g.ok(region, "Scan", map[string]any{"TableName": table, "Select": "COUNT", "ConsistentRead": true})
	return int(sc.Body["Count"].(float64))
}

// TestCreationFailedOutbox: a table whose only other replica failed its
// creation (its region unreachable past CreateTimeout) keeps stamping its
// writes but keeps no outbox: what the creation left goes, nothing more
// is appended (no link would ever ship or trim it). Deleting the failed
// replica, then creating it again, brings every item there, deletions
// included.
func TestCreationFailedOutbox(t *testing.T) {
	g := newGroup(t, opts{createTimeout: time.Second}, regionNames[:2]...)
	a, c := regionNames[0], regionNames[1]
	g.createTable(a, "cfo", nil)
	g.batchPut(a, "cfo", 0, 50)
	g.regions[c].sw.setDown(true)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfo", "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": c}}}})
	g.batchPut(a, "cfo", 50, 75) // during the creation, most likely: in the outbox
	g.waitFailed(a, "cfo", c)
	g.batchPut(a, "cfo", 75, 150)
	g.deleteKeys(a, "cfo", 0, 20)
	eventually(t, 10*time.Second, "outbox emptied", func() bool { return g.outbox(a, "cfo") == 0 })
	g.ok(a, "PutItem", map[string]any{"TableName": "cfo", "Item": put("late", nil)})
	if n := g.outbox(a, "cfo"); n != 0 {
		t.Fatalf("a write appended %d outbox entries with every other replica CREATION_FAILED", n)
	}
	// Recovery: Delete, then Create again.
	g.regions[c].sw.setDown(false)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfo", "ReplicaUpdates": []any{map[string]any{"Delete": map[string]any{"RegionName": c}}}})
	eventually(t, 30*time.Second, "failed replica deleted", func() bool { return g.describe(a, "cfo")["Replicas"] == nil })
	g.addReplicas(a, "cfo", c)
	g.converge("cfo", 30*time.Second)
	if na, nc := g.count(a, "cfo"), g.count(c, "cfo"); na != 131 || nc != 131 {
		t.Fatalf("items: %d in %s, %d in %s, want 131", na, a, nc, c)
	}
}

// TestCreationFailedPinnedLink: a third region holds a link pinned for a
// replica creation that then failed (the new region went unreachable
// during the copy). Once its state has the replica CREATION_FAILED, the
// link goes and its outbox is trimmed again; a pin asked after that (a
// later attempt, the state without the failed replica not received yet)
// stays. The replica deleted, then created again, converges with every
// write made meanwhile.
//
// The state reaches the third region by the control plane's real
// put-state: the push at the failure itself (globaltables jobs.go fail,
// TestCreationFailedPushed), or else the push of the creating region's
// next state change (here a ReplicaUpdates Update of the third region);
// the test holds either way.
func TestCreationFailedPinnedLink(t *testing.T) {
	g := newGroup(t, opts{createTimeout: time.Second, backfillItems: 10}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "cfp", nil)
	g.addReplicas(a, "cfp", b)
	g.batchPut(a, "cfp", 0, 100)
	g.regions[a].rep().Pause(c, true) // the copy does not progress: c stays CREATING
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfp", "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": c}}}})
	eventually(t, 30*time.Second, b+" pinned to "+c, func() bool { return g.links(b, "cfp")[c].Pinned })
	g.regions[c].sw.setDown(true)
	g.waitFailed(a, "cfp", c)

	// b writes; as long as its state does not have c CREATION_FAILED, its
	// pinned link to the unreachable c holds its outbox.
	g.batchPut(b, "cfp", 100, 200)
	g.deleteKeys(b, "cfp", 0, 10)
	eventually(t, 20*time.Second, "b's writes in a", func() bool {
		r := g.ok(a, "GetItem", map[string]any{"TableName": "cfp", "Key": map[string]any{"pk": s("k0")}, "ConsistentRead": true})
		return r.Body["Item"] == nil && g.count(a, "cfp") == 190
	})
	time.Sleep(1500 * time.Millisecond) // a trim (each second) after b->a shipped everything
	if n := g.outbox(b, "cfp"); n == 0 {
		if rp := g.stateOf(b, "cfp").Replica(c); rp == nil || rp.Status != globaltables.StatusCreationFailed {
			t.Fatal("b's outbox was trimmed while its pinned link could not ship")
		}
	}

	// The creating region's next state change pushes its state, c
	// CREATION_FAILED included, to b (put-state).
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfp", "ReplicaUpdates": []any{map[string]any{"Update": map[string]any{"RegionName": b, "TableClassOverride": "STANDARD_INFREQUENT_ACCESS"}}}})
	eventually(t, 30*time.Second, c+" CREATION_FAILED in "+b+"'s state", func() bool {
		rp := g.stateOf(b, "cfp").Replica(c)
		return rp != nil && rp.Status == globaltables.StatusCreationFailed
	})
	failed := *g.stateOf(a, "cfp").Replica(c)
	if got := g.stateOf(b, "cfp").Replica(c).Since; got != failed.Since {
		t.Fatalf("failed replica's Since in %s: %d, %d in %s", b, got, failed.Since, a)
	}
	eventually(t, 10*time.Second, "b's link to the failed replica dropped", func() bool { _, ok := g.links(b, "cfp")[c]; return !ok })
	eventually(t, 10*time.Second, "b's outbox trimmed", func() bool { return g.outbox(b, "cfp") == 0 })
	g.waitActive("cfp", a, b)

	// A pin asked now is for a later attempt: it stays.
	if err := mrec.Pin(g.ctx, g.regions[b].rep(), "cfp", g.stateOf(b, "cfp").Group, c); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second) // ten supervisor scans
	if l, ok := g.links(b, "cfp")[c]; !ok || !l.Pinned || l.FailedSince != failed.Since {
		t.Fatalf("pin asked after the failure: %+v (present %v), want pinned, failedSince %d", l, ok, failed.Since)
	}

	// Recovery: Delete, then Create again.
	g.regions[c].sw.setDown(false)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "cfp", "ReplicaUpdates": []any{map[string]any{"Delete": map[string]any{"RegionName": c}}}})
	eventually(t, 30*time.Second, "failed replica deleted", func() bool {
		return len(replicaStatuses(g.describe(a, "cfp"))) == 2 && len(replicaStatuses(g.describe(b, "cfp"))) == 2
	})
	g.regions[a].rep().Pause(c, false)
	g.addReplicas(a, "cfp", c)
	g.waitActive("cfp", a, b, c)
	ref := g.converge("cfp", 30*time.Second)
	g.checkLWW("cfp", ref)
	for _, r := range []string{a, b, c} {
		if n := g.count(r, "cfp"); n != 190 {
			t.Fatalf("%s: %d items, want 190", r, n)
		}
	}
}
