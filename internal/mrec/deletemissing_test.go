package mrec_test

import (
	"encoding/binary"
	"strconv"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/mrec"
)

// TestDeleteMissing: a DeleteItem of an item absent in its region (never
// there, or a tombstone) is no version: no stamp, no tombstone, nothing
// recorded or shipped. A put of that key made concurrently in another
// region therefore survives everywhere, although its HLC is older than
// the deletion's time: the deletion takes no part in last writer wins
// (doc.go). The regions still converge.
func TestDeleteMissing(t *testing.T) {
	g := newGroup(t, opts{}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.regions[b].clock.set(-2 * time.Second) // b's versions are older than a's deletion
	key := map[string]any{"pk": s("k")}

	// Never there: b puts k while cut from a, a deletes k (absent in a).
	{
		g.createTable(a, "dmabs", nil)
		g.addReplicas(a, "dmabs", b)
		g.regions[b].rep().Pause(a, true)
		g.ok(b, "PutItem", map[string]any{"TableName": "dmabs", "Item": put("k", map[string]any{"w": s(b)})})
		before := time.Now()
		g.ok(a, "DeleteItem", map[string]any{"TableName": "dmabs", "Key": key})
		if d := g.dump(a, "dmabs"); len(d) != 0 {
			t.Fatalf("a deletion of an absent item left %+v", d)
		}
		if recs, err := g.regions[a].rep().ReadAudit(g.ctx, "dmabs"); err != nil || len(recs) != 0 {
			t.Fatalf("a deletion of an absent item recorded %+v (%v)", recs, err)
		}
		g.regions[b].rep().Pause(a, false)
		ref := g.converge("dmabs", 10*time.Second)
		g.checkLWW("dmabs", ref)
		if len(ref) != 1 {
			t.Fatalf("state %+v", ref)
		}
		for _, v := range ref {
			if v.Item == nil || v.Item["w"].S != b || v.Stamp.Region != b || !v.Stamp.Time().Before(before) {
				t.Fatalf("kept %+v (%+v), want b's put, older than the deletion", v.Item, v.Stamp)
			}
		}
	}

	// A tombstone: a deletes k again while b puts it (cut from a).
	{
		g.createTable(a, "dmtomb", nil)
		g.addReplicas(a, "dmtomb", b)
		g.ok(a, "PutItem", map[string]any{"TableName": "dmtomb", "Item": put("k", nil)})
		g.ok(a, "DeleteItem", map[string]any{"TableName": "dmtomb", "Key": key})
		var tomb mrec.ItemVersion
		eventually(t, 10*time.Second, "the tombstone in b", func() bool {
			for _, v := range g.dump(b, "dmtomb") {
				tomb = v
			}
			return tomb.Stamp.Deleted
		})
		g.regions[b].rep().Pause(a, true)
		g.ok(b, "PutItem", map[string]any{"TableName": "dmtomb", "Item": put("k", map[string]any{"w": s(b)})})
		g.ok(a, "DeleteItem", map[string]any{"TableName": "dmtomb", "Key": key})
		da := g.dump(a, "dmtomb")
		if len(da) != 1 {
			t.Fatalf("state of a %+v", da)
		}
		for _, v := range da {
			if !v.Stamp.Same(tomb.Stamp) || !v.Stamp.Deleted {
				t.Fatalf("a deletion of a deleted item stamped %+v, the tombstone was %+v", v.Stamp, tomb.Stamp)
			}
		}
		g.regions[b].rep().Pause(a, false)
		ref := g.converge("dmtomb", 10*time.Second)
		g.checkLWW("dmtomb", ref)
		for _, v := range ref {
			if v.Item == nil || v.Item["w"].S != b {
				t.Fatalf("kept %+v (%+v), want b's put", v.Item, v.Stamp)
			}
		}
	}
}

// TestJoinAfterDelete: the copy of a new replica carries no tombstone. A
// deletion made before the copy (in us-east-1, which creates the replica,
// and already shipped to eu-west-1) of an item eu-west-1 wrote earlier,
// with an older stamp, and has not shipped yet: us-east-1's new link
// starts after the deletion and its copy does not see the item, but
// eu-west-1's pinned link ships the CURRENT version of the key, the
// tombstone (not the older write it was appended for), so the item never
// appears in the new replica.
func TestJoinAfterDelete(t *testing.T) {
	g := newGroup(t, opts{}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "jad", nil)
	g.addReplicas(a, "jad", b)
	g.regions[b].clock.set(-2 * time.Second)
	g.regions[b].rep().Pause(a, true)
	g.ok(b, "PutItem", map[string]any{"TableName": "jad", "Item": put("k", map[string]any{"w": s(b)})})
	g.ok(a, "DeleteItem", map[string]any{"TableName": "jad", "Key": map[string]any{"pk": s("k")}})
	g.ok(a, "PutItem", map[string]any{"TableName": "jad", "Item": put("k", nil)})
	g.ok(a, "DeleteItem", map[string]any{"TableName": "jad", "Key": map[string]any{"pk": s("k")}})
	eventually(t, 10*time.Second, "a's tombstone in b", func() bool {
		for _, v := range g.dump(b, "jad") {
			return v.Stamp.Deleted && v.Stamp.Region == a
		}
		return false
	})
	g.addReplicas(a, "jad", c)
	g.regions[b].rep().Pause(a, false)
	ref := g.converge("jad", 20*time.Second)
	g.checkLWW("jad", ref)
	for _, r := range []string{a, b, c} {
		if n := g.count(r, "jad"); n != 0 {
			t.Fatalf("%s: %d items, want 0", r, n)
		}
	}
	// The tombstone reached c, by eu-west-1's pinned link (the copy has
	// none, us-east-1's link starts after the deletion).
	eventually(t, 10*time.Second, "the tombstone in c", func() bool {
		for _, v := range g.dump(c, "jad") {
			return v.Stamp.Deleted && v.Stamp.Region == a
		}
		return false
	})
}

// TestBackfillDeletes: the copy carries no tombstone, yet a deletion
// committed in the copy window is not missed: before the copy started
// (the link created, its first page not read), and in the middle of it,
// of items the copy had already shipped and of items it had not read yet.
// Each is in the link's outbox, shipped once the copy ends as the key's
// current version, a tombstone, which the new replica stores even for an
// item it never had.
func TestBackfillDeletes(t *testing.T) {
	g := newGroup(t, opts{backfillItems: 10}, regionNames[:2]...)
	a, c := regionNames[0], regionNames[1]
	const total = 1500
	g.createTable(a, "bfd", nil)
	g.batchPut(a, "bfd", 0, total)
	g.regions[a].rep().Pause(c, true)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "bfd", "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": c}}}})
	eventually(t, 30*time.Second, "the link in backfill", func() bool { return g.links(a, "bfd")[c].Phase == "backfill" })

	deleted := map[string]bool{}
	del := func(i int) {
		pk := "k" + strconv.Itoa(i)
		g.ok(a, "DeleteItem", map[string]any{"TableName": "bfd", "Key": map[string]any{"pk": s(pk)}})
		deleted[pk] = true
	}
	// Before the first page.
	for i := 0; i < total; i += 50 {
		del(i)
	}
	if l := g.links(a, "bfd")[c]; l.Phase != "backfill" || l.Scan != nil {
		t.Fatalf("link %+v, want a backfill not started", l)
	}

	// In the middle of the copy: let a few pages go, then stop it.
	g.regions[a].rep().Pause(c, false)
	deadline := time.Now().Add(30 * time.Second)
	for l := g.links(a, "bfd")[c]; l.Phase == "backfill" && scanShare(l.Scan) < 30; l = g.links(a, "bfd")[c] {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the first pages of the copy")
		}
		time.Sleep(time.Millisecond)
	}
	g.regions[a].rep().Pause(c, true)
	time.Sleep(200 * time.Millisecond) // a shipment in flight ends
	if l := g.links(a, "bfd")[c]; l.Phase != "backfill" {
		t.Fatalf("link %+v, want the copy in progress (too fast: lower backfillItems or add items)", l)
	}
	copied := map[string]bool{}
	for _, v := range g.dump(c, "bfd") {
		if v.Item != nil {
			copied[v.Item["pk"].S] = true
		}
	}
	var before, ahead int
	for i := 1; i < total; i += 7 {
		pk := "k" + strconv.Itoa(i)
		if deleted[pk] {
			continue
		}
		if copied[pk] {
			before++
		} else {
			ahead++
		}
		del(i)
	}
	if before == 0 || ahead == 0 {
		t.Fatalf("deletions of %d copied items and %d not copied yet, want both (%d items copied)", before, ahead, len(copied))
	}
	g.regions[a].rep().Pause(c, false)
	g.waitActive("bfd", a, c)
	ref := g.converge("bfd", 30*time.Second)
	g.checkLWW("bfd", ref)
	if na, nc := g.count(a, "bfd"), g.count(c, "bfd"); na != total-len(deleted) || nc != na {
		t.Fatalf("items: %d in %s, %d in %s, want %d", na, a, nc, c, total-len(deleted))
	}
	tombs := map[string]bool{}
	for _, v := range g.dump(c, "bfd") {
		pk := v.Key["pk"].S
		if v.Item != nil && deleted[pk] {
			t.Fatalf("%s deleted in %s during the copy, present in %s", pk, a, c)
		}
		if v.Item == nil && v.Stamp.Deleted && v.Stamp.Region == a {
			tombs[pk] = true
		}
	}
	for pk := range deleted {
		if !tombs[pk] {
			t.Fatalf("no tombstone of %s in %s", pk, c)
		}
	}
	t.Logf("%d items copied when the copy stopped; deleted: %d before the copy, %d copied, %d not copied yet", len(copied), total/50, before, ahead)
}

// scanShare is the share (%) of the partition hash space before a
// backfill's resume point (an item suffix: partition hash first).
func scanShare(scan []byte) int {
	if len(scan) < 4 {
		return 0
	}
	return int(uint64(binary.BigEndian.Uint32(scan[:4])) * 100 >> 32)
}
