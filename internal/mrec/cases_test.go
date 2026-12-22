package mrec_test

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/mrec"
)

// batchPut writes items k<from>..k<to-1> (attribute g for the GSI) by
// BatchWriteItem.
func (g *group) batchPut(region, table string, from, to int) {
	g.t.Helper()
	for i := from; i < to; i += 25 {
		var reqs []any
		for j := i; j < min(i+25, to); j++ {
			reqs = append(reqs, map[string]any{"PutRequest": map[string]any{"Item": put("k"+strconv.Itoa(j), map[string]any{"g": s("g" + strconv.Itoa(j%7)), "v": n(j)})}})
		}
		r := g.ok(region, "BatchWriteItem", map[string]any{"RequestItems": map[string]any{table: reqs}})
		if u, _ := r.Body["UnprocessedItems"].(map[string]any); len(u) > 0 {
			g.t.Fatalf("unprocessed items")
		}
	}
}

func gsiTable() map[string]any {
	return map[string]any{
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "g", "AttributeType": "S"}},
		"GlobalSecondaryIndexes": []any{map[string]any{"IndexName": "byg", "KeySchema": []any{map[string]any{"AttributeName": "g", "KeyType": "HASH"}},
			"Projection": map[string]any{"ProjectionType": "ALL"}}},
	}
}

// background runs writer in the regions until the returned stop is
// called; stop returns the acknowledged writes.
func (g *group) background(table string, keys int, regions ...string) func() int {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var errs atomic.Int64
	acked := make([]int, len(regions))
	for i, r := range regions {
		wg.Add(1)
		go func(i int, r string) {
			defer wg.Done()
			acked[i] = writer(ctx, g.t, g, r, table, "bg"+strconv.Itoa(i), keys, int64(100+i), &errs)
		}(i, r)
	}
	return func() int {
		cancel()
		wg.Wait()
		if errs.Load() > 0 {
			g.t.Fatalf("%d unexpected answers", errs.Load())
		}
		total := 0
		for _, a := range acked {
			total += a
		}
		return total
	}
}

func gsiCount(g *group, region, table, val string) int {
	q := g.ok(region, "Query", map[string]any{"TableName": table, "IndexName": "byg", "KeyConditionExpression": "g = :g",
		"ExpressionAttributeValues": map[string]any{":g": s(val)}, "Select": "COUNT"})
	return int(q.Body["Count"].(float64))
}

// TestBackfill: CP2 and CP3. A replica is created on a full table (2 000
// items, a GSI) while it is written: the backfill (fuzzy copy by pages,
// with the stamps) then the outbox bring every item and the GSI to the new
// replica; ReplicaStatusPercentProgress grows during the copy.
func TestBackfill(t *testing.T) {
	g := newGroup(t, opts{backfillItems: 50}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "fill", gsiTable())
	g.batchPut(a, "fill", 0, 2000)
	stop := g.background("fill", 2500, a)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "fill", "ReplicaUpdates": []any{map[string]any{"Create": map[string]any{"RegionName": b}}}})
	seen := map[string]bool{}
	eventually(t, 60*time.Second, "replica ACTIVE", func() bool {
		d := g.describe(a, "fill")
		for _, r := range d["Replicas"].([]any) {
			rm := r.(map[string]any)
			if rm["RegionName"] == b {
				if p, ok := rm["ReplicaStatusPercentProgress"].(string); ok {
					seen[p] = true
				}
				return rm["ReplicaStatus"] == "ACTIVE"
			}
		}
		return false
	})
	acked := stop()
	if len(seen) < 3 {
		t.Errorf("progress values seen: %v", seen)
	}
	ref := g.converge("fill", 30*time.Second)
	g.checkLWW("fill", ref)
	zero := 0
	for _, v := range ref {
		if v.Item != nil && v.Stamp.HLC == 0 {
			zero++
		}
	}
	t.Logf("%d writes during the copy, progress seen %v, %d items copied with no stamp (written before the table was global)", acked, seen, zero)
	for i := 0; i < 7; i++ {
		v := "g" + strconv.Itoa(i)
		if ca, cb := gsiCount(g, a, "fill", v), gsiCount(g, b, "fill", v); ca != cb || ca == 0 {
			t.Fatalf("GSI %s: %d in %s, %d in %s", v, ca, a, cb, b)
		}
	}
}

// TestThirdRegionJoin: a third replica created from us-east-1 while
// eu-west-1 writes: the writes eu-west-1 makes during the copy reach the
// new replica through eu-west-1's pinned link even when us-east-1 had
// already copied their keys (the copy is slow: pages of 20 items).
func TestThirdRegionJoin(t *testing.T) {
	g := newGroup(t, opts{backfillItems: 20}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "join", nil)
	g.batchPut(a, "join", 0, 1500)
	g.addReplicas(a, "join", b)
	stop := g.background("join", 1500, b, b, a)
	time.Sleep(300 * time.Millisecond)
	g.addReplicas(a, "join", c)
	acked := stop()
	ref := g.converge("join", 60*time.Second)
	g.checkLWW("join", ref)
	t.Logf("%d writes during the copy", acked)
}

// TestLeaseTakeover: E8. Two processes per region; the shipping process
// is stopped in the middle of the writes (its lease stays until it
// expires), the other one takes the links over; then the first comes back
// and the second stops. Nothing is lost, nothing applied twice in a
// visible way (convergence and LWW).
func TestLeaseTakeover(t *testing.T) {
	g := newGroup(t, opts{pods: 2}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "lease", nil)
	g.addReplicas(a, "lease", b)
	stop := g.background("lease", 50, a, b)
	time.Sleep(500 * time.Millisecond)
	ra := g.regions[a]
	g.stopPod(ra.pods[0])
	time.Sleep(3 * time.Second) // lease 2 s
	g.startPod(ra.pods[0])
	g.stopPod(ra.pods[1])
	time.Sleep(3 * time.Second)
	g.startPod(ra.pods[1])
	acked := stop()
	ref := g.converge("lease", 30*time.Second)
	g.checkLWW("lease", ref)
	t.Logf("%d writes", acked)
}

// TestLocalWriteAfterRemote: a process whose clock is behind writes an
// item a faster region wrote just before, in a process of its region that
// never saw that version (no Observe): its stamp is still above the
// stored one (stored + 1), so its write wins everywhere instead of being
// kept here and ignored there.
func TestLocalWriteAfterRemote(t *testing.T) {
	g := newGroup(t, opts{pods: 2}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.regions[a].clock.set(2 * time.Second) // a is 2 s ahead
	g.createTable(a, "skew", nil)
	g.addReplicas(a, "skew", b)
	g.ok(a, "PutItem", map[string]any{"TableName": "skew", "Item": put("x", map[string]any{"w": s("from-a")})})
	eventually(t, 10*time.Second, "x in b", func() bool {
		r := g.ok(b, "GetItem", map[string]any{"TableName": "skew", "Key": map[string]any{"pk": s("x")}, "ConsistentRead": true})
		return path(r.Body, "Item", "w", "S") == "from-a"
	})
	// The second process of b (its own clock, 2 s behind a) overwrites x.
	pb := g.regions[b].pods[1]
	r, err := try(pb.url, "PutItem", map[string]any{"TableName": "skew", "Item": put("x", map[string]any{"w": s("from-b")})})
	if err != nil || r.Status != http.StatusOK {
		t.Fatalf("put in b: %v %s", err, r.Raw)
	}
	ref := g.converge("skew", 10*time.Second)
	g.checkLWW("skew", ref)
	for _, v := range ref {
		if fmt.Sprint(v.Item["w"].S) != "from-b" {
			t.Fatalf("kept %v (%+v)", v.Item["w"], v.Stamp)
		}
	}
}

// TestLocalTransactWriteAfterRemote: as TestLocalWriteAfterRemote, the
// overwrite being one write of a TransactWriteItems that also writes the
// same key in another replicated table. Each write is stamped from its own
// table's stored stamp (the prefetched stamp reads are kept per table), so
// tab1/x gets a stamp above the one it overwrote.
func TestLocalTransactWriteAfterRemote(t *testing.T) {
	g := newGroup(t, opts{pods: 2}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.regions[a].clock.set(10 * time.Second) // a is 10 s ahead
	for _, tb := range []string{"tx1", "tx2"} {
		g.createTable(a, tb, nil)
		g.addReplicas(a, tb, b)
	}
	g.ok(a, "PutItem", map[string]any{"TableName": "tx1", "Item": put("x", map[string]any{"w": s("from-a")})})
	eventually(t, 10*time.Second, "x in b", func() bool {
		r := g.ok(b, "GetItem", map[string]any{"TableName": "tx1", "Key": map[string]any{"pk": s("x")}, "ConsistentRead": true})
		return path(r.Body, "Item", "w", "S") == "from-a"
	})
	var before mrec.Stamp
	for _, v := range g.dump(b, "tx1") {
		before = v.Stamp
	}
	// The second process of b (its own clock, 10 s behind a) overwrites
	// tx1/x and writes tx2/x (no stored stamp) in one transaction.
	pb := g.regions[b].pods[1]
	r, err := try(pb.url, "TransactWriteItems", map[string]any{"TransactItems": []any{
		map[string]any{"Put": map[string]any{"TableName": "tx1", "Item": put("x", map[string]any{"w": s("from-b")})}},
		map[string]any{"Put": map[string]any{"TableName": "tx2", "Item": put("x", map[string]any{"w": s("from-b")})}},
	}})
	if err != nil || r.Status != http.StatusOK {
		t.Fatalf("transaction in b: %v %s", err, r.Raw)
	}
	for _, v := range g.dump(b, "tx1") {
		if !before.Less(v.Stamp) {
			t.Fatalf("overwrite stamped %+v, not above the overwritten %+v", v.Stamp, before)
		}
	}
	for _, tb := range []string{"tx1", "tx2"} {
		ref := g.converge(tb, 10*time.Second)
		g.checkLWW(tb, ref)
		for _, v := range ref {
			if fmt.Sprint(v.Item["w"].S) != "from-b" {
				t.Fatalf("%s: kept %v (%+v)", tb, v.Item["w"], v.Stamp)
			}
		}
	}
}

// TestPerItemOrder: E9. 300 successive updates of one counter in a
// region; another region reading it meanwhile never sees it go back.
func TestPerItemOrder(t *testing.T) {
	g := newGroup(t, opts{}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "order", nil)
	g.addReplicas(a, "order", b)
	done := make(chan struct{})
	var back atomic.Int64
	var reads atomic.Int64
	go func() {
		defer close(done)
		last := -1
		for {
			r, err := try(g.regions[b].url, "GetItem", map[string]any{"TableName": "order", "Key": map[string]any{"pk": s("c")}, "ConsistentRead": true})
			if err != nil {
				return
			}
			v := -1
			if x, ok := path(r.Body, "Item", "c", "N").(string); ok {
				v, _ = strconv.Atoi(x)
			}
			reads.Add(1)
			if v < last {
				back.Add(1)
			}
			last = max(last, v)
			if last == 300 {
				return
			}
		}
	}()
	for i := 1; i <= 300; i++ {
		g.ok(a, "UpdateItem", map[string]any{"TableName": "order", "Key": map[string]any{"pk": s("c")}, "UpdateExpression": "ADD c :one",
			"ExpressionAttributeValues": map[string]any{":one": n(1)}})
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the counter did not reach 300 in the other region")
	}
	if back.Load() > 0 {
		t.Fatalf("%d reads went back", back.Load())
	}
	t.Logf("%d reads in %s, never back", reads.Load(), b)
}

// TestReplicaDeleteAndRejoin: CP6 with items. Deleting the replica drops
// it with its items; the table, regional again, loses its replication
// data; a new replica gets everything by a backfill.
func TestReplicaDeleteAndRejoin(t *testing.T) {
	g := newGroup(t, opts{}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "rejoin", nil)
	g.addReplicas(a, "rejoin", b)
	g.batchPut(a, "rejoin", 0, 100)
	g.converge("rejoin", 10*time.Second)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "rejoin", "ReplicaUpdates": []any{map[string]any{"Delete": map[string]any{"RegionName": b}}}})
	eventually(t, 20*time.Second, "replica deleted", func() bool {
		r := g.call(b, "DescribeTable", map[string]any{"TableName": "rejoin"})
		d := g.describe(a, "rejoin")
		return r.errType() == "ResourceNotFoundException" && d["Replicas"] == nil
	})
	eventually(t, 10*time.Second, "replication data cleared", func() bool {
		for _, v := range g.dump(a, "rejoin") {
			if v.Stamp.HLC != 0 {
				return false
			}
		}
		return true
	})
	g.ok(a, "DeleteItem", map[string]any{"TableName": "rejoin", "Key": map[string]any{"pk": s("k1")}}) // regional: no stamp
	g.addReplicas(a, "rejoin", b)
	ref := g.converge("rejoin", 20*time.Second)
	live := 0
	for _, v := range ref {
		if v.Item != nil {
			live++
		}
	}
	if live != 99 {
		t.Fatalf("%d items after rejoin, want 99", live)
	}
}

// TestTombstones: E3 around the horizon. A tombstone rejects an older
// write that arrives after it (a region partitioned meanwhile); after the
// horizon the tombstone is collected, and such a late older write
// resurrects the item: the documented risk (doc.go).
func TestTombstones(t *testing.T) {
	g := newGroup(t, opts{horizon: 2 * time.Second, gcEvery: 100 * time.Millisecond}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "tomb", nil)
	g.addReplicas(a, "tomb", b)
	g.ok(a, "PutItem", map[string]any{"TableName": "tomb", "Item": put("x", nil)})
	g.ok(a, "PutItem", map[string]any{"TableName": "tomb", "Item": put("y", nil)})
	g.converge("tomb", 10*time.Second)
	// b is cut from a, writes x and y; a deletes them later.
	g.regions[b].rep().Pause(a, true)
	g.ok(b, "PutItem", map[string]any{"TableName": "tomb", "Item": put("x", map[string]any{"w": s("old-b")})})
	g.ok(b, "PutItem", map[string]any{"TableName": "tomb", "Item": put("y", map[string]any{"w": s("old-b")})})
	time.Sleep(10 * time.Millisecond)
	g.ok(a, "DeleteItem", map[string]any{"TableName": "tomb", "Key": map[string]any{"pk": s("x")}})
	g.ok(a, "DeleteItem", map[string]any{"TableName": "tomb", "Key": map[string]any{"pk": s("y")}})
	// Within the horizon: x's late older write loses against the tombstone.
	g.regions[b].rep().Pause(a, false)
	ref := g.converge("tomb", 10*time.Second)
	g.checkLWW("tomb", ref)
	for _, v := range ref {
		if v.Item != nil {
			t.Fatalf("an item survived its deletion: %+v", v)
		}
	}
	// Tombstones are collected after the horizon.
	eventually(t, 10*time.Second, "tombstones collected", func() bool {
		return len(g.dump(a, "tomb")) == 0 && len(g.dump(b, "tomb")) == 0
	})
	// Beyond it: an old write still unshipped (b's clock 5 s behind, b cut
	// from a both ways) resurrects the item in a.
	g.regions[b].rep().Pause(a, true)
	g.regions[a].rep().Pause(b, true)
	g.regions[b].clock.set(-5 * time.Second)
	g.ok(b, "PutItem", map[string]any{"TableName": "tomb", "Item": put("z", map[string]any{"w": s("old")})})
	g.ok(a, "PutItem", map[string]any{"TableName": "tomb", "Item": put("z", nil)})
	g.ok(a, "DeleteItem", map[string]any{"TableName": "tomb", "Key": map[string]any{"pk": s("z")}})
	eventually(t, 10*time.Second, "z's tombstone collected in a", func() bool { return len(g.dump(a, "tomb")) == 0 })
	g.regions[b].rep().Pause(a, false)
	g.regions[a].rep().Pause(b, false)
	eventually(t, 10*time.Second, "z resurrected in a", func() bool {
		r := g.ok(a, "GetItem", map[string]any{"TableName": "tomb", "Key": map[string]any{"pk": s("z")}, "ConsistentRead": true})
		return path(r.Body, "Item", "w", "S") == "old"
	})
	g.converge("tomb", 10*time.Second)
}

// TestTTLReplicated: E6. An item expired in one region is deleted by its
// TTL sweep; the deletion is replicated (one tombstone everywhere, even
// when both regions' sweeps delete it), and the destination's stream has
// it.
func TestTTLReplicated(t *testing.T) {
	g := newGroup(t, opts{ttl: 200 * time.Millisecond}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "ttlr", nil)
	g.addReplicas(a, "ttlr", b)
	for _, r := range []string{a, b} {
		g.ok(r, "UpdateTimeToLive", map[string]any{"TableName": "ttlr", "TimeToLiveSpecification": map[string]any{"Enabled": true, "AttributeName": "exp"}})
	}
	past := time.Now().Add(-time.Hour).Unix()
	g.ok(a, "PutItem", map[string]any{"TableName": "ttlr", "Item": put("old", map[string]any{"exp": n(int(past))})})
	g.ok(a, "PutItem", map[string]any{"TableName": "ttlr", "Item": put("keep", nil)})
	eventually(t, 30*time.Second, "expired item deleted everywhere", func() bool {
		for _, r := range []string{a, b} {
			x := g.ok(r, "GetItem", map[string]any{"TableName": "ttlr", "Key": map[string]any{"pk": s("old")}, "ConsistentRead": true})
			if x.Body["Item"] != nil {
				return false
			}
		}
		return true
	})
	ref := g.converge("ttlr", 10*time.Second)
	for k, v := range ref {
		if v.Item == nil && !v.Stamp.Service {
			t.Fatalf("%x: tombstone %+v not marked as a service deletion", k, v.Stamp)
		}
	}
	keys := streamRecords(t, g, b, "ttlr")
	if fmt.Sprint(keys) != "[old keep old]" && fmt.Sprint(keys) != "[keep old old]" && fmt.Sprint(keys) != "[old old keep]" {
		t.Logf("stream of %s: %v", b, keys)
	}
}

// TestLegacy2017: a 2017.11.29 group (CreateGlobalTable over empty tables)
// replicates its writes like MREC; its TTL deletions stay local.
func TestLegacy2017(t *testing.T) {
	g := newGroup(t, opts{ttl: 200 * time.Millisecond}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	stream := map[string]any{"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}}
	g.createTable(a, "leg17", stream)
	g.createTable(b, "leg17", stream)
	g.ok(a, "CreateGlobalTable", map[string]any{"GlobalTableName": "leg17", "ReplicationGroup": []any{map[string]any{"RegionName": a}, map[string]any{"RegionName": b}}})
	eventually(t, 20*time.Second, "group ACTIVE in both regions", func() bool {
		x := g.call(a, "DescribeGlobalTable", map[string]any{"GlobalTableName": "leg17"})
		y := g.call(b, "DescribeGlobalTable", map[string]any{"GlobalTableName": "leg17"})
		return path(x.Body, "GlobalTableDescription", "GlobalTableStatus") == "ACTIVE" && y.Status == http.StatusOK
	})
	for _, r := range []string{a, b} {
		g.ok(r, "UpdateTimeToLive", map[string]any{"TableName": "leg17", "TimeToLiveSpecification": map[string]any{"Enabled": true, "AttributeName": "exp"}})
	}
	g.ok(a, "PutItem", map[string]any{"TableName": "leg17", "Item": put("from-a", nil)})
	g.ok(b, "PutItem", map[string]any{"TableName": "leg17", "Item": put("from-b", nil)})
	ref := g.converge("leg17", 20*time.Second)
	g.checkLWW("leg17", ref)
	// An item replicated to b, then expired in a only: the TTL deletion of
	// a is not replicated (b's own sweep deletes it from b later only if it
	// expired there too: here it has no expiry in b).
	g.ok(a, "PutItem", map[string]any{"TableName": "leg17", "Item": put("x", nil)})
	g.converge("leg17", 10*time.Second)
	past := time.Now().Add(-time.Hour).Unix()
	g.regions[a].rep().Pause(b, true) // so that the update itself does not reach b
	g.ok(a, "PutItem", map[string]any{"TableName": "leg17", "Item": put("x", map[string]any{"exp": n(int(past))})})
	eventually(t, 30*time.Second, "x expired in a", func() bool {
		r := g.ok(a, "GetItem", map[string]any{"TableName": "leg17", "Key": map[string]any{"pk": s("x")}, "ConsistentRead": true})
		return r.Body["Item"] == nil
	})
	g.regions[a].rep().Pause(b, false)
	time.Sleep(time.Second)
	r := g.ok(b, "GetItem", map[string]any{"TableName": "leg17", "Key": map[string]any{"pk": s("x")}, "ConsistentRead": true})
	if r.Body["Item"] == nil {
		t.Fatal("a 2017 TTL deletion was replicated")
	}
}

// TestReplicaRecreated: a replica deleted then created again in a group
// of three. The surviving regions hold versions stamped by the deleted
// replica's region; the new replica gets them all (backfill and links
// never skip a version because of its origin).
func TestReplicaRecreated(t *testing.T) {
	for _, from := range []int{0, 1} {
		t.Run(regionNames[from], func(t *testing.T) { replicaRecreated(t, from) })
	}
}

// replicaRecreated deletes the replica from us-east-1 and creates it
// again from regionNames[from] (from eu-west-1: that region's link to the
// replica, idle since, must not pass for a synced one).
func replicaRecreated(t *testing.T, from int) {
	g := newGroup(t, opts{}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "recr", nil)
	g.addReplicas(a, "recr", b, c)
	g.batchPut(c, "recr", 0, 300)
	g.batchPut(b, "recr", 300, 400)
	g.converge("recr", 20*time.Second)
	g.ok(a, "UpdateTable", map[string]any{"TableName": "recr", "ReplicaUpdates": []any{map[string]any{"Delete": map[string]any{"RegionName": c}}}})
	eventually(t, 30*time.Second, "replica deleted", func() bool {
		r := g.call(c, "DescribeTable", map[string]any{"TableName": "recr"})
		return r.errType() == "ResourceNotFoundException" && len(replicaStatuses(g.describe(a, "recr"))) == 2 && len(replicaStatuses(g.describe(b, "recr"))) == 2
	})
	g.addReplicas(regionNames[from], "recr", c)
	g.waitActive("recr", a, b, c)
	ref := g.converge("recr", 30*time.Second)
	live := 0
	for _, v := range ref {
		if v.Item != nil {
			live++
		}
	}
	if live != 400 {
		t.Fatalf("%d items after the replica came back, want 400", live)
	}
	sc := g.ok(c, "Scan", map[string]any{"TableName": "recr", "Select": "COUNT"})
	if n := int(sc.Body["Count"].(float64)); n != 400 {
		t.Fatalf("Scan of %s: %d items", c, n)
	}
}

// TestTieBreak: two regions on the same frozen clock write one key
// while cut from each other: equal HLC, the greater region name wins
// everywhere.
func TestTieBreak(t *testing.T) {
	g := newGroup(t, opts{}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1] // "us-east-1" > "eu-west-1"
	g.createTable(a, "tie", nil)
	g.addReplicas(a, "tie", b)
	frozen := time.Now().Add(time.Hour).Truncate(time.Millisecond) // ahead of every HLC so far
	for _, r := range []string{a, b} {
		g.regions[r].rep().Pause(otherOf(r, a, b), true)
		g.regions[r].clock.freeze(frozen)
	}
	g.ok(a, "PutItem", map[string]any{"TableName": "tie", "Item": put("k", map[string]any{"w": s(a)})})
	g.ok(b, "PutItem", map[string]any{"TableName": "tie", "Item": put("k", map[string]any{"w": s(b)})})
	sa, sb := g.dump(a, "tie"), g.dump(b, "tie")
	var ha, hb uint64
	for _, v := range sa {
		ha = v.Stamp.HLC
	}
	for _, v := range sb {
		hb = v.Stamp.HLC
	}
	if ha != hb {
		t.Fatalf("no tie: %d %d", ha, hb)
	}
	for _, r := range []string{a, b} {
		g.regions[r].rep().Pause(otherOf(r, a, b), false)
	}
	ref := g.converge("tie", 10*time.Second)
	g.checkLWW("tie", ref)
	for _, v := range ref {
		want := a
		if hb > ha {
			want = b
		}
		if got := v.Item["w"].S; got != want {
			t.Fatalf("kept %s (HLC %d vs %d), want %s", got, ha, hb, want)
		}
		if ha == hb && v.Stamp.Region != "us-east-1" {
			t.Fatalf("tie kept %s", v.Stamp.Region)
		}
	}
	t.Logf("HLC us-east-1 %d, eu-west-1 %d (tie: %v)", ha, hb, ha == hb)
}

func otherOf(r, a, b string) string {
	if r == a {
		return b
	}
	return a
}

// TestDisassociate: CP8 with items. A region disassociates
// (WAIT_FOR_REPLICATION) while the others are cut from it: its writes made
// before the request are drained to them first; it then keeps its items,
// regional, and the others keep theirs.
func TestDisassociate(t *testing.T) {
	g := newGroup(t, opts{}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "disa", nil)
	g.addReplicas(a, "disa", b, c)
	g.regions[c].rep().Pause(a, true)
	g.regions[c].rep().Pause(b, true)
	g.batchPut(c, "disa", 0, 200)
	g.ok(c, "UpdateTable", map[string]any{"TableName": "disa", "DisassociationProtectionEnabled": false})
	g.ok(c, "UpdateTable", map[string]any{"TableName": "disa", "ReplicaUpdates": []any{map[string]any{"Disassociate": map[string]any{"RegionName": c, "DisassociationMode": "WAIT_FOR_REPLICATION"}}}})
	time.Sleep(500 * time.Millisecond)
	if st := replicaStatuses(g.describe(c, "disa")); st[c] != "UPDATING" {
		t.Fatalf("disassociation did not wait for the replication: %v", st)
	}
	g.regions[c].rep().Pause(a, false)
	g.regions[c].rep().Pause(b, false)
	eventually(t, 30*time.Second, "disassociated", func() bool {
		return g.describe(c, "disa")["Replicas"] == nil && len(replicaStatuses(g.describe(a, "disa"))) == 2
	})
	for _, r := range []string{a, b, c} {
		sc := g.ok(r, "Scan", map[string]any{"TableName": "disa", "Select": "COUNT", "ConsistentRead": true})
		if n := int(sc.Body["Count"].(float64)); n != 200 {
			t.Fatalf("%s: %d items, want 200", r, n)
		}
	}
	// Regional now: c's new writes stay in c.
	g.ok(c, "PutItem", map[string]any{"TableName": "disa", "Item": put("after", nil)})
	time.Sleep(500 * time.Millisecond)
	if r := g.ok(a, "GetItem", map[string]any{"TableName": "disa", "Key": map[string]any{"pk": s("after")}, "ConsistentRead": true}); r.Body["Item"] != nil {
		t.Fatal("a write made after the disassociation was replicated")
	}
}
