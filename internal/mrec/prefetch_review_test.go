package mrec_test

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

// Review: hook.Prefetch keys its futures by item suffix only (hook.go:83-88,
// map[string(suffix)]), not by (table, suffix). A TransactWriteItems that
// writes the same key in two replicated tables runs Check (Prefetch) for
// both before Apply (txn/write.go:595-640): the second Prefetch overwrites
// the first table's future, so the first table's write is stamped from the
// OTHER table's stored stamp. When this process has not observed the first
// table's stored stamp (another process of the region applied it, the
// writer's clock is behind), the local overwrite gets an HLC below what it
// overwrote: it is kept here and ignored as stale everywhere else
// (permanent divergence, the case TestLocalWriteAfterRemote guards against
// for single-item writes).
func TestReviewTransactTwoTablesSameKey(t *testing.T) {
	for _, tc := range []struct{ name, keyT2 string }{
		{"same-key", "x"},          // the bug
		{"control-other-key", "y"}, // control: distinct suffixes
	} {
		t.Run(tc.name, func(t *testing.T) { reviewTwoTables(t, tc.keyT2) })
	}
}

func reviewTwoTables(t *testing.T, keyT2 string) {
	g := newGroup(t, opts{pods: 2}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.regions[a].clock.set(10 * time.Second) // a is 10 s ahead
	for _, tb := range []string{"tab1", "tab2"} {
		g.createTable(a, tb, nil)
		g.addReplicas(a, tb, b)
	}
	g.ok(a, "PutItem", map[string]any{"TableName": "tab1", "Item": put("x", map[string]any{"w": s("from-a")})})
	eventually(t, 10*time.Second, "x in b", func() bool {
		r := g.ok(b, "GetItem", map[string]any{"TableName": "tab1", "Key": map[string]any{"pk": s("x")}, "ConsistentRead": true})
		return path(r.Body, "Item", "w", "S") == "from-a"
	})
	// The second process of b (never observed a's stamp; its clock 10 s
	// behind a's) overwrites tab1/x in a transaction that also writes t2.
	pb := g.regions[b].pods[1]
	r, err := try(pb.url, "TransactWriteItems", map[string]any{"TransactItems": []any{
		map[string]any{"Put": map[string]any{"TableName": "tab1", "Item": put("x", map[string]any{"w": s("from-b")})}},
		map[string]any{"Put": map[string]any{"TableName": "tab2", "Item": put(keyT2, map[string]any{"w": s("from-b")})}},
	}})
	if err != nil || r.Status != http.StatusOK {
		t.Fatalf("transaction in b: %v %s", err, r.Raw)
	}
	// Both regions must end with the later write (from-b), as for a single
	// PutItem (TestLocalWriteAfterRemote).
	var last string
	deadline := time.Now().Add(10 * time.Second)
	for {
		da, db := g.dump(a, "tab1"), g.dump(b, "tab1")
		var wa, wb string
		for _, v := range da {
			wa = fmt.Sprintf("%v %+v", v.Item["w"].S, v.Stamp)
		}
		for _, v := range db {
			wb = fmt.Sprintf("%v %+v", v.Item["w"].S, v.Stamp)
		}
		last = fmt.Sprintf("%s: %s | %s: %s", a, wa, b, wb)
		if diff(da, db) == "" {
			for _, v := range da {
				if v.Item["w"].S != "from-b" {
					t.Fatalf("converged on the overwritten version: %s", last)
				}
			}
			t.Logf("converged: %s", last)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("tab1/x diverges 10 s after the transaction: %s", last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
