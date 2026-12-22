package mrec_test

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// writer runs random conflicting writes on keys k0..k<keys-1> of table in
// region until ctx ends: PutItem, UpdateItem (counter), DeleteItem,
// conditional PutItem attribute_not_exists, TransactWriteItems of two
// items. It returns the number of acknowledged writes; any answer other
// than success, ConditionalCheckFailedException or a cancelled
// transaction fails the test.
func writer(ctx context.Context, t *testing.T, g *group, region, table, id string, keys int, seed int64, errs *atomic.Int64) int {
	rng := rand.New(rand.NewSource(seed))
	url := g.regions[region].url
	acked := 0
	for i := 0; ctx.Err() == nil; i++ {
		k := "k" + strconv.Itoa(rng.Intn(keys))
		tag := fmt.Sprintf("%s-%s-%d", region, id, i)
		var op string
		var body map[string]any
		switch x := rng.Intn(10); {
		case x < 4:
			op, body = "PutItem", map[string]any{"TableName": table, "Item": put(k, map[string]any{"w": s(tag), "r": s(region)})}
		case x < 6:
			op, body = "UpdateItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s(k)},
				"UpdateExpression": "SET w = :w ADD c :one", "ExpressionAttributeValues": map[string]any{":w": s(tag), ":one": n(1)}}
		case x < 8:
			op, body = "DeleteItem", map[string]any{"TableName": table, "Key": map[string]any{"pk": s(k)}}
		case x < 9:
			op, body = "PutItem", map[string]any{"TableName": table, "Item": put(k, map[string]any{"w": s(tag), "new": s("yes")}),
				"ConditionExpression": "attribute_not_exists(pk)"}
		default:
			k2 := "k" + strconv.Itoa(rng.Intn(keys))
			if k2 == k {
				k2 = k + "x"
			}
			op, body = "TransactWriteItems", map[string]any{"TransactItems": []any{
				map[string]any{"Put": map[string]any{"TableName": table, "Item": put(k, map[string]any{"w": s(tag), "tx": s("1")})}},
				map[string]any{"Put": map[string]any{"TableName": table, "Item": put(k2, map[string]any{"w": s(tag), "tx": s("2")})}},
			}}
		}
		r, err := try(url, op, body)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			errs.Add(1)
			t.Errorf("%s %s: %v", region, op, err)
			continue
		}
		switch {
		case r.Status == http.StatusOK:
			acked++
		case r.errType() == "ConditionalCheckFailedException" || r.errType() == "TransactionCanceledException":
		default:
			errs.Add(1)
			t.Errorf("%s %s: %d %s", region, op, r.Status, r.Raw)
		}
	}
	return acked
}

// TestConvergence is the convergence checker on three regions with skewed
// clocks (E2: -400 ms, 0, +400 ms): concurrent conflicting writes (puts,
// counters, deletes and recreations, attribute_not_exists in several
// regions at once: E4, transactions: E5) through a full partition of one
// region (its replicator paused and its inter-region API unreachable: E7)
// and a stopped replication link; once the writes stop, every region holds
// the same items, item by item, with the same stamps, and each item is
// the write of greatest HLC among all the writes recorded anywhere
// (checkLWW), deletions included (E3).
func TestConvergence(t *testing.T) {
	g := newGroup(t, opts{}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.regions[b].clock.set(400 * time.Millisecond)
	g.regions[c].clock.set(-400 * time.Millisecond)
	g.createTable(a, "conv", nil)
	g.addReplicas(a, "conv", b, c)

	phase := 1500 * time.Millisecond
	if os.Getenv("MREC_LONG") != "" {
		phase = 10 * time.Second
	}
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var errs atomic.Int64
	acked := make([]int, 6)
	for i, r := range []string{a, a, b, b, c, c} {
		wg.Add(1)
		go func(i int, r string) {
			defer wg.Done()
			acked[i] = writer(ctx, t, g, r, "conv", strconv.Itoa(i), 25, int64(i+1), &errs)
		}(i, r)
	}
	time.Sleep(phase)
	// Partition of c: nothing in, nothing out.
	g.regions[c].sw.setDown(true)
	g.regions[c].rep().Pause(a, true)
	g.regions[c].rep().Pause(b, true)
	time.Sleep(phase)
	// Healed; the link a -> b stopped instead.
	g.regions[c].sw.setDown(false)
	g.regions[c].rep().Pause(a, false)
	g.regions[c].rep().Pause(b, false)
	g.regions[a].rep().Pause(b, true)
	time.Sleep(phase)
	g.regions[a].rep().Pause(b, false)
	time.Sleep(phase)
	stop()
	wg.Wait()
	if errs.Load() > 0 {
		t.Fatalf("%d unexpected answers", errs.Load())
	}
	total := 0
	for _, x := range acked {
		total += x
	}
	start := time.Now()
	ref := g.converge("conv", 60*time.Second)
	t.Logf("%d acknowledged writes; converged %s after the last write", total, time.Since(start).Round(time.Millisecond))
	g.checkLWW("conv", ref)
	// The client view agrees: a Scan of each region returns the same items.
	var scans []map[string]string
	for _, r := range g.names {
		sc := g.ok(r, "Scan", map[string]any{"TableName": "conv", "ConsistentRead": true})
		m := map[string]string{}
		for _, it := range sc.Body["Items"].([]any) {
			im := it.(map[string]any)
			m[fmt.Sprint(path(im, "pk", "S"))] = fmt.Sprint(im)
		}
		scans = append(scans, m)
	}
	for i := 1; i < len(scans); i++ {
		if fmt.Sprint(scans[i]) != fmt.Sprint(scans[0]) {
			t.Fatalf("Scan of %s differs from %s", g.names[i], g.names[0])
		}
	}
}
