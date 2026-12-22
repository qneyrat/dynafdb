package mrec_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/mrec"
)

func TestStampOrder(t *testing.T) {
	a := mrec.Stamp{HLC: 10, Region: "eu-west-1"}
	b := mrec.Stamp{HLC: 10, Region: "us-east-1"}
	c := mrec.Stamp{HLC: 11, Region: "ap-northeast-1"}
	if !a.Less(b) || b.Less(a) || !b.Less(c) || c.Less(a) || a.Less(a) {
		t.Fatal("order")
	}
	if !a.Same(mrec.Stamp{HLC: 10, Region: "eu-west-1", Deleted: true}) || a.Same(b) {
		t.Fatal("same")
	}
	var zero mrec.Stamp
	if !zero.Less(a) {
		t.Fatal("zero stamp must lose")
	}
}

func TestClock(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	c := mrec.NewClock(func() time.Time { return now })
	h1 := c.Now()
	h2 := c.Now()
	if h1 != mrec.HLCOf(now, 0) || h2 != h1+1 {
		t.Fatalf("same millisecond: %d %d", h1, h2)
	}
	// A remote value ahead of the physical clock: the clock follows it.
	remote := mrec.HLCOf(now.Add(500*time.Millisecond), 7)
	if h := c.After(remote); h != remote+1 {
		t.Fatalf("after remote: %d, want %d", h, remote+1)
	}
	if h := c.Now(); h != remote+2 {
		t.Fatalf("logical carry: %d", h)
	}
	now = now.Add(time.Second)
	if h := c.Now(); h != mrec.HLCOf(now, 0) {
		t.Fatalf("physical again: %d", h)
	}
}

func put(pk string, attrs map[string]any) map[string]any {
	it := map[string]any{"pk": map[string]any{"S": pk}}
	for k, v := range attrs {
		it[k] = v
	}
	return it
}

func s(v string) map[string]any { return map[string]any{"S": v} }
func n(v int) map[string]any    { return map[string]any{"N": strconv.Itoa(v)} }

// TestTwoRegions: E1 (writes in each region, the same items everywhere),
// replicated writes in the destination's stream and GSI, no echo (E10):
// each version applied once per other region.
func TestTwoRegions(t *testing.T) {
	g := newGroup(t, opts{}, regionNames[:2]...)
	a, b := regionNames[0], regionNames[1]
	g.createTable(a, "ttab", map[string]any{
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "g", "AttributeType": "S"}},
		"GlobalSecondaryIndexes": []any{map[string]any{"IndexName": "byg", "KeySchema": []any{map[string]any{"AttributeName": "g", "KeyType": "HASH"}},
			"Projection": map[string]any{"ProjectionType": "ALL"}}},
	})
	g.addReplicas(a, "ttab", b)
	d := g.describe(b, "ttab")
	for _, r := range d["Replicas"].([]any) {
		if desc := path(r.(map[string]any), "ReplicaStatusDescription"); desc != nil {
			t.Fatalf("replica description %v", desc)
		}
	}
	for i := 0; i < 20; i++ {
		g.ok(a, "PutItem", map[string]any{"TableName": "ttab", "Item": put("a"+strconv.Itoa(i), map[string]any{"g": s("x"), "v": n(i)})})
		g.ok(b, "PutItem", map[string]any{"TableName": "ttab", "Item": put("b"+strconv.Itoa(i), map[string]any{"g": s("y"), "v": n(i)})})
	}
	g.ok(a, "DeleteItem", map[string]any{"TableName": "ttab", "Key": map[string]any{"pk": s("b3")}})
	g.ok(b, "UpdateItem", map[string]any{"TableName": "ttab", "Key": map[string]any{"pk": s("a5")}, "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": map[string]any{":v": n(500)}})
	ref := g.converge("ttab", 20*time.Second)
	g.checkLWW("ttab", ref)
	live := 0
	for _, v := range ref {
		if v.Item != nil {
			live++
		}
	}
	if live != 39 {
		t.Fatalf("live items %d, want 39", live)
	}
	// GSI of the destination maintained by the replicated writes.
	q := g.ok(b, "Query", map[string]any{"TableName": "ttab", "IndexName": "byg", "KeyConditionExpression": "g = :g", "ExpressionAttributeValues": map[string]any{":g": s("x")}})
	if c := q.Body["Count"].(float64); c != 20 {
		t.Fatalf("GSI count in %s: %v", b, c)
	}
	// Strongly consistent read in the destination.
	gi := g.ok(b, "GetItem", map[string]any{"TableName": "ttab", "Key": map[string]any{"pk": s("a5")}, "ConsistentRead": true})
	if v := path(gi.Body, "Item", "v", "N"); v != "500" {
		t.Fatalf("a5 in %s: %v", b, v)
	}
	// The stream of the destination holds the replicated writes.
	recs := streamRecords(t, g, b, "ttab")
	byKey := map[string]int{}
	for _, r := range recs {
		byKey[r]++
	}
	if byKey["a0"] < 1 || byKey["b0"] < 1 {
		t.Fatalf("stream of %s: %v", b, byKey)
	}
	// No echo: each local write applied once in the other region.
	for _, r := range []string{a, b} {
		recs, _ := g.regions[r].rep().ReadAudit(g.ctx, "ttab")
		if r == a && len(recs) != 21 || r == b && len(recs) != 21 {
			t.Fatalf("%s: %d local writes recorded", r, len(recs))
		}
	}
	// Each region applies at most the other's 21 writes (no amplification);
	// a5, written in both, may come back to b as b's own version (stale).
	for _, x := range [][2]string{{a, b}, {b, a}} {
		r := g.regions[x[1]].rep()
		ap, st := counter(r, x[0], x[1], "applied"), counter(r, x[0], x[1], "stale")
		if ap > 21 || ap < 20 || ap+st < 21 || st > 1 {
			t.Fatalf("applied in %s from %s: %v applied, %v stale", x[1], x[0], ap, st)
		}
	}
}

// streamRecords returns the pk of every record of the stream of table in
// region, in order.
func streamRecords(t *testing.T, g *group, region, table string) []string {
	t.Helper()
	d := g.describe(region, table)
	arn, _ := d["LatestStreamArn"].(string)
	if arn == "" {
		t.Fatalf("no stream on %s in %s", table, region)
	}
	ds := g.ok(region, "Streams.DescribeStream", map[string]any{"StreamArn": arn})
	var out []string
	for _, sh := range path(ds.Body, "StreamDescription", "Shards").([]any) {
		id := sh.(map[string]any)["ShardId"]
		it := g.ok(region, "Streams.GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": id, "ShardIteratorType": "TRIM_HORIZON"}).Body["ShardIterator"]
		for i := 0; i < 20 && it != nil; i++ {
			gr := g.ok(region, "Streams.GetRecords", map[string]any{"ShardIterator": it})
			rs, _ := gr.Body["Records"].([]any)
			for _, r := range rs {
				out = append(out, fmt.Sprint(path(r.(map[string]any), "dynamodb", "Keys", "pk", "S")))
			}
			if len(rs) == 0 {
				break
			}
			it = gr.Body["NextShardIterator"]
		}
	}
	return out
}

func counter(r *mrec.Replicator, source, dest, result string) float64 {
	return r.AppliedCount(source, dest, result)
}
