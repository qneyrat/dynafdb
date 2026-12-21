package main

import (
	"context"
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestHistQuantiles(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	var h Hist
	vals := make([]int64, 100000)
	for i := range vals {
		v := int64(r.ExpFloat64() * 2e6) // ~2 ms mean
		vals[i] = v
		h.Record(time.Duration(v))
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	for _, q := range []float64{.5, .95, .99, .999} {
		want := float64(vals[int(q*float64(len(vals)))-1])
		got := float64(h.Quantile(q))
		if d := (got - want) / want; d > 0.02 || d < -0.02 {
			t.Errorf("q%v = %v, want %v (%.1f%%)", q, got, want, d*100)
		}
	}
	for v := int64(0); v < 1<<20; v += 977 {
		if m := bucketMid(bucketOf(v)); v >= subBuckets && (float64(m-v)/float64(v) > 0.016 || float64(v-m)/float64(v) > 0.016) {
			t.Fatalf("bucket of %d has middle %d", v, m)
		}
	}
	var h2 Hist
	h2.Merge(&h)
	if h2.Count() != h.Count() || h2.Quantile(.99) != h.Quantile(.99) {
		t.Fatal("merge")
	}
}

// Reference values from YCSB's Utils.fnvhash64 (run with java, see
// docs/04-bench.md).
func TestFNV(t *testing.T) {
	for v, want := range map[uint64]uint64{0: 6284781860667377211, 1: 8517097267634966620, 2: 1820151046732198393,
		12345: 1792800413050876852, 9999999999: 3605131173811637474} {
		if got := fnv64(v); got != want {
			t.Errorf("fnv64(%d) = %d, want %d", v, got, want)
		}
	}
}

func TestZipfianSkew(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 2))
	const n = 1_000_000
	z := NewZipfian(n, 0)
	counts := map[int64]int{}
	const draws = 200000
	for i := 0; i < draws; i++ {
		v := z.Next(r, n)
		if v < 0 || v >= n {
			t.Fatalf("out of range %d", v)
		}
		counts[v]++
	}
	// P(0) = 1/zeta(n) ~ 1/15.4 for theta 0.99 and n = 10^6.
	p0 := float64(counts[0]) / draws
	if p0 < 0.055 || p0 > 0.075 {
		t.Errorf("P(0) = %.4f", p0)
	}
	if counts[1] >= counts[0] || counts[10] >= counts[1] {
		t.Errorf("not decreasing: %d %d %d", counts[0], counts[1], counts[10])
	}
	s := NewScrambled(n)
	seen := map[int64]bool{}
	for i := 0; i < 10000; i++ {
		v := s.Next(r)
		if v < 0 || v >= n {
			t.Fatalf("scrambled out of range %d", v)
		}
		seen[v] = true
	}
	if len(seen) < 1000 || len(seen) > 9000 {
		t.Errorf("scrambled: %d distinct keys in 10000 draws", len(seen))
	}
	l := NewLatest(n, zeta(0, 0, n, zipfTheta))
	newest := 0
	for i := 0; i < 10000; i++ {
		v := l.Next(r, n+100)
		if v < 0 || v >= n+100 {
			t.Fatalf("latest out of range %d", v)
		}
		if v == n+99 {
			newest++
		}
	}
	if newest < 400 {
		t.Errorf("latest: newest key drawn %d times in 10000", newest)
	}
}

// TestRawRequests checks that the hand-built JSON bodies are valid and
// carry what the SDK would send.
func TestRawRequests(t *testing.T) {
	var got []map[string]any
	var targets []string
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Errorf("%s: invalid JSON %v: %s", r.Header.Get("X-Amz-Target"), err, b)
		}
		got = append(got, m)
		targets = append(targets, r.Header.Get("X-Amz-Target"))
		switch {
		case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".Query"):
			_, _ = w.Write([]byte(`{"Count":3,"Items":[]}`))
		case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".BatchWriteItem"):
			_, _ = w.Write([]byte(`{"UnprocessedItems":{"t1":[{"PutRequest":{"Item":{"sk":{"N":"1001"}}}}]}}`))
		case strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".GetItem"):
			w.WriteHeader(400)
			_, _ = w.Write([]byte(`{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","message":"m"}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer hs.Close()
	c := &rawClient{hc: hs.Client(), endpoint: hs.URL, table: "t1"}
	ctx := context.Background()
	r := rand.New(rand.NewPCG(3, 3))
	it := makeItem(r, 1234, defaultField, 2)
	if err := c.Put(ctx, it); err != nil {
		t.Fatal(err)
	}
	item := got[0]["Item"].(map[string]any)
	if item["pk"].(map[string]any)["S"] != "p0000001" || item["sk"].(map[string]any)["N"] != "1234" || len(item) != 14 {
		t.Fatalf("item %v", item)
	}
	if err := c.Update(ctx, 5, 3, "abc"); err != nil {
		t.Fatal(err)
	}
	if got[1]["UpdateExpression"] != "SET #f = :v" || got[1]["ExpressionAttributeNames"].(map[string]any)["#f"] != "field3" {
		t.Fatalf("update %v", got[1])
	}
	if n, err := c.Query(ctx, 2500, 7); err != nil || n != 3 || got[2]["Limit"] != 7.0 {
		t.Fatalf("query %d %v %v", n, err, got[2])
	}
	if err := c.Add(ctx, "hot", 4); err != nil || got[3]["UpdateExpression"] != "ADD c :one" {
		t.Fatalf("add %v %v", err, got[3])
	}
	left, err := c.BatchPut(ctx, []*Item{makeItem(r, 1000, 10, 0), makeItem(r, 1001, 10, 0)})
	if err != nil || len(left) != 1 || left[0].ID != 1001 {
		t.Fatalf("batch %v %v", left, err)
	}
	if len(got[4]["RequestItems"].(map[string]any)["t1"].([]any)) != 2 {
		t.Fatalf("batch body %v", got[4])
	}
	_, err = c.Get(ctx, 1)
	if k := errKind(err); k != "ProvisionedThroughputExceededException (400)" {
		t.Fatalf("errKind %q", k)
	}
	for _, tg := range targets {
		if !strings.HasPrefix(tg, "DynamoDB_20120810.") {
			t.Fatal(tg)
		}
	}
}
