package differential

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/ttl"
	"github.com/qneyrat/dynafdb/internal/types"
)

// TestLoadGSI runs 16 concurrent clients on one table with an LSI, two
// GSIs, a stream and TTL, creates a third GSI in the middle of the load,
// then checks at the key level that every index holds exactly the entries
// of the items, that the stream ends on every item's final state, that
// ItemCount is exact, that deleting every item leaves no index or TTL
// entry, that DeleteTable leaves no key, and that no goroutine leaks.
//
//	DIFF_LOAD_SECONDS  duration of the load (default 6)
func TestLoadGSI(t *testing.T) {
	if err := fdbx.SelectAPIVersion(); err != nil {
		t.Fatal(err)
	}
	if _, err := fdb.OpenDefault(); err != nil { // FDB network goroutines are process-wide
		t.Fatal(err)
	}
	runtime.GC()
	baseline := runtime.NumGoroutine()

	srv := newServer(t, serverOpts{Shards: 4, TTLSweepEvery: time.Second, Workers: 4})
	c := srv.Side
	ctx := context.Background()
	const table = "load-gsi"
	must := func(r Resp) Resp {
		t.Helper()
		if r.Err != nil || r.Status != 200 {
			t.Fatalf("%d %v %v", r.Status, r.Err, r.Body)
		}
		return r
	}
	must(c.Call(ctx, "CreateTable", map[string]any{
		"TableName": table, "BillingMode": "PAY_PER_REQUEST",
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "sk", "AttributeType": "N"},
			map[string]any{"AttributeName": "lk", "AttributeType": "S"}, map[string]any{"AttributeName": "gk", "AttributeType": "S"},
			map[string]any{"AttributeName": "gs", "AttributeType": "N"}, map[string]any{"AttributeName": "gk2", "AttributeType": "N"},
		},
		"KeySchema": []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}, map[string]any{"AttributeName": "sk", "KeyType": "RANGE"}},
		"LocalSecondaryIndexes": []any{map[string]any{"IndexName": "lsi1",
			"KeySchema":  []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}, map[string]any{"AttributeName": "lk", "KeyType": "RANGE"}},
			"Projection": map[string]any{"ProjectionType": "KEYS_ONLY"}}},
		"GlobalSecondaryIndexes": []any{
			map[string]any{"IndexName": "gsi1",
				"KeySchema":  []any{map[string]any{"AttributeName": "gk", "KeyType": "HASH"}, map[string]any{"AttributeName": "gs", "KeyType": "RANGE"}},
				"Projection": map[string]any{"ProjectionType": "ALL"}},
			map[string]any{"IndexName": "gsi2",
				"KeySchema":  []any{map[string]any{"AttributeName": "gk2", "KeyType": "HASH"}},
				"Projection": map[string]any{"ProjectionType": "KEYS_ONLY"}},
		},
		"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
	}))
	must(c.Call(ctx, "UpdateTimeToLive", map[string]any{"TableName": table, "TimeToLiveSpecification": map[string]any{"Enabled": true, "AttributeName": "exp"}}))

	dur := time.Duration(envInt("DIFF_LOAD_SECONDS", 6)) * time.Second
	deadline := time.Now().Add(dur)
	var nops, nerr, nunexpected atomic.Int64
	var unexpected sync.Map
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for time.Now().Before(deadline) {
				op, body := loadOp(r)
				res := c.Call(ctx, op, body)
				nops.Add(1)
				if res.Status != 200 {
					nerr.Add(1)
					switch res.ErrType() {
					case "ConditionalCheckFailedException", "TransactionCanceledException":
					default:
						nunexpected.Add(1)
						unexpected.LoadOrStore(op+" "+res.ErrType()+" "+res.ErrMessage(), true)
					}
				}
			}
		}(w)
	}
	// Online GSI creation under load: the backfill races with the writers.
	time.Sleep(dur / 3)
	must(c.Call(ctx, "UpdateTable", map[string]any{"TableName": table,
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "a", "AttributeType": "S"}},
		"GlobalSecondaryIndexUpdates": []any{map[string]any{"Create": map[string]any{"IndexName": "gsi3",
			"KeySchema":  []any{map[string]any{"AttributeName": "a", "KeyType": "HASH"}},
			"Projection": map[string]any{"ProjectionType": "INCLUDE", "NonKeyAttributes": []any{"n"}}}}}}))
	wg.Wait()
	unexpected.Range(func(k, _ any) bool { t.Errorf("unexpected error: %v", k); return true })
	t.Logf("%d ops in %v (%.0f/s), %d refused (conditions, cancellations), %d unexpected", nops.Load(), dur,
		float64(nops.Load())/dur.Seconds(), nerr.Load(), nunexpected.Load())

	waitFor(t, 60*time.Second, "g3 ACTIVE", func() bool {
		d := must(c.Call(ctx, "DescribeTable", map[string]any{"TableName": table}))
		for _, x := range d.Body["Table"].(map[string]any)["GlobalSecondaryIndexes"].([]any) {
			if x.(map[string]any)["IndexStatus"] != "ACTIVE" {
				return false
			}
		}
		return true
	})
	// Items written already expired go with the sweep.
	waitFor(t, 60*time.Second, "TTL sweep", func() bool {
		tb, items := snapshot(t, srv)
		now := uint64(time.Now().Unix())
		for _, it := range items {
			if e, ok := ttl.Expiry(it[tb.TTL.AttributeName]); ok && e <= now && e > now-5*365*86400 {
				return false
			}
		}
		return true
	})

	tb, items := snapshot(t, srv)
	if len(tb.GSIs) != 3 {
		t.Fatalf("GSIs: %+v", tb.GSIs)
	}
	checkIndexes(t, srv, tb, items)
	checkStream(t, c, table, items)
	n, err := fdbx.Read(ctx, srv.DB, func(tr fdb.ReadTransaction) (pair, error) {
		i, s, err := srv.Cat.Stats(tr, tb)
		return pair{i, s}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if int(n.items) != len(items) {
		t.Errorf("ItemCount %d, items %d", n.items, len(items))
	}
	t.Logf("%d items at the end, indexes and stream exact", len(items))

	// Deleting every item leaves no index or TTL entry.
	var reqs []any
	flush := func() {
		if len(reqs) > 0 {
			r := must(c.Call(ctx, "BatchWriteItem", map[string]any{"RequestItems": map[string]any{table: reqs}}))
			if uk, _ := r.Body["UnprocessedItems"].(map[string]any); len(uk) > 0 {
				t.Fatalf("unprocessed: %v", uk)
			}
			reqs = nil
		}
	}
	for _, it := range items {
		reqs = append(reqs, map[string]any{"DeleteRequest": map[string]any{"Key": map[string]any{
			"pk": map[string]any{"S": it["pk"].S}, "sk": map[string]any{"N": it["sk"].N}}}})
		if len(reqs) == 25 {
			flush()
		}
	}
	flush()
	for _, tag := range []byte{keys.TagItem, keys.TagLSI, keys.TagGSI, keys.TagTTL} {
		if k := countRange(t, srv, keys.SpaceRange, tb.Prefix, tag); k != 0 {
			t.Errorf("after deleting every item: %d keys left in subspace %q", k, tag)
		}
	}
	must(c.Call(ctx, "DeleteTable", map[string]any{"TableName": table}))
	waitFor(t, 30*time.Second, "table gone", func() bool {
		return c.Call(ctx, "DescribeTable", map[string]any{"TableName": table}).Status == 400
	})
	if k := countPrefix(t, srv, tb.Prefix); k != 0 {
		t.Errorf("after DeleteTable: %d keys left under the table prefix", k)
	}

	srv.stop()
	waitFor(t, 10*time.Second, "goroutines back to baseline", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+2
	})
	if g := runtime.NumGoroutine(); g > baseline+2 {
		buf := make([]byte, 1<<20)
		t.Errorf("goroutines: %d, baseline %d\n%s", g, baseline, buf[:runtime.Stack(buf, true)])
	}
}

type pair struct{ items, size int64 }

func waitFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for !ok() {
		if time.Now().After(end) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func lv(m map[string]any) map[string]any { return m }

func loadKey(r *rand.Rand) map[string]any {
	return map[string]any{"pk": lv(map[string]any{"S": fmt.Sprintf("p%d", r.Intn(6))}), "sk": lv(map[string]any{"N": strconv.Itoa(r.Intn(6))})}
}

func loadItem(r *rand.Rand) map[string]any {
	it := loadKey(r)
	if r.Intn(4) > 0 {
		it["gk"] = map[string]any{"S": fmt.Sprintf("g%d", r.Intn(3))}
	}
	if r.Intn(3) > 0 {
		it["gs"] = map[string]any{"N": strconv.Itoa(r.Intn(4))}
	}
	if r.Intn(2) > 0 {
		it["gk2"] = map[string]any{"N": strconv.Itoa(r.Intn(3))}
	}
	if r.Intn(2) > 0 {
		it["lk"] = map[string]any{"S": fmt.Sprintf("l%d", r.Intn(3))}
	}
	if r.Intn(2) > 0 {
		it["a"] = map[string]any{"S": fmt.Sprintf("a%d", r.Intn(3))}
	}
	it["n"] = map[string]any{"N": strconv.Itoa(r.Intn(100))}
	switch r.Intn(10) {
	case 0:
		it["exp"] = map[string]any{"N": strconv.FormatInt(time.Now().Unix()-10, 10)} // expired: swept
	case 1, 2:
		it["exp"] = map[string]any{"N": "4102444800"}
	}
	if r.Intn(30) == 0 {
		it["big"] = map[string]any{"S": strings.Repeat("x", 150000)} // two chunks
	}
	return it
}

func loadOp(r *rand.Rand) (string, map[string]any) {
	const table = "load-gsi"
	switch r.Intn(10) {
	case 0, 1, 2:
		b := map[string]any{"TableName": table, "Item": loadItem(r)}
		if r.Intn(4) == 0 {
			b["ConditionExpression"] = "attribute_not_exists(pk)"
		}
		return "PutItem", b
	case 3, 4, 5:
		sets := []string{"n = if_not_exists(n, :z) + :one"}
		vals := map[string]any{":z": map[string]any{"N": "0"}, ":one": map[string]any{"N": "1"}}
		var rem []string
		for _, a := range []string{"gk", "gs", "gk2", "lk", "a"} {
			switch r.Intn(3) {
			case 0:
				v := loadItem(rand.New(rand.NewSource(r.Int63())))
				if x, ok := v[a]; ok {
					sets = append(sets, a+" = :"+a)
					vals[":"+a] = x
				}
			case 1:
				rem = append(rem, a)
			}
		}
		expr := "SET " + strings.Join(sets, ", ")
		if len(rem) > 0 {
			expr += " REMOVE " + strings.Join(rem, ", ")
		}
		return "UpdateItem", map[string]any{"TableName": table, "Key": loadKey(r), "UpdateExpression": expr, "ExpressionAttributeValues": vals}
	case 6:
		return "DeleteItem", map[string]any{"TableName": table, "Key": loadKey(r)}
	case 7:
		var reqs []any
		seen := map[string]bool{}
		for i := 0; i < 8; i++ {
			var k map[string]any
			var req map[string]any
			if r.Intn(3) == 0 {
				k = loadKey(r)
				req = map[string]any{"DeleteRequest": map[string]any{"Key": k}}
			} else {
				k = loadItem(r)
				delete(k, "big")
				req = map[string]any{"PutRequest": map[string]any{"Item": k}}
			}
			ks := canon([]any{k["pk"], k["sk"]})
			if seen[ks] {
				continue
			}
			seen[ks] = true
			reqs = append(reqs, req)
		}
		return "BatchWriteItem", map[string]any{"RequestItems": map[string]any{table: reqs}}
	default:
		var acts []any
		seen := map[string]bool{}
		for i := 0; i < 3; i++ {
			it := loadItem(r)
			delete(it, "big")
			ks := canon([]any{it["pk"], it["sk"]})
			if seen[ks] {
				continue
			}
			seen[ks] = true
			if r.Intn(2) == 0 {
				acts = append(acts, map[string]any{"Put": map[string]any{"TableName": table, "Item": it}})
			} else {
				acts = append(acts, map[string]any{"Update": map[string]any{"TableName": table, "Key": map[string]any{"pk": it["pk"], "sk": it["sk"]},
					"UpdateExpression": "SET gk = :g ADD n :one", "ConditionExpression": "attribute_not_exists(n) OR n < :big",
					"ExpressionAttributeValues": map[string]any{":g": map[string]any{"S": "g9"}, ":one": map[string]any{"N": "1"}, ":big": map[string]any{"N": "1000"}}}})
			}
		}
		return "TransactWriteItems", map[string]any{"TransactItems": acts}
	}
}

// snapshot reads the descriptor and every item in one FDB transaction.
func snapshot(t *testing.T, srv *testServer) (*catalog.Table, []types.Item) {
	t.Helper()
	type snap struct {
		tb    *catalog.Table
		items []types.Item
	}
	s, err := fdbx.Read(context.Background(), srv.DB, func(tr fdb.ReadTransaction) (snap, error) {
		tb, err := srv.Cat.Table(tr, "load-gsi")
		if err != nil {
			return snap{}, err
		}
		b, e := keys.SpaceRange(tb.Prefix, keys.TagItem)
		var items []types.Item
		_, err = engine.ScanItems(tr, tb, engine.RangeOptions{Begin: b, End: e}, func(r engine.ItemRecord) (bool, error) {
			items = append(items, r.Item)
			return true, nil
		})
		return snap{tb, items}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return s.tb, s.items
}

func rawKeys(t *testing.T, srv *testServer, begin, end []byte) [][]byte {
	t.Helper()
	var out [][]byte
	for {
		kvs, err := fdbx.Read(context.Background(), srv.DB, func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) {
			return tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Limit: 10000}).GetSliceWithError()
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, kv := range kvs {
			out = append(out, []byte(kv.Key))
		}
		if len(kvs) < 10000 {
			return out
		}
		begin = append([]byte(kvs[len(kvs)-1].Key), 0)
	}
}

func countRange(t *testing.T, srv *testServer, rng func([]byte, byte) ([]byte, []byte), prefix []byte, tag byte) int {
	b, e := rng(prefix, tag)
	return len(rawKeys(t, srv, b, e))
}

func countPrefix(t *testing.T, srv *testServer, prefix []byte) int {
	b, e, err := keys.PrefixRange(prefix)
	if err != nil {
		t.Fatal(err)
	}
	return len(rawKeys(t, srv, b, e))
}

func sortedHex(l [][]byte) []string {
	out := make([]string, len(l))
	for i, k := range l {
		out[i] = fmt.Sprintf("%x", k)
	}
	sort.Strings(out)
	return out
}

func diffSets(t *testing.T, what string, want, got [][]byte) {
	t.Helper()
	w, g := sortedHex(want), sortedHex(got)
	ws, gs := map[string]bool{}, map[string]bool{}
	for _, k := range w {
		ws[k] = true
	}
	for _, k := range g {
		gs[k] = true
	}
	missing, extra := 0, 0
	for _, k := range w {
		if !gs[k] {
			missing++
		}
	}
	for _, k := range g {
		if !ws[k] {
			extra++
		}
	}
	if missing > 0 || extra > 0 || len(w) != len(g) {
		t.Errorf("%s: %d entries expected, %d found, %d missing, %d extra (dangling)", what, len(w), len(g), missing, extra)
	}
}

// checkIndexes compares the raw LSI, GSI and TTL entries with the entries
// the items call for.
func checkIndexes(t *testing.T, srv *testServer, tb *catalog.Table, items []types.Item) {
	t.Helper()
	for _, ix := range append(append([]*catalog.Index{}, tb.LSIs...), tb.GSIs...) {
		var want [][]byte
		for _, it := range items {
			var k []byte
			var ok bool
			var err error
			if ix.Global {
				k, ok, err = keys.GSIKey(tb.Prefix, ix.Num, ix.KeySchema, tb.KeySchema, it)
			} else {
				k, ok, err = keys.LSIKey(tb.Prefix, ix.Num, ix.KeySchema, tb.KeySchema, it)
			}
			if err != nil {
				t.Fatalf("%s: %v", ix.Name, err)
			}
			if ok {
				want = append(want, k)
			}
		}
		space := keys.LSISpace(tb.Prefix, ix.Num)
		if ix.Global {
			space = keys.GSISpace(tb.Prefix, ix.Num)
		}
		b, e := keys.ComponentRange(space)
		got := rawKeys(t, srv, b, e)
		diffSets(t, "index "+ix.Name, want, got)
		if len(want) == 0 {
			t.Errorf("index %s: no entries, the load did not exercise it", ix.Name)
		}
	}
	now := uint64(time.Now().Unix())
	var want [][]byte
	for _, it := range items {
		e, ok := ttl.Expiry(it["exp"])
		if !ok || e+5*365*86400 < now {
			continue
		}
		k, err := keys.TTLKey(tb.Prefix, tb.KeySchema, it, e)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, k)
	}
	b, e := keys.SpaceRange(tb.Prefix, keys.TagTTL)
	diffSets(t, "TTL index", want, rawKeys(t, srv, b, e))
}

// checkStream reads every shard and checks that the last record of every
// key is the item's final state (REMOVE for a missing item).
func checkStream(t *testing.T, c *Side, table string, items []types.Item) {
	t.Helper()
	ctx := context.Background()
	s, ok := readStream(ctx, c, table).(map[string]any)
	if !ok || s["ByKey"] == nil {
		t.Fatalf("stream: %v", s)
	}
	last := map[string]map[string]any{}
	for _, x := range s["ByKey"].([]any) {
		g := x.(map[string]any)
		recs := g["Records"].([]any)
		last[canon(g["Keys"])] = recs[len(recs)-1].(map[string]any)
	}
	final := map[string]string{}
	for _, it := range items {
		k := canon(map[string]any{"pk": map[string]any{"S": it["pk"].S}, "sk": map[string]any{"N": it["sk"].N}})
		j, err := json.Marshal(it)
		if err != nil {
			t.Fatal(err)
		}
		final[k] = string(j)
	}
	bad := 0
	for k, rec := range last {
		d := rec["dynamodb"].(map[string]any)
		want, present := final[k]
		switch {
		case rec["eventName"] == "REMOVE":
			if present {
				bad++
			}
		case !present:
			bad++
		default:
			if !jsonEqual(canon(d["NewImage"]), want) {
				bad++
			}
		}
	}
	for k := range final {
		if _, ok := last[k]; !ok {
			bad++
		}
	}
	if bad > 0 {
		t.Errorf("stream: %d keys whose last record is not the final state (%v records, %d keys)", bad, s["Count"], len(last))
	}
}

func jsonEqual(a, b string) bool {
	var x, y any
	if err := json.Unmarshal([]byte(a), &x); err != nil {
		return false
	}
	if err := json.Unmarshal([]byte(b), &y); err != nil {
		return false
	}
	return bytes.Equal([]byte(canon(x)), []byte(canon(y)))
}
