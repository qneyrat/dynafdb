package streams_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/types"
)

// TestConcurrentSplit runs ADD updates from several clients while the
// stream is split twice and then disabled. Item writes conflict with the
// descriptor change, so no record lands in a closed generation: every
// record lies within its shard's sequence number range, and a KCL-style
// consumer sees each key's counter go 1, 2, 3... without gap or repeat.
func TestConcurrentSplit(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 2, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	arn := c.createTable("race", "NEW_IMAGE")
	const writers, perWriter, nkeys = 4, 60, 6
	var wg sync.WaitGroup
	var mu sync.Mutex
	writes := map[string]int{}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 9))
			for i := 0; i < perWriter; i++ {
				pk := fmt.Sprintf("k%d", r.IntN(nkeys))
				status, resp := c.call("ddb", "UpdateItem", map[string]any{"TableName": "race", "Key": map[string]any{"pk": map[string]any{"S": pk}},
					"UpdateExpression": "ADD n :one", "ExpressionAttributeValues": map[string]any{":one": map[string]any{"N": "1"}}})
				if status != 200 {
					t.Errorf("update: %d %v", status, resp)
					return
				}
				mu.Lock()
				writes[pk]++
				mu.Unlock()
			}
		}()
	}
	for i := 0; i < 2; i++ {
		time.Sleep(30 * time.Millisecond)
		if err := e.svc.Split(ctx, "race"); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	c.ok("ddb", "UpdateTable", map[string]any{"TableName": "race", "StreamSpecification": map[string]any{"StreamEnabled": false}})

	shards := c.shards(arn, 100)
	if len(shards) != 2+4+8 {
		t.Fatalf("%d shards", len(shards))
	}
	done := map[string]bool{}
	seen := map[string][]int{}
	perGen := map[int]int{} // generation index -> records
	genOf := func(i int) int {
		switch {
		case i < 2:
			return 0
		case i < 6:
			return 1
		}
		return 2
	}
	index := map[string]int{}
	for i, s := range shards {
		index[s.ID] = i
	}
	for pass := 0; len(done) < len(shards) && pass < 5; pass++ {
		for _, s := range shards {
			if done[s.ID] || (s.Parent != "" && !done[s.Parent]) {
				continue
			}
			recs, closed := c.readShard(arn, s.ID, 50)
			if !closed || s.End == "" {
				t.Fatalf("shard %s not closed after disabling", s.ID)
			}
			for _, rec := range recs {
				seq := getPath(rec, "dynamodb.SequenceNumber").(string)
				if seq < s.Start || seq > s.End {
					t.Fatalf("record %s outside shard %s range %s..%s", seq, s.ID, s.Start, s.End)
				}
				n, _ := strconv.Atoi(getPath(rec, "dynamodb.NewImage.n.N").(string))
				pk := getPath(rec, "dynamodb.Keys.pk.S").(string)
				seen[pk] = append(seen[pk], n)
				perGen[genOf(index[s.ID])]++
			}
			done[s.ID] = true
		}
	}
	total := 0
	for pk, ns := range seen {
		for i, n := range ns {
			if n != i+1 {
				t.Fatalf("%s: counters %v", pk, ns)
			}
		}
		if len(ns) != writes[pk] {
			t.Fatalf("%s: %d records for %d writes", pk, len(ns), writes[pk])
		}
		total += len(ns)
	}
	if total != writers*perWriter {
		t.Fatalf("%d records for %d writes", total, writers*perWriter)
	}
	if perGen[0] == 0 || perGen[1] == 0 || perGen[2] == 0 {
		t.Fatalf("the splits did not happen during the writes: records per generation %v", perGen)
	}
	t.Logf("records per generation: %v", perGen)
}

// TestPurgeJob runs the purge through the job runner: a table without
// streams sorts before the one with streams.
func TestPurgeJob(t *testing.T) {
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 2, Now: clk.Now, SplitThreshold: -1})
	e.eng.Now = clk.Now
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	c.ok("ddb", "CreateTable", map[string]any{"TableName": "aaa_plain", "BillingMode": "PAY_PER_REQUEST",
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}}})
	arn := c.createTable("zzz_stream", "KEYS_ONLY")
	for k := 0; k < 10; k++ {
		c.put("zzz_stream", fmt.Sprint("old", k), nil)
	}
	clk.Advance(2 * time.Hour)
	for k := 0; k < 10; k++ {
		c.put("zzz_stream", fmt.Sprint("young", k), nil)
	}
	clk.Advance(23 * time.Hour)
	q, err := jobs.NewQueue(ctx, e.db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Enqueue(ctx, streams.KindPurge, nil, nil); err != nil {
		t.Fatal(err)
	}
	r := &jobs.Runner{Queue: q, Registry: e.reg}
	if _, err := r.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	list, err := q.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	purged := false
	for _, j := range list {
		if j.Kind == streams.KindPurge {
			if j.Status != "DONE" {
				t.Fatalf("purge job %+v", j)
			}
			purged = true
		}
	}
	if !purged {
		t.Fatal("no purge job ran")
	}
	total := 0
	for _, s := range c.shards(arn, 100) {
		recs, _ := c.readShard(arn, s.ID, 100)
		for _, rec := range recs {
			if pk := getPath(rec, "dynamodb.Keys.pk.S").(string); pk[:3] == "old" {
				t.Fatalf("%s survived", pk)
			}
		}
		total += len(recs)
	}
	if total != 10 {
		t.Fatalf("%d records left", total)
	}
}

// TestPurgeManyShards measures a purge step on 256 shards, each with old
// and young records.
func TestPurgeManyShards(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 256, Now: clk.Now, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	c.createTable("many", "KEYS_ONLY")
	tb, err := e.cat.Get(ctx, "many")
	if err != nil {
		t.Fatal(err)
	}
	const items = 2048
	write := func(at time.Time, v string) {
		for b := 0; b < items; b += 128 {
			var ops []*engine.WriteOp
			for k := b; k < b+128; k++ {
				op, err := e.eng.PreparePut(tb, &api.PutItemInput{TableName: api.Ptr("many"), Item: types.Item{"pk": types.S(fmt.Sprint(k)), "v": types.S(v)}})
				if err != nil {
					t.Fatal(err)
				}
				ops = append(ops, op)
			}
			if _, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (struct{}, error) {
				tx := engine.NewTx(tr, engine.Origin{Op: "PutItem"}, at)
				for _, op := range ops {
					ck, err := e.eng.Check(ctx, tx, op)
					if err != nil {
						return struct{}{}, err
					}
					if _, err := e.eng.Apply(ctx, tx, ck); err != nil {
						return struct{}{}, err
					}
				}
				return struct{}{}, nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	t0 := clk.Now()
	write(t0, "a")
	write(t0.Add(time.Hour), "b")
	write(t0.Add(2*time.Hour), "c")
	clk.Advance(25*time.Hour + 30*time.Minute) // the "a" and "b" records are old
	start := time.Now()
	if _, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (struct{}, error) {
		return struct{}{}, e.svc.PurgeTable(tr, "many")
	}); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)
	t.Logf("purge of 256 shards (%d records, %d purged): %v", 3*items, 2*items, took)
	if took > 3*time.Second {
		t.Fatalf("purge step took %v", took)
	}
	st, err := streams.ReadState(tb)
	if err != nil {
		t.Fatal(err)
	}
	n, err := fdbx.Read(ctx, e.db, func(tr fdb.ReadTransaction) (int, error) {
		kvs, err := fdbx.ReadAll(tr, append(append([]byte(nil), st.Records...), 's'), append(append([]byte(nil), st.Records...), 't'))
		return len(kvs), err
	})
	if err != nil || n != items {
		t.Fatalf("%d records left, want %d (%v)", n, items, err)
	}
}

// TestUnknownResult: a write whose commit result is unknown and is
// replayed leaves exactly one record.
func TestUnknownResult(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("unknown", "NEW_IMAGE")
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.UnknownNext(1)
	c.put("unknown", "a", map[string]any{"n": map[string]any{"N": "1"}})
	f.UnknownNext(1)
	c.ok("ddb", "UpdateItem", map[string]any{"TableName": "unknown", "Key": map[string]any{"pk": map[string]any{"S": "a"}},
		"UpdateExpression": "ADD n :one", "ExpressionAttributeValues": map[string]any{":one": map[string]any{"N": "1"}}})
	f.UnknownNext(1)
	c.ok("ddb", "TransactWriteItems", map[string]any{"TransactItems": []any{
		map[string]any{"Put": map[string]any{"TableName": "unknown", "Item": map[string]any{"pk": map[string]any{"S": "t1"}}}},
		map[string]any{"Put": map[string]any{"TableName": "unknown", "Item": map[string]any{"pk": map[string]any{"S": "t2"}}}},
	}})
	e.db.SetFaults(nil)
	if n := f.InjectedUnknown.Load(); n != 3 {
		t.Fatalf("%d unknown results injected", n)
	}
	sh := c.shards(arn, 10)
	recs, _ := c.readShard(arn, sh[0].ID, 100)
	var got []string
	for _, r := range recs {
		ev := r["eventName"].(string) + " " + getPath(r, "dynamodb.Keys.pk.S").(string)
		if n, ok := getPath(r, "dynamodb.NewImage.n.N").(string); ok {
			ev += ":" + n
		}
		got = append(got, ev)
	}
	if fmt.Sprint(got) != "[INSERT a:1 MODIFY a:2 INSERT t1 INSERT t2]" {
		t.Fatalf("records %v (faults injected: %d)", got, f.InjectedUnknown.Load())
	}
	s1, s2 := getPath(recs[2], "dynamodb.SequenceNumber").(string), getPath(recs[3], "dynamodb.SequenceNumber").(string)
	v1, _ := streams.ParseSeq(s1)
	v2, _ := streams.ParseSeq(s2)
	if [10]byte(v1[:10]) != [10]byte(v2[:10]) {
		t.Fatalf("TransactWriteItems records in two commits: %s %s", s1, s2)
	}
}
