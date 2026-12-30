package streams_test

import (
	"context"
	"encoding/json"
	"fmt"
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

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// client wraps rawClient with the calls the tests use.
type client struct{ rawClient }

func (c client) ok(svc, op string, body any) map[string]any {
	c.t.Helper()
	status, resp := c.call(svc, op, body)
	if status != 200 {
		c.t.Fatalf("%s %v: %d %v", op, body, status, resp)
	}
	m, _ := resp.(map[string]any)
	return m
}

func (c client) fails(svc, op string, body any, wantType, wantMsg string) {
	c.t.Helper()
	status, resp := c.call(svc, op, body)
	m, _ := resp.(map[string]any)
	typ, _ := m["__type"].(string)
	msg, _ := m["message"].(string)
	if status != 400 || typ != "com.amazonaws.dynamodb.v20120810#"+wantType && typ != "com.amazon.coral.validate#"+wantType || msg != wantMsg {
		c.t.Fatalf("%s %v: got %d %v, want %s %q", op, body, status, resp, wantType, wantMsg)
	}
}

func (c client) createTable(name, view string) string {
	c.t.Helper()
	r := c.ok("ddb", "CreateTable", map[string]any{
		"TableName":            name,
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}},
		"BillingMode":          "PAY_PER_REQUEST",
		"StreamSpecification":  map[string]any{"StreamEnabled": true, "StreamViewType": view},
	})
	return getPath(r, "TableDescription.LatestStreamArn").(string)
}

func (c client) put(table, pk string, attrs map[string]any) {
	c.t.Helper()
	item := map[string]any{"pk": map[string]any{"S": pk}}
	for k, v := range attrs {
		item[k] = v
	}
	c.ok("ddb", "PutItem", map[string]any{"TableName": table, "Item": item})
}

type shardDesc struct {
	ID, Parent string
	Start, End string
}

func (c client) shards(arn string, limit int) []shardDesc {
	c.t.Helper()
	var out []shardDesc
	req := map[string]any{"StreamArn": arn, "Limit": limit}
	for {
		r := c.ok("streams", "DescribeStream", req)
		list, _ := getPath(r, "StreamDescription.Shards").([]any)
		if len(list) > limit {
			c.t.Fatalf("DescribeStream returned %d shards for Limit %d", len(list), limit)
		}
		for _, s := range list {
			d := shardDesc{ID: getPath(s, "ShardId").(string)}
			d.Parent, _ = getPath(s, "ParentShardId").(string)
			d.Start, _ = getPath(s, "SequenceNumberRange.StartingSequenceNumber").(string)
			d.End, _ = getPath(s, "SequenceNumberRange.EndingSequenceNumber").(string)
			out = append(out, d)
		}
		last, _ := getPath(r, "StreamDescription.LastEvaluatedShardId").(string)
		if last == "" {
			return out
		}
		req["ExclusiveStartShardId"] = last
	}
}

// readShard reads a shard from TRIM_HORIZON until a closed shard is
// exhausted (closed=true) or an open shard has no more records.
func (c client) readShard(arn, shard string, limit int) (recs []map[string]any, closed bool) {
	c.t.Helper()
	r := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"})
	it := r["ShardIterator"].(string)
	for {
		r := c.ok("streams", "GetRecords", map[string]any{"ShardIterator": it, "Limit": limit})
		list, _ := r["Records"].([]any)
		for _, x := range list {
			recs = append(recs, x.(map[string]any))
		}
		next, _ := r["NextShardIterator"].(string)
		if next == "" {
			return recs, true
		}
		if len(list) == 0 {
			return recs, false
		}
		it = next
	}
}

// TestKCLLineage writes through two splits (4, 8, then 16 shards) and
// consumes the stream as KCL does: a shard is processed only after its
// parent was read to its end. Every key must then see its changes exactly
// once and in order.
func TestKCLLineage(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 4, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	arn := c.createTable("lineage", "NEW_AND_OLD_IMAGES")
	const keys = 40
	version := map[string]int{}
	write := func() {
		for k := 0; k < keys; k++ {
			pk := fmt.Sprintf("k%02d", k)
			version[pk]++
			c.put("lineage", pk, map[string]any{"n": map[string]any{"N": strconv.Itoa(version[pk])}})
		}
	}
	write()
	if err := e.svc.Split(ctx, "lineage"); err != nil {
		t.Fatal(err)
	}
	write()
	write()
	if err := e.svc.Split(ctx, "lineage"); err != nil {
		t.Fatal(err)
	}
	write()
	for k := 0; k < keys; k += 3 {
		c.ok("ddb", "DeleteItem", map[string]any{"TableName": "lineage", "Key": map[string]any{"pk": map[string]any{"S": fmt.Sprintf("k%02d", k)}}})
	}

	shards := c.shards(arn, 3)
	if len(shards) != 4+8+16 {
		t.Fatalf("%d shards", len(shards))
	}
	byID := map[string]shardDesc{}
	for i, s := range shards {
		byID[s.ID] = s
		if i > 0 && shards[i-1].ID >= s.ID {
			t.Fatalf("shards out of order: %s then %s", shards[i-1].ID, s.ID)
		}
		closed := i < 12
		if s.Start == "" || (s.End != "") != closed {
			t.Fatalf("shard %d: range %q..%q", i, s.Start, s.End)
		}
	}
	// Lineage: child j of a generation of N shards has parent j % (N/2).
	for gi, g := range [][2]int{{0, 4}, {4, 12}, {12, 28}} {
		for j := g[0]; j < g[1]; j++ {
			s := shards[j]
			if gi == 0 {
				if s.Parent != "" {
					t.Fatalf("shard %d has parent %s", j, s.Parent)
				}
				continue
			}
			n := g[1] - g[0]
			prevStart := []int{0, 0, 4}[gi]
			want := shards[prevStart+(j-g[0])%(n/2)].ID
			if s.Parent != want {
				t.Fatalf("shard %d parent %s, want %s", j, s.Parent, want)
			}
		}
	}
	// The children of a shard (ShardFilter).
	r := c.ok("streams", "DescribeStream", map[string]any{"StreamArn": arn, "ShardFilter": map[string]any{"Type": "CHILD_SHARDS", "ShardId": shards[1].ID}})
	kids, _ := getPath(r, "StreamDescription.Shards").([]any)
	if len(kids) != 2 || getPath(kids[0], "ShardId") != shards[5].ID || getPath(kids[1], "ShardId") != shards[9].ID {
		t.Fatalf("children of %s: %v", shards[1].ID, kids)
	}

	// KCL-style consumption.
	done := map[string]bool{}
	seen := map[string][]string{} // key -> events "INSERT:1", "MODIFY:2", "REMOVE"
	for pass := 0; len(done) < len(shards) && pass < 10; pass++ {
		for _, s := range shards {
			if done[s.ID] || (s.Parent != "" && !done[s.Parent] && byID[s.Parent].ID != "") {
				continue
			}
			recs, closed := c.readShard(arn, s.ID, 7)
			for _, rec := range recs {
				pk := getPath(rec, "dynamodb.Keys.pk.S").(string)
				ev := rec["eventName"].(string)
				if n, ok := getPath(rec, "dynamodb.NewImage.n.N").(string); ok {
					ev += ":" + n
				}
				seen[pk] = append(seen[pk], ev)
			}
			if !closed && s.End != "" {
				t.Fatalf("closed shard %s not exhausted", s.ID)
			}
			done[s.ID] = true // open shards: caught up
		}
	}
	for k := 0; k < keys; k++ {
		pk := fmt.Sprintf("k%02d", k)
		want := []string{"INSERT:1", "MODIFY:2", "MODIFY:3", "MODIFY:4"}
		if k%3 == 0 {
			want = append(want, "REMOVE")
		}
		if fmt.Sprint(seen[pk]) != fmt.Sprint(want) {
			t.Errorf("%s: events %v, want %v", pk, seen[pk], want)
		}
	}
}

// TestPurgeAndRetention trims records older than 24 h with the purge job,
// answers TrimmedDataAccessException for positions before the trim point,
// expires iterators after 15 minutes and forgets disabled streams after
// the retention.
func TestPurgeAndRetention(t *testing.T) {
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 2, Now: clk.Now, SplitThreshold: -1})
	e.eng.Now = clk.Now
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	arn := c.createTable("purge", "KEYS_ONLY")
	for h := 0; h < 6; h++ {
		for k := 0; k < 10; k++ {
			c.put("purge", fmt.Sprintf("h%d-k%d", h, k), map[string]any{"v": map[string]any{"N": strconv.Itoa(h)}})
		}
		clk.Advance(time.Hour)
	}
	shards := c.shards(arn, 100)
	type pos struct{ shard, seq string }
	var oldest []pos
	total := 0
	for _, s := range shards {
		recs, _ := c.readShard(arn, s.ID, 1000)
		total += len(recs)
		if len(recs) > 0 {
			oldest = append(oldest, pos{s.ID, getPath(recs[0], "dynamodb.SequenceNumber").(string)})
		}
	}
	if total != 60 {
		t.Fatalf("%d records before purge", total)
	}
	stale := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": oldest[0].shard, "ShardIteratorType": "AT_SEQUENCE_NUMBER", "SequenceNumber": oldest[0].seq})["ShardIterator"]

	// 26 h after the first writes (written at 10:00 .. 15:00): the records
	// of 10:00 and 11:00 are older than 24 h.
	clk.Advance(20 * time.Hour) // now 12:00 next day
	fresh := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": oldest[1].shard, "ShardIteratorType": "AT_SEQUENCE_NUMBER", "SequenceNumber": oldest[1].seq})["ShardIterator"]
	runPurge(t, e)
	total = 0
	for _, s := range shards {
		recs, _ := c.readShard(arn, s.ID, 1000)
		total += len(recs)
		for _, r := range recs {
			pk := getPath(r, "dynamodb.Keys.pk.S").(string)
			if pk[:2] == "h0" || pk[:2] == "h1" {
				t.Fatalf("record %s survived the purge", pk)
			}
		}
	}
	if total != 40 {
		t.Fatalf("%d records after purge, want 40", total)
	}
	trimmedMsg := "The operation attempted to read past the oldest stream record in a shard."
	c.fails("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": oldest[0].shard, "ShardIteratorType": "AT_SEQUENCE_NUMBER", "SequenceNumber": oldest[0].seq},
		"TrimmedDataAccessException", trimmedMsg)
	c.fails("streams", "GetRecords", map[string]any{"ShardIterator": fresh}, "TrimmedDataAccessException", trimmedMsg)
	// An iterator lives 15 minutes.
	c.fails("streams", "GetRecords", map[string]any{"ShardIterator": stale}, "ExpiredIteratorException", "")
	it := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": oldest[1].shard, "ShardIteratorType": "TRIM_HORIZON"})["ShardIterator"]
	clk.Advance(14 * time.Minute)
	c.ok("streams", "GetRecords", map[string]any{"ShardIterator": it})
	clk.Advance(2 * time.Minute)
	c.fails("streams", "GetRecords", map[string]any{"ShardIterator": it}, "ExpiredIteratorException", "")

	// Disable: the stream stays listed and readable for 24 h, then goes.
	c.ok("ddb", "UpdateTable", map[string]any{"TableName": "purge", "StreamSpecification": map[string]any{"StreamEnabled": false}})
	if l := c.ok("streams", "ListStreams", map[string]any{"TableName": "purge"})["Streams"].([]any); len(l) != 1 {
		t.Fatalf("streams after disable: %v", l)
	}
	clk.Advance(23 * time.Hour)
	runPurge(t, e)
	c.ok("streams", "DescribeStream", map[string]any{"StreamArn": arn})
	clk.Advance(2 * time.Hour)
	runPurge(t, e)
	c.fails("streams", "DescribeStream", map[string]any{"StreamArn": arn}, "ResourceNotFoundException", "Requested resource not found: Stream: "+arn+" not found")
	if l := c.ok("streams", "ListStreams", map[string]any{"TableName": "purge"})["Streams"].([]any); len(l) != 0 {
		t.Fatalf("streams after retention: %v", l)
	}
	// Nothing of the stream is left in the table's key space.
	tb, err := e.cat.Get(ctx, "purge")
	if err != nil {
		t.Fatal(err)
	}
	n, err := fdbx.Read(ctx, e.db, func(tr fdb.ReadTransaction) (int, error) {
		kvs, err := fdbx.ReadAll(tr, append(append([]byte(nil), tb.Prefix...), 's'), append(append([]byte(nil), tb.Prefix...), 't'))
		return len(kvs), err
	})
	if err != nil || n != 0 {
		t.Fatalf("%d stream keys left (%v)", n, err)
	}
}

// runPurge runs the purge job's step for every table and the orphan phase.
func runPurge(t *testing.T, e *testEnv) {
	t.Helper()
	ctx := context.Background()
	names, err := fdbx.Read(ctx, e.db, func(tr fdb.ReadTransaction) ([]string, error) {
		n, _, err := e.cat.ListNames(tr, "", 100)
		return n, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if _, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (struct{}, error) {
			return struct{}{}, e.svc.PurgeTable(tr, n)
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestAutoSplit doubles the shard count of a stream whose shard received
// more than SplitThreshold records in the last complete minute.
func TestAutoSplit(t *testing.T) {
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 1, Now: clk.Now, SplitThreshold: 5})
	e.eng.Now = clk.Now
	c := client{rawClient{t, e.url}}
	arn := c.createTable("hot", "KEYS_ONLY")
	for k := 0; k < 4; k++ {
		c.put("hot", fmt.Sprint(k), nil)
	}
	clk.Advance(time.Minute)
	runPurge(t, e)
	if n := len(c.shards(arn, 100)); n != 1 {
		t.Fatalf("%d shards below the threshold", n)
	}
	for k := 0; k < 8; k++ {
		c.put("hot", fmt.Sprint(k), map[string]any{"x": map[string]any{"S": "y"}})
	}
	runPurge(t, e) // the minute is not complete yet
	if n := len(c.shards(arn, 100)); n != 1 {
		t.Fatalf("%d shards during the hot minute", n)
	}
	clk.Advance(time.Minute)
	runPurge(t, e)
	sh := c.shards(arn, 100)
	if len(sh) != 3 || sh[1].Parent != sh[0].ID || sh[2].Parent != sh[0].ID || sh[0].End == "" {
		t.Fatalf("after split: %+v", sh)
	}
	// Records go to the children now.
	c.put("hot", "after", nil)
	recs1, _ := c.readShard(arn, sh[1].ID, 100)
	recs2, _ := c.readShard(arn, sh[2].ID, 100)
	if len(recs1)+len(recs2) != 1 {
		t.Fatalf("records in children: %d + %d", len(recs1), len(recs2))
	}
}

// TestTransactionRecords checks that two items written in one FDB
// transaction get distinct, ordered sequence numbers (decision D8), and
// that service writes carry the TTL userIdentity.
func TestTransactionRecords(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1})
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	arn := c.createTable("txn", "NEW_IMAGE")
	c.put("txn", "gone", nil)
	tb, err := e.cat.Get(ctx, "txn")
	if err != nil {
		t.Fatal(err)
	}
	var ops []*engine.WriteOp
	for _, pk := range []string{"x", "y"} {
		op, err := e.eng.PreparePut(tb, &api.PutItemInput{TableName: api.Ptr("txn"), Item: types.Item{"pk": types.S(pk)}})
		if err != nil {
			t.Fatal(err)
		}
		ops = append(ops, op)
	}
	if _, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (struct{}, error) {
		tx := engine.NewTx(tr, engine.Origin{Op: "TransactWriteItems"}, time.Now())
		var cs []*engine.Checked
		for _, op := range ops {
			ck, err := e.eng.Check(ctx, tx, op)
			if err != nil {
				return struct{}{}, err
			}
			cs = append(cs, ck)
		}
		for _, ck := range cs {
			if _, err := e.eng.Apply(ctx, tx, ck); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	del, err := e.eng.PrepareDelete(tb, &api.DeleteItemInput{TableName: api.Ptr("txn"), Key: types.Item{"pk": types.S("gone")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.eng.Write(ctx, engine.Origin{Op: "TTL", Service: true}, del); err != nil {
		t.Fatal(err)
	}
	sh := c.shards(arn, 100)
	recs, _ := c.readShard(arn, sh[0].ID, 100)
	if len(recs) != 4 {
		t.Fatalf("%d records", len(recs))
	}
	s1, s2 := getPath(recs[1], "dynamodb.SequenceNumber").(string), getPath(recs[2], "dynamodb.SequenceNumber").(string)
	v1, ok1 := streams.ParseSeq(s1)
	v2, ok2 := streams.ParseSeq(s2)
	if !ok1 || !ok2 || s1 >= s2 || [10]byte(v1[:10]) != [10]byte(v2[:10]) || [2]byte(v1[10:]) != [2]byte{0, 0} || [2]byte(v2[10:]) != [2]byte{0, 1} {
		t.Fatalf("transaction records %s, %s", s1, s2)
	}
	if recs[3]["eventName"] != "REMOVE" || getPath(recs[3], "userIdentity.Type") != "Service" || getPath(recs[3], "userIdentity.PrincipalId") != "dynamodb.amazonaws.com" {
		t.Fatalf("TTL record: %v", recs[3])
	}
	if _, ok := recs[0]["userIdentity"]; ok {
		t.Fatalf("user record with userIdentity: %v", recs[0])
	}
	// The eventID is stable.
	again, _ := c.readShard(arn, sh[0].ID, 100)
	if again[2]["eventID"] != recs[2]["eventID"] || recs[1]["eventID"] == recs[2]["eventID"] {
		t.Fatal("eventID not stable or not unique")
	}
}

// TestLargeRecords: records of two 400 KB images are chunked, and a
// GetRecords page stops near 1 MB without splitting a record.
func TestLargeRecords(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("large", "NEW_AND_OLD_IMAGES")
	big := func(ch string) map[string]any {
		b := make([]byte, 380_000)
		for i := range b {
			b[i] = ch[0]
		}
		return map[string]any{"d": map[string]any{"S": string(b)}}
	}
	c.put("large", "a", big("x"))
	c.put("large", "a", big("y"))
	c.put("large", "a", big("z"))
	sh := c.shards(arn, 100)
	r := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": sh[0].ID, "ShardIteratorType": "TRIM_HORIZON"})
	it := r["ShardIterator"].(string)
	var pages []int
	var events []string
	for i := 0; i < 5; i++ {
		r := c.ok("streams", "GetRecords", map[string]any{"ShardIterator": it})
		recs := r["Records"].([]any)
		if len(recs) == 0 {
			break
		}
		pages = append(pages, len(recs))
		for _, x := range recs {
			rec := x.(map[string]any)
			events = append(events, rec["eventName"].(string))
			if rec["eventName"] == "MODIFY" {
				old := getPath(rec, "dynamodb.OldImage.d.S").(string)
				nw := getPath(rec, "dynamodb.NewImage.d.S").(string)
				if len(old) != 380_000 || len(nw) != 380_000 || old[0] == nw[0] {
					t.Fatal("bad images")
				}
			}
		}
		it = r["NextShardIterator"].(string)
	}
	// INSERT (~380 KB) + MODIFY (~760 KB) exceed 1 MB: two pages at least.
	if fmt.Sprint(events) != "[INSERT MODIFY MODIFY]" || len(pages) < 2 {
		t.Fatalf("events %v in pages %v", events, pages)
	}
}

// TestDeleteTable: deleting a table removes its streams (records die with
// the table's key space); the purge job forgets their boundaries.
// TestDeleteTable: the streams of a deleted table stay readable, DISABLED,
// for the retention (DynamoDB Local, observed), also beside a table
// recreated under the same name; then the purge job's orphan phase clears
// the records, the store entries and the tombstone.
func TestDeleteTable(t *testing.T) {
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 2, Now: clk.Now, SplitThreshold: -1})
	e.eng.Now = clk.Now
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	arn := c.createTable("dropped", "KEYS_ONLY")
	c.put("dropped", "a", nil)
	tb, err := e.cat.Get(ctx, "dropped")
	if err != nil {
		t.Fatal(err)
	}
	st, err := streams.ReadState(tb)
	if err != nil || st.Records == nil || st.RecordsOf != tb.ID {
		t.Fatalf("records prefix %x of %q (%v)", st.Records, st.RecordsOf, err)
	}
	c.ok("ddb", "DeleteTable", map[string]any{"TableName": "dropped"})

	read := func(arn string) []string {
		var pks []string
		for _, sh := range c.shards(arn, 100) {
			recs, closed := c.readShard(arn, sh.ID, 100)
			if !closed || sh.End == "" {
				t.Fatalf("shard %s of a dropped table: closed %v, end %q", sh.ID, closed, sh.End)
			}
			for _, r := range recs {
				pks = append(pks, getPath(r, "dynamodb.Keys.pk.S").(string))
			}
		}
		return pks
	}
	d := c.ok("streams", "DescribeStream", map[string]any{"StreamArn": arn})
	if s := getPath(d, "StreamDescription.StreamStatus"); s != "DISABLED" || getPath(d, "StreamDescription.TableName") != "dropped" {
		t.Fatalf("DescribeStream after DeleteTable: %v", d)
	}
	if pks := read(arn); fmt.Sprint(pks) != "[a]" {
		t.Fatalf("records after DeleteTable: %v", pks)
	}
	// Recreated under the same name: both streams, the new one first.
	clk.Advance(time.Hour)
	arn2 := c.createTable("dropped", "NEW_IMAGE")
	c.put("dropped", "b", nil)
	var labels []string
	for _, x := range c.ok("streams", "ListStreams", map[string]any{"TableName": "dropped"})["Streams"].([]any) {
		labels = append(labels, getPath(x, "StreamArn").(string))
	}
	if fmt.Sprint(labels) != fmt.Sprint([]string{arn2, arn}) {
		t.Fatalf("ListStreams: %v, want %v", labels, []string{arn2, arn})
	}
	// The cell-wide listing shows live tables' streams only.
	if l := c.ok("streams", "ListStreams", map[string]any{})["Streams"].([]any); len(l) != 1 || getPath(l[0], "StreamArn") != arn2 {
		t.Fatalf("ListStreams of the cell: %v", l)
	}
	// A start stream of a dropped table (dropped between two pages): the
	// listing goes on with older streams, then with the next tables.
	arn3 := c.createTable("dropped2", "NEW_IMAGE")
	if l := c.ok("streams", "ListStreams", map[string]any{"ExclusiveStartStreamArn": arn})["Streams"].([]any); len(l) != 1 || getPath(l[0], "StreamArn") != arn3 {
		t.Fatalf("ListStreams after a dropped table's stream: %v", l)
	}
	if pks := read(arn); fmt.Sprint(pks) != "[a]" {
		t.Fatalf("old stream after the table was recreated: %v", pks)
	}
	if d := c.ok("streams", "DescribeStream", map[string]any{"StreamArn": arn2}); getPath(d, "StreamDescription.StreamStatus") != "ENABLED" {
		t.Fatalf("new stream: %v", d)
	}

	h, ok := e.reg.Lookup(streams.KindPurge)
	if !ok {
		t.Fatal("purge job not registered")
	}
	purge := func() {
		if _, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (struct{}, error) {
			_, err := h.Step(ctx, tr, &jobsTask)
			return struct{}{}, err
		}); err != nil {
			t.Fatal(err)
		}
	}
	dir, err := e.db.Dir(ctx, "streams")
	if err != nil {
		t.Fatal(err)
	}
	count := func(b, en fdb.Key) int {
		n, err := fdbx.Read(ctx, e.db, func(tr fdb.ReadTransaction) (int, error) {
			kvs, err := fdbx.ReadAll(tr, b, en)
			return len(kvs), err
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	rr, err := fdb.PrefixRange(st.Records)
	if err != nil {
		t.Fatal(err)
	}
	rb, re := rr.Begin.FDBKey(), rr.End.FDBKey()
	bb, be := dir.Sub("b", tb.ID).FDBRangeKeys()
	purge() // within the retention: kept
	if count(rb, re) == 0 || count(bb.FDBKey(), be.FDBKey()) == 0 {
		t.Fatal("records or boundaries of the dropped table cleared within the retention")
	}
	clk.Advance(24 * time.Hour)
	purge()
	if n := count(rb, re); n != 0 {
		t.Fatalf("%d records of the dropped table left after the retention", n)
	}
	if n := count(bb.FDBKey(), be.FDBKey()); n != 0 {
		t.Fatalf("%d boundaries left after the retention", n)
	}
	c.fails("streams", "DescribeStream", map[string]any{"StreamArn": arn}, "ResourceNotFoundException", "Requested resource not found: Stream: "+arn+" not found")
	if l := c.ok("streams", "ListStreams", map[string]any{"TableName": "dropped"})["Streams"].([]any); len(l) != 1 {
		t.Fatalf("ListStreams after the retention: %v", l)
	}
	if pks := read2(c, arn2); fmt.Sprint(pks) != "[b]" {
		t.Fatalf("live stream after the purge: %v", pks)
	}
}

// read2 reads the records of an open stream.
func read2(c client, arn string) []string {
	var pks []string
	for _, sh := range c.shards(arn, 100) {
		recs, _ := c.readShard(arn, sh.ID, 100)
		for _, r := range recs {
			pks = append(pks, getPath(r, "dynamodb.Keys.pk.S").(string))
		}
	}
	return pks
}

var jobsTask = jobs.Task{State: json.RawMessage(`{"orphans":true}`)}
