package migrate_test

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/migrate"
)

// load is a set of writers on one table through the router. Each writer
// owns its keys, so the expected final state is known exactly from the
// acknowledged writes:
//
//   - puts of (w<i>, n) items (and deletes of some of them);
//   - a counter c<i> updated under the condition that it holds the value
//     the writer last saw (read-modify-write);
//   - a counter a<i> incremented with ADD (not idempotent: D11 markers).
type load struct {
	url, table string
	writers    int

	stop    atomic.Bool
	wg      sync.WaitGroup
	mu      sync.Mutex
	present map[string]int // acknowledged put, value
	deleted map[string]bool
	unknown map[string]bool // put or delete whose outcome is unknown
	cond    []int           // value of c<i>
	adds    []int           // acknowledged ADDs of a<i>
	addsUnk []int           // ADDs with unknown outcome
	errs    map[string]int
	lat     []time.Duration
	ops     atomic.Int64
}

func newLoad(url, table string, writers int) *load {
	return &load{url: url, table: table, writers: writers, present: map[string]int{}, deleted: map[string]bool{}, unknown: map[string]bool{},
		cond: make([]int, writers), adds: make([]int, writers), addsUnk: make([]int, writers), errs: map[string]int{}}
}

func (l *load) req(op string, body map[string]any) (int, map[string]any) {
	t0 := time.Now()
	st, m, err := tryCall(l.url, op, body)
	d := time.Since(t0)
	l.mu.Lock()
	l.lat = append(l.lat, d)
	if err != nil {
		l.errs["transport: "+err.Error()]++
		st = 0
	} else if st != 200 {
		l.errs[op+" "+strconv.Itoa(st)+" "+errName(m)]++
	}
	l.mu.Unlock()
	l.ops.Add(1)
	return st, m
}

func (l *load) start() {
	for w := 0; w < l.writers; w++ {
		l.wg.Add(1)
		go func(w int) {
			defer l.wg.Done()
			l.req("PutItem", map[string]any{"TableName": l.table, "Item": map[string]any{"pk": S(fmt.Sprintf("c%d", w)), "sk": N(0), "c": N(0)}})
			for n := 1; !l.stop.Load(); n++ {
				k := fmt.Sprintf("w%d/%d", w, n)
				st, _ := l.req("PutItem", map[string]any{"TableName": l.table, "Item": map[string]any{"pk": S(fmt.Sprintf("w%d", w)), "sk": N(n), "g": S(fmt.Sprintf("g%d", n%7)), "v": N(n)}})
				l.mu.Lock()
				if st == 200 {
					l.present[k] = n
				} else {
					l.unknown[k] = true
				}
				l.mu.Unlock()
				if n%10 == 0 { // delete an earlier item
					dk := fmt.Sprintf("w%d/%d", w, n-5)
					st, _ := l.req("DeleteItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(fmt.Sprintf("w%d", w)), "sk": N(n - 5)}})
					l.mu.Lock()
					if st == 200 {
						delete(l.present, dk)
						l.deleted[dk] = true
					} else {
						l.unknown[dk] = true
					}
					l.mu.Unlock()
				}
				if n%3 == 0 { // conditional counter
					cur := l.cond[w]
					st, m := l.req("UpdateItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(fmt.Sprintf("c%d", w)), "sk": N(0)},
						"UpdateExpression": "SET c = :n", "ConditionExpression": "c = :cur",
						"ExpressionAttributeValues": map[string]any{":n": N(cur + 1), ":cur": N(cur)}})
					switch {
					case st == 200:
						l.cond[w] = cur + 1
					case errName(m) == "ConditionalCheckFailedException":
						l.mu.Lock()
						l.errs["conditional counter out of sync (a write applied twice or lost)"]++
						l.mu.Unlock()
						return
					default: // unknown outcome: read it back
						g, _ := l.req("GetItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(fmt.Sprintf("c%d", w)), "sk": N(0)}, "ConsistentRead": true})
						_ = g
						return
					}
				}
				if n%4 == 0 { // ADD counter
					st, _ := l.req("UpdateItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(fmt.Sprintf("a%d", w)), "sk": N(0)},
						"UpdateExpression": "ADD c :one", "ExpressionAttributeValues": map[string]any{":one": N(1)}})
					l.mu.Lock()
					if st == 200 {
						l.adds[w]++
					} else {
						l.addsUnk[w]++
					}
					l.mu.Unlock()
				}
			}
		}(w)
	}
}

func (l *load) finish() {
	l.stop.Store(true)
	l.wg.Wait()
}

// verify checks the table against the acknowledged writes: every
// acknowledged put is there with its value, every acknowledged delete is
// gone, the counters are exact.
func (l *load) verify(t testing.TB) {
	t.Helper()
	// Every acknowledged write is there, every acknowledged delete gone.
	for k, v := range l.present {
		var w, n int
		fmt.Sscanf(k, "w%d/%d", &w, &n)
		g := must(t, l.url, "GetItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(fmt.Sprintf("w%d", w)), "sk": N(n)}, "ConsistentRead": true})
		it, _ := g["Item"].(map[string]any)
		if it == nil || it["v"].(map[string]any)["N"] != strconv.Itoa(v) {
			t.Errorf("acknowledged put %s: %v", k, g)
		}
	}
	for k := range l.deleted {
		var w, n int
		fmt.Sscanf(k, "w%d/%d", &w, &n)
		if l.unknown[k] {
			continue
		}
		g := must(t, l.url, "GetItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(fmt.Sprintf("w%d", w)), "sk": N(n)}, "ConsistentRead": true})
		if g["Item"] != nil {
			t.Errorf("acknowledged delete %s: still there", k)
		}
	}
	// Counters: exact.
	for w := 0; w < l.writers; w++ {
		for _, c := range []struct {
			pk       string
			min, max int
		}{{fmt.Sprintf("c%d", w), l.cond[w], l.cond[w]}, {fmt.Sprintf("a%d", w), l.adds[w], l.adds[w] + l.addsUnk[w]}} {
			g := must(t, l.url, "GetItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(c.pk), "sk": N(0)}, "ConsistentRead": true})
			it, _ := g["Item"].(map[string]any)
			got := 0
			if it != nil {
				got, _ = strconv.Atoi(it["c"].(map[string]any)["N"].(string))
			}
			if got < c.min || got > c.max {
				t.Errorf("counter %s = %d, want [%d, %d]", c.pk, got, c.min, c.max)
			}
		}
	}
}

func pct(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[int(float64(len(s)-1)*p)]
}

// streamReader reads a stream the way KCL does while it changes: a shard
// is read once its parent was read to its end; an open shard is polled.
// It keeps the iterators it holds across a move (they were signed by the
// source cell).
type streamReader struct {
	url, arn string
	mu       sync.Mutex
	done     map[string]bool
	iters    map[string]any
	byItem   map[string][]string // item key -> NewImage c or v values, in read order
	events   map[string]int      // eventID -> times seen
	foreign  atomic.Int64        // GetRecords with an iterator obtained before the move
	moved    atomic.Bool
	before   map[string]bool // iterators obtained before the move
}

func newStreamReader(url, arn string) *streamReader {
	return &streamReader{url: url, arn: arn, done: map[string]bool{}, iters: map[string]any{}, byItem: map[string][]string{}, events: map[string]int{}, before: map[string]bool{}}
}

// pass reads what is available; it reports how many records it read.
func (s *streamReader) pass(t testing.TB) int {
	st, d, err := tryCall(s.url, "DescribeStream", map[string]any{"StreamArn": s.arn})
	if err != nil || st != 200 {
		return 0
	}
	n := 0
	for _, x := range d["StreamDescription"].(map[string]any)["Shards"].([]any) {
		sh := x.(map[string]any)
		id := sh["ShardId"].(string)
		if s.done[id] {
			continue
		}
		if p, ok := sh["ParentShardId"].(string); ok && !s.done[p] {
			if _, known := s.iters[p]; known || s.parentListed(d, p) {
				continue // read the parent first
			}
		}
		it, ok := s.iters[id]
		if !ok {
			st, r, err := tryCall(s.url, "GetShardIterator", map[string]any{"StreamArn": s.arn, "ShardId": id, "ShardIteratorType": "TRIM_HORIZON"})
			if err != nil || st != 200 {
				continue
			}
			it = r["ShardIterator"]
			s.iters[id] = it
			s.before[id] = !s.moved.Load()
		}
		for it != nil {
			st, r, err := tryCall(s.url, "GetRecords", map[string]any{"ShardIterator": it})
			if err != nil || st != 200 {
				t.Errorf("GetRecords on %s: %d %v %v", id, st, r, err)
				return n
			}
			if s.before[id] && s.moved.Load() {
				s.foreign.Add(1)
			}
			recs := r["Records"].([]any)
			for _, y := range recs {
				rec := y.(map[string]any)
				s.events[rec["eventID"].(string)]++
				db := rec["dynamodb"].(map[string]any)
				k := db["Keys"].(map[string]any)
				key := k["pk"].(map[string]any)["S"].(string) + "/" + k["sk"].(map[string]any)["N"].(string)
				val := "-"
				if ni, ok := db["NewImage"].(map[string]any); ok {
					if c, ok := ni["c"].(map[string]any); ok {
						val = c["N"].(string)
					} else if v, ok := ni["v"].(map[string]any); ok {
						val = v["N"].(string)
					}
				}
				s.byItem[key] = append(s.byItem[key], val)
				n++
			}
			next, ok := r["NextShardIterator"]
			if !ok {
				s.done[id] = true
				delete(s.iters, id)
				it = nil
				break
			}
			s.iters[id] = next
			it = next
			if len(recs) == 0 {
				break
			}
		}
	}
	return n
}

func (s *streamReader) parentListed(d map[string]any, p string) bool {
	for _, x := range d["StreamDescription"].(map[string]any)["Shards"].([]any) {
		if x.(map[string]any)["ShardId"] == p {
			return true
		}
	}
	return false
}

func TestMoveUnderLoad(t *testing.T) {
	ctx := context.Background()
	var (
		fenceVS  keys.Versionstamp
		tableID  string
		srcAfter int = -1
	)
	var e *env
	e = newEnv(t, envOpts{mcfg: func(c *migrate.Config) {
		c.Hook = func(point string, r *migrate.Record) error {
			if point != migrate.PointPublished {
				return nil
			}
			// No change reached the source after its fence: every journal
			// record of the source is older than the fence.
			vs, ok, err := e.m.FenceOf(ctx, r.From, r.TableID)
			if err != nil || !ok {
				t.Errorf("fence versionstamp: %v %v", ok, err)
				return nil
			}
			fenceVS, tableID = vs, r.TableID
			srcAfter = countJournalFrom(t, e.a.srv.Backup(), e.a.db, r.TableID, vs)
			return nil
		}
	}})
	const tb = "mv_load"
	must(t, e.url, "CreateTable", tableBody(tb))
	for i := 0; i < 2000; i++ {
		must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": map[string]any{"pk": S(fmt.Sprintf("pre%d", i%50)), "sk": N(i), "g": S(fmt.Sprintf("g%d", i%7)), "v": N(i)}})
	}
	sarn := must(t, e.url, "DescribeTable", map[string]any{"TableName": tb})["Table"].(map[string]any)["LatestStreamArn"].(string)
	sr := newStreamReader(e.url, sarn)
	stopReader := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stopReader:
				return
			default:
			}
			sr.pass(t)
			time.Sleep(20 * time.Millisecond)
		}
	}()

	l := newLoad(e.url, tb, 6)
	l.start()
	time.Sleep(time.Second)
	t0 := time.Now()
	before := l.ops.Load()
	r := e.migrateNow(t, tb, "b")
	sr.moved.Store(true)
	moveDur := time.Since(t0)
	time.Sleep(time.Second) // writes on the target
	l.finish()
	close(stopReader)
	<-readerDone
	for sr.pass(t) > 0 {
	}
	t.Logf("move under load: %v, %d ops during it, items %d rounds %v drained %d fence %d ms", moveDur, l.ops.Load()-before, r.Items, r.Rounds, r.Drained, r.FenceMs)
	t.Logf("latency p50 %v p99 %v max %v over %d requests; errors %v", pct(l.lat, .5), pct(l.lat, .99), pct(l.lat, 1), len(l.lat), l.errs)
	if len(l.errs) != 0 {
		t.Errorf("client errors during the move: %v", l.errs)
	}
	if srcAfter != 0 {
		t.Errorf("source journal records after the fence: %d (fence %x, table %s)", srcAfter, fenceVS, tableID)
	}

	l.verify(t)
	// GSI = table.
	checkGSI(t, e.url, tb)
	// The stream: every change once, in order per item.
	for id, n := range sr.events {
		if n != 1 {
			t.Errorf("event %s read %d times", id, n)
		}
	}
	for w := 0; w < l.writers; w++ {
		for _, pk := range []string{fmt.Sprintf("c%d", w), fmt.Sprintf("a%d", w)} {
			vals := sr.byItem[pk+"/0"]
			for i, v := range vals {
				if v != strconv.Itoa(i) && !(pk[0] == 'a' && v == strconv.Itoa(i+1)) {
					t.Errorf("stream of %s: %v (change %d is %s)", pk, vals, i, v)
					break
				}
			}
		}
	}
	for k, v := range l.present {
		var w, n int
		fmt.Sscanf(k, "w%d/%d", &w, &n)
		vals := sr.byItem[fmt.Sprintf("w%d/%d", w, n)]
		if len(vals) != 1 || vals[0] != strconv.Itoa(v) {
			t.Errorf("stream of %s: %v", k, vals)
		}
	}
	t.Logf("stream: %d events, %d items, %d reads with iterators from before the move", len(sr.events), len(sr.byItem), sr.foreign.Load())
}

// countJournalFrom counts the journal records of a table at or after vs.
func countJournalFrom(t testing.TB, bs *backup.Service, db *fdbx.DB, tableID string, vs keys.Versionstamp) int {
	var max keys.Versionstamp
	for i := range max {
		max[i] = 0xFF
	}
	max[9] = 0xFE // all 0xFF is the incomplete versionstamp
	n := 0
	for shard := 0; shard < backup.LogShards; shard++ {
		begin := bs.JournalKey(tableID, shard, vs)
		for {
			type page struct {
				n    int
				next []byte
				more bool
			}
			p, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) (page, error) {
				ch, next, more, err := bs.ReadJournal(tr, tableID, shard, begin, max, 1000, 0)
				return page{len(ch), next, more}, err
			})
			if err != nil {
				t.Fatal(err)
			}
			n += p.n
			if !p.more {
				break
			}
			begin = p.next
		}
	}
	return n
}

// checkGSI compares GSI byG with a scan of the table.
func checkGSI(t testing.TB, url, tb string) {
	t.Helper()
	want := map[string]bool{}
	var start any
	for {
		b := map[string]any{"TableName": tb, "ConsistentRead": true}
		if start != nil {
			b["ExclusiveStartKey"] = start
		}
		s := must(t, url, "Scan", b)
		for _, x := range s["Items"].([]any) {
			it := x.(map[string]any)
			if g, ok := it["g"].(map[string]any); ok {
				want[g["S"].(string)+"|"+it["pk"].(map[string]any)["S"].(string)+"|"+it["sk"].(map[string]any)["N"].(string)] = true
			}
		}
		if start = s["LastEvaluatedKey"]; start == nil {
			break
		}
	}
	got := map[string]bool{}
	for g := 0; g < 7; g++ {
		var start any
		for {
			b := map[string]any{"TableName": tb, "IndexName": "byG", "KeyConditionExpression": "g = :g", "ExpressionAttributeValues": map[string]any{":g": S(fmt.Sprintf("g%d", g))}}
			if start != nil {
				b["ExclusiveStartKey"] = start
			}
			q := must(t, url, "Query", b)
			for _, x := range q["Items"].([]any) {
				it := x.(map[string]any)
				got[it["g"].(map[string]any)["S"].(string)+"|"+it["pk"].(map[string]any)["S"].(string)+"|"+it["sk"].(map[string]any)["N"].(string)] = true
			}
			if start = q["LastEvaluatedKey"]; start == nil {
				break
			}
		}
	}
	if len(got) != len(want) {
		t.Errorf("GSI: %d entries, table %d", len(got), len(want))
	}
	for k := range want {
		if !got[k] {
			t.Errorf("GSI misses %s", k)
			break
		}
	}
	for k := range got {
		if !want[k] {
			t.Errorf("GSI has %s, the table does not", k)
			break
		}
	}
}
