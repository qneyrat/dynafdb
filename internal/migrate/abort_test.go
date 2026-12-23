package migrate_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

var errStop = errors.New("test: stop the supervisor here")

// stopAt is a Config.Hook that, once armed for a table and a point, runs
// fn there and stops the supervisor's step (as a crash would).
type stopAt struct {
	mu    sync.Mutex
	table string
	point string
	fn    func(r *migrate.Record)
	fired atomic.Bool
}

func (s *stopAt) arm(table, point string, fn func(r *migrate.Record)) {
	s.mu.Lock()
	s.table, s.point, s.fn = table, point, fn
	s.fired.Store(false)
	s.mu.Unlock()
}

func (s *stopAt) hook(point string, r *migrate.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.Table != s.table || point != s.point || s.fired.Load() {
		return nil
	}
	s.fired.Store(true)
	if s.fn != nil {
		s.fn(r)
	}
	return errStop
}

func (e *env) wait(t testing.TB, table string) *migrate.Record {
	t.Helper()
	var r *migrate.Record
	waitFor(t, "end of the move of "+table, 3*time.Minute, func() bool {
		var err error
		r, err = e.m.Status(context.Background(), table)
		return err == nil && r != nil && migrate.Terminal(r.State)
	})
	return r
}

func (e *env) prefixIn(t testing.TB, c *testCell, id string) bool {
	ok, err := fdbx.Read(context.Background(), c.db, func(tr fdb.ReadTransaction) (bool, error) { return c.srv.Catalog.PrefixExists(tr, id) })
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func sourceDesc(t testing.TB, c *testCell, name string) *catalog.Table {
	t.Helper()
	d, err := c.srv.Catalog.Get(context.Background(), name)
	if err != nil {
		t.Fatalf("descriptor of %s in %s: %v", name, c.name, err)
	}
	return d
}

// TestAbortAtEveryStep stops a move under load at each point and aborts
// it: the table stays in its cell with every acknowledged write, the
// target keeps nothing, and the table can then move. An abort asked once
// the target is published is refused: the move ends DONE.
func TestAbortAtEveryStep(t *testing.T) {
	stop := &stopAt{}
	e := newEnv(t, envOpts{mcfg: func(c *migrate.Config) { c.Hook = stop.hook }})
	ctx := context.Background()
	for i, point := range []string{migrate.PointStarted, migrate.PointCopied, migrate.PointRound, migrate.PointMoving, migrate.PointFenced, migrate.PointDrained, migrate.PointPublished} {
		t.Run(point, func(t *testing.T) {
			tb := fmt.Sprintf("mv_abort_%d", i)
			must(t, e.url, "CreateTable", tableBody(tb))
			for j := 0; j < 300; j++ {
				must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": map[string]any{"pk": S(fmt.Sprintf("pre%d", j%20)), "sk": N(j), "g": S("g1"), "v": N(j)}})
			}
			id := must(t, e.url, "DescribeTable", map[string]any{"TableName": tb})["Table"].(map[string]any)["TableId"].(string)
			l := newLoad(e.url, tb, 2)
			l.start()
			stop.arm(tb, point, func(r *migrate.Record) {
				if _, err := e.m.Abort(ctx, r.Table); err != nil {
					t.Error(err)
				}
			})
			if _, err := e.m.Request(ctx, tb, "b"); err != nil {
				t.Fatal(err)
			}
			r := e.wait(t, tb)
			time.Sleep(200 * time.Millisecond)
			l.finish()
			if !stop.fired.Load() {
				t.Fatalf("point %s never reached (%s %q)", point, r.State, r.Error)
			}
			if len(l.errs) != 0 {
				t.Errorf("client errors: %v", l.errs)
			}
			l.verify(t)
			checkGSI(t, e.url, tb)
			if point == migrate.PointPublished {
				if r.State != migrate.StateDone || r.Error == "" {
					t.Fatalf("abort after publish: %s %q, want DONE with the refusal", r.State, r.Error)
				}
				if c := cellOf(t, e.dir, tb).Cell; c != "b" {
					t.Fatalf("table in %s after a refused abort", c)
				}
				return
			}
			if r.State != migrate.StateAborted {
				t.Fatalf("state %s %q, want ABORTED", r.State, r.Error)
			}
			en := cellOf(t, e.dir, tb)
			if en.Cell != "a" || en.State != placement.StateBound {
				t.Fatalf("directory after the abort: %+v", en)
			}
			if e.prefixIn(t, e.b, id) {
				t.Error("the target kept the copy")
			}
			d := sourceDesc(t, e.a, tb)
			if d.Ext[migrate.ExtName] != nil {
				t.Error("the source still carries the move")
			}
			var bx backup.Ext
			if _, err := d.GetExt(backup.ExtName, &bx); err != nil || len(bx.Moves) != 0 {
				t.Errorf("journal still on for the move: %+v %v", bx, err)
			}
			// The table moves afterwards.
			stop.arm("", "", nil)
			e.migrateNow(t, tb, "b")
			l.verify(t)
			if e.prefixIn(t, e.b, id) != true {
				t.Error("no copy in the target after the second move")
			}
		})
	}
}

// TestCrashResume: the target's job runner dies in the middle of the
// copy, then the supervisor dies after the fence; a new runner and a new
// supervisor (another process) finish the move, under load, with nothing
// lost or applied twice.
func TestCrashResume(t *testing.T) {
	stop := &stopAt{}
	e := newEnv(t, envOpts{noRun: true, mcfg: func(c *migrate.Config) { c.Hook = stop.hook; c.StepItems = 20; c.Owner = "first" }})
	ctx := context.Background()
	const tb = "mv_crash"
	must(t, e.url, "CreateTable", tableBody(tb))
	for j := 0; j < 1500; j++ {
		must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": map[string]any{"pk": S(fmt.Sprintf("pre%d", j%40)), "sk": N(j), "g": S(fmt.Sprintf("g%d", j%7)), "v": N(j)}})
	}
	l := newLoad(e.url, tb, 3)
	l.start()
	// The first supervisor stops right after the fence (requests wait)
	// and stays there until it dies: a hook that only returned errStop
	// would let its next tick (Poll later) drive the move on, drain and
	// publish before cancel.
	rctx, cancel := context.WithCancel(ctx)
	stop.arm(tb, migrate.PointFenced, func(*migrate.Record) { <-rctx.Done() })
	done := make(chan struct{})
	go func() { defer close(done); _ = e.m.Run(rctx) }()
	if _, err := e.m.Request(ctx, tb, "b"); err != nil {
		t.Fatal(err)
	}
	// Kill the target's runner during the copy, start another.
	waitFor(t, "copy started", time.Minute, func() bool {
		r, _ := e.m.Status(ctx, tb)
		return r != nil && r.State == migrate.StateCopying
	})
	time.Sleep(150 * time.Millisecond)
	e.b.stop()
	if r, _ := e.m.Status(ctx, tb); r != nil && r.CopyJob != "" {
		ts, err := e.b.queue.Tasks(ctx, r.CopyJob)
		if err != nil {
			t.Fatal(err)
		}
		left := 0
		for _, x := range ts {
			if !x.Done {
				left++
			}
		}
		t.Logf("runner killed with %d of %d copy tasks left", left, len(ts))
	}
	time.Sleep(500 * time.Millisecond)
	e.b.start(t)
	waitFor(t, "fence", 2*time.Minute, func() bool { return stop.fired.Load() })
	cancel()
	<-done
	r, _ := e.m.Status(ctx, tb)
	if r.State != migrate.StateFencing || r.Owner != "first" {
		t.Fatalf("after the first supervisor: %s owner %s", r.State, r.Owner)
	}
	// Another process takes over once the lease expires.
	m2, err := migrate.New(ctx, migrate.Config{Router: e.router, Logger: quiet, Owner: "second",
		Cells: []migrate.Cell{{Name: "a", Server: e.a.srv, Queue: e.a.queue, Registry: e.a.reg}, {Name: "b", Server: e.b.srv, Queue: e.b.queue, Registry: e.b.reg}},
		Lease: 3 * time.Second, Poll: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	r, err = m2.Wait(ctx, tb, r.ID)
	if err != nil || r.State != migrate.StateDone {
		t.Fatalf("second supervisor: %v %+v", err, r)
	}
	took := time.Since(t0)
	l.finish()
	t.Logf("taken over and finished in %v (lease 3 s); client errors %v, max latency %v", took, l.errs, pct(l.lat, 1))
	// Writes that waited longer than the retry budget during the takeover
	// got 503 (retryable): their outcome is unknown, not lost.
	l.verify(t)
	checkGSI(t, e.url, tb)
	if c := must(t, e.url, "Scan", map[string]any{"TableName": tb, "Select": "COUNT", "ConsistentRead": true})["Count"].(float64); int(c) < 1500-0 {
		t.Errorf("items after the move: %v", c)
	}
}

// TestRoundTrip moves a table to b and back to a (the remnant left in a
// is reclaimed), twice, and reads the whole stream lineage.
func TestRoundTrip(t *testing.T) {
	e := newEnv(t, envOpts{})
	const tb = "mv_trip"
	must(t, e.url, "CreateTable", tableBody(tb))
	l := newLoad(e.url, tb, 2)
	l.start()
	sarn := must(t, e.url, "DescribeTable", map[string]any{"TableName": tb})["Table"].(map[string]any)["LatestStreamArn"].(string)
	for i, to := range []string{"b", "a", "b", "a"} {
		time.Sleep(300 * time.Millisecond)
		r := e.migrateNow(t, tb, to)
		t.Logf("move %d to %s: fence %d ms, rounds %d", i, to, r.FenceMs, len(r.Rounds))
	}
	time.Sleep(300 * time.Millisecond)
	l.finish()
	if len(l.errs) != 0 {
		t.Errorf("client errors: %v", l.errs)
	}
	l.verify(t)
	checkGSI(t, e.url, tb)
	sr := newStreamReader(e.url, sarn)
	for sr.pass(t) > 0 {
	}
	for id, n := range sr.events {
		if n != 1 {
			t.Errorf("event %s read %d times", id, n)
		}
	}
	for w := 0; w < l.writers; w++ {
		vals := sr.byItem[fmt.Sprintf("c%d/0", w)]
		if len(vals) != l.cond[w]+1 {
			t.Errorf("stream of c%d: %d changes, want %d", w, len(vals), l.cond[w]+1)
		}
		for i, v := range vals {
			if v != fmt.Sprint(i) {
				t.Errorf("stream of c%d: change %d is %s", w, i, v)
				break
			}
		}
	}
	// Sequence numbers grow along the lineage: each generation starts
	// after its parent ends.
	sh := shards(t, e.url, sarn)
	byID := map[string]map[string]any{}
	for _, s := range sh {
		byID[s["ShardId"].(string)] = s
	}
	for _, s := range sh {
		p, ok := s["ParentShardId"].(string)
		if !ok || byID[p] == nil {
			continue
		}
		pe := seqInt(byID[p]["SequenceNumberRange"].(map[string]any)["EndingSequenceNumber"].(string))
		cs := seqInt(s["SequenceNumberRange"].(map[string]any)["StartingSequenceNumber"].(string))
		if cs.Cmp(pe) <= 0 {
			t.Errorf("shard %s starts at %s, its parent ends at %s", s["ShardId"], cs, pe)
		}
	}
	t.Logf("%d shards after 4 moves, %d events", len(sh), len(sr.events))

	// Resuming by sequence number (a checkpointing consumer), on every
	// shard, copied or not: AT returns the record, AFTER the next one;
	// LATEST on a closed shard returns nothing.
	resumed := 0
	for _, s := range sh {
		id := s["ShardId"].(string)
		recs := readShard(t, e.url, sarn, id)
		_, closed := s["SequenceNumberRange"].(map[string]any)["EndingSequenceNumber"]
		if closed {
			it := must(t, e.url, "GetShardIterator", map[string]any{"StreamArn": sarn, "ShardId": id, "ShardIteratorType": "LATEST"})["ShardIterator"]
			if r := must(t, e.url, "GetRecords", map[string]any{"ShardIterator": it}); len(r["Records"].([]any)) != 0 {
				t.Errorf("LATEST on closed shard %s: %d records", id, len(r["Records"].([]any)))
			}
		}
		if len(recs) < 2 {
			continue
		}
		mid := len(recs) / 2
		seq := recs[mid]["dynamodb"].(map[string]any)["SequenceNumber"].(string)
		for _, typ := range []string{"AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"} {
			it := must(t, e.url, "GetShardIterator", map[string]any{"StreamArn": sarn, "ShardId": id, "ShardIteratorType": typ, "SequenceNumber": seq})["ShardIterator"]
			r := must(t, e.url, "GetRecords", map[string]any{"ShardIterator": it, "Limit": 1})
			got := r["Records"].([]any)
			want := recs[mid]
			if typ == "AFTER_SEQUENCE_NUMBER" {
				want = recs[mid+1]
			}
			if len(got) != 1 || got[0].(map[string]any)["eventID"] != want["eventID"] {
				t.Errorf("%s %s on %s: %v, want event %v", typ, seq, id, got, want["eventID"])
			}
		}
		resumed++
	}
	if resumed == 0 {
		t.Error("no shard to resume on")
	}
}

// TestUnknownResultAcrossMove: a write commits in the source but its
// client sees commit_unknown_result; the move happens before the retry.
// The retry finds the write's marker in the source (kept for the grace
// period) and answers it, the journal carried the write to the target:
// the ADD is applied once.
func TestUnknownResultAcrossMove(t *testing.T) {
	e := newEnv(t, envOpts{})
	ctx := context.Background()
	const tb = "mv_unknown"
	must(t, e.url, "CreateTable", tableBody(tb))
	must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": map[string]any{"pk": S("x"), "sk": N(0), "c": N(0)}})
	type mark struct{}
	var moved atomic.Bool
	var moveErr error
	e.a.db.SetObserver(fdbx.ObserverFunc(func(c context.Context, ev fdbx.Event) {
		if c.Value(mark{}) == nil || ev.Kind != fdbx.EventRetry || ev.Code != 1021 || moved.Swap(true) {
			return
		}
		// Between the unknown commit and the retry: the whole move.
		mctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		r, err := e.m.Migrate(mctx, tb, "b")
		if err == nil && r.State != migrate.StateDone {
			err = fmt.Errorf("move %s %q", r.State, r.Error)
		}
		moveErr = err
	}))
	defer e.a.db.SetObserver(nil)
	var in api.UpdateItemInput
	if err := protocol.Unmarshal([]byte(`{"TableName":"mv_unknown","Key":{"pk":{"S":"x"},"sk":{"N":"0"}},"UpdateExpression":"ADD c :one","ExpressionAttributeValues":{":one":{"N":"1"}},"ReturnValues":"UPDATED_NEW"}`), &in); err != nil {
		t.Fatal(err)
	}
	// The fault takes the next commit of the cell's database: another
	// transaction (a background job) may take it first; then the write
	// commits plainly and we try again.
	var out *api.UpdateItemOutput
	var err error
	writes := 0
	for !moved.Load() && writes < 20 {
		f := &fdbx.Faults{}
		f.UnknownNext(1)
		e.a.db.SetFaults(f)
		out, err = e.a.srv.Engine.UpdateItem(context.WithValue(ctx, mark{}, true), &in)
		e.a.db.SetFaults(nil)
		if err != nil {
			t.Fatalf("write after the unknown result: %v", err)
		}
		writes++
	}
	if !moved.Load() {
		t.Fatal("the fault never fired on the write")
	}
	if moveErr != nil {
		t.Fatal(moveErr)
	}
	want := fmt.Sprint(writes)
	if got := out.Attributes["c"].N; got != want {
		t.Errorf("answer: c = %s, want %s", got, want)
	}
	g := must(t, e.url, "GetItem", map[string]any{"TableName": tb, "Key": map[string]any{"pk": S("x"), "sk": N(0)}, "ConsistentRead": true})
	if c := g["Item"].(map[string]any)["c"].(map[string]any)["N"]; c != want {
		t.Errorf("counter in the target: %v, want %s (one per write)", c, want)
	}
	if c := cellOf(t, e.dir, tb).Cell; c != "b" {
		t.Errorf("table in %s", c)
	}
}

// TestRefusals: what a move does not do, with its message.
func TestRefusals(t *testing.T) {
	stop := &stopAt{}
	e := newEnv(t, envOpts{mcfg: func(c *migrate.Config) { c.Hook = stop.hook }})
	ctx := context.Background()
	end := func(tb, to string) *migrate.Record {
		t.Helper()
		r, err := e.m.Request(ctx, tb, to)
		if err != nil {
			t.Fatalf("request %s: %v", tb, err)
		}
		return e.wait(t, r.Table)
	}
	if _, err := e.m.Request(ctx, "nope", "c"); err == nil {
		t.Error("unknown cell accepted")
	}
	if r := end("nope", "b"); r.State != migrate.StateFailed || r.Error != migrate.MsgNotFound {
		t.Errorf("missing table: %s %q", r.State, r.Error)
	}
	must(t, e.url, "CreateTable", tableBody("mv_ref"))
	if r := end("mv_ref", "a"); r.State != migrate.StateFailed || r.Error != fmt.Sprintf(migrate.MsgSameCell, "a") {
		t.Errorf("same cell: %s %q", r.State, r.Error)
	}
	// A schema change during the move: refused at the fence, rolled back.
	for j := 0; j < 50; j++ {
		must(t, e.url, "PutItem", map[string]any{"TableName": "mv_ref", "Item": map[string]any{"pk": S("p"), "sk": N(j), "h": S("x")}})
	}
	stop.arm("mv_ref", migrate.PointRound, func(r *migrate.Record) {
		must(t, e.url, "UpdateTable", map[string]any{"TableName": "mv_ref", "AttributeDefinitions": []any{map[string]any{"AttributeName": "h", "AttributeType": "S"}},
			"GlobalSecondaryIndexUpdates": []any{map[string]any{"Create": map[string]any{"IndexName": "byH",
				"KeySchema": []any{map[string]any{"AttributeName": "h", "KeyType": "HASH"}}, "Projection": map[string]any{"ProjectionType": "KEYS_ONLY"}}}}})
	})
	r := end("mv_ref", "b")
	if r.State != migrate.StateFailed || (r.Error != migrate.MsgSchemaChanged && r.Error != "index byH is CREATING" && r.Error != "index byH is being backfilled") {
		t.Errorf("schema change: %s %q", r.State, r.Error)
	}
	if c := cellOf(t, e.dir, "mv_ref").Cell; c != "a" {
		t.Errorf("table in %s after the refusal", c)
	}
	if n := must(t, e.url, "Scan", map[string]any{"TableName": "mv_ref", "Select": "COUNT"})["Count"].(float64); n != 50 {
		t.Errorf("items after the refusal: %v", n)
	}
	waitFor(t, "GSI byH active", time.Minute, func() bool {
		d := must(t, e.url, "DescribeTable", map[string]any{"TableName": "mv_ref"})["Table"].(map[string]any)
		for _, g := range d["GlobalSecondaryIndexes"].([]any) {
			if g := g.(map[string]any); g["IndexName"] == "byH" {
				return g["IndexStatus"] == "ACTIVE" && g["Backfilling"] != true
			}
		}
		return false
	})
	// A backup being created (the cell's runner is stopped: it stays
	// CREATING).
	e.a.stop()
	must(t, e.url, "CreateBackup", map[string]any{"TableName": "mv_ref", "BackupName": "bk1"})
	if r := end("mv_ref", "b"); r.State != migrate.StateFailed || r.Error != "an on-demand backup of the table is being created" {
		t.Errorf("backup in progress: %s %q", r.State, r.Error)
	}
	e.a.start(t)
	// A restore in progress (CREATING target).
	waitFor(t, "backup", time.Minute, func() bool {
		l := must(t, e.url, "ListBackups", map[string]any{"TableName": "mv_ref"})["BackupSummaries"].([]any)
		return len(l) == 1 && l[0].(map[string]any)["BackupStatus"] == "AVAILABLE"
	})
	barn := must(t, e.url, "ListBackups", map[string]any{"TableName": "mv_ref"})["BackupSummaries"].([]any)[0].(map[string]any)["BackupArn"]
	e.a.stop()
	must(t, e.url, "RestoreTableFromBackup", map[string]any{"BackupArn": barn, "TargetTableName": "mv_ref_r"})
	if r := end("mv_ref_r", "b"); r.State != migrate.StateFailed || r.Error != "the table is CREATING, not ACTIVE" {
		t.Errorf("restore in progress: %s %q", r.State, r.Error)
	}
	e.a.start(t)
	// A move of a table already moving.
	stop.arm("mv_ref", migrate.PointCopied, func(r *migrate.Record) {
		if _, err := e.m.Request(ctx, "mv_ref", "b"); !errors.Is(err, migrate.ErrBusy) {
			t.Errorf("second request during a move: %v", err)
		}
	})
	if r := end("mv_ref", "b"); r.State != migrate.StateDone {
		t.Errorf("move after the refusals: %s %q", r.State, r.Error)
	}
}
