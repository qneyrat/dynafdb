package migrate_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// history records, per key, every write and read of a register test: each
// write stores a value no other write stores, so a value read names its
// write. Times are offsets from a common origin; an unacknowledged write
// ends at +Inf (its outcome is unknown, it may land at any time).
type history struct {
	t0     time.Time
	mu     sync.Mutex
	writes map[string]map[string]*hwrite // key -> value -> write
	reads  map[string][]hread
}

type hwrite struct {
	start, end float64
	acked      bool // answered 200, not in UnprocessedItems
	refused    bool // answered in UnprocessedItems: never applied
	who        string
}

type hread struct {
	start, end float64
	val        string // "" for no item
	who        string
}

func newHistory() *history {
	return &history{t0: time.Now(), writes: map[string]map[string]*hwrite{}, reads: map[string][]hread{}}
}

func (h *history) now() float64 { return float64(time.Since(h.t0)) }

// write records the outcome of a BatchWriteItem of vals (key -> value) on
// table tb sent at start: st and its body m. It returns the number of
// requests in UnprocessedItems.
func (h *history) write(who, tb string, vals map[string]string, start float64, st int, m map[string]any) int {
	end := h.now()
	refused := map[string]bool{}
	if st == 200 {
		u, _ := m["UnprocessedItems"].(map[string]any)
		l, _ := u[tb].([]any)
		for _, x := range l {
			it := x.(map[string]any)["PutRequest"].(map[string]any)["Item"].(map[string]any)
			refused[it["pk"].(map[string]any)["S"].(string)] = true
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, v := range vals {
		w := &hwrite{start: start, end: end, acked: st == 200 && !refused[k], refused: refused[k], who: who}
		if st != 200 {
			w.end = math.Inf(1)
		}
		if h.writes[k] == nil {
			h.writes[k] = map[string]*hwrite{}
		}
		h.writes[k][v] = w
	}
	return len(refused)
}

func (h *history) read(who, k, val string, start float64) {
	end := h.now()
	h.mu.Lock()
	h.reads[k] = append(h.reads[k], hread{start: start, end: end, val: val, who: who})
	h.mu.Unlock()
}

// check verifies every read against the writes (each value written once):
//   - a value read was written, and not by a request that answered it
//     unprocessed;
//   - no item is read missing after an acknowledged write of it ended;
//   - no read returns a value v once an acknowledged write of another
//     value started after v was in place (v read, or its write
//     acknowledged) and ended before the read started: v would have been
//     applied again, after a write that came later. This is what a
//     request replayed after it partly committed does; the final state
//     alone cannot show it, since the replayed request is still in flight
//     when it overwrites (its put may be linearized late).
func (h *history) check(t *testing.T) {
	t.Helper()
	bad := 0
	report := func(format string, args ...any) {
		if bad++; bad <= 10 {
			t.Errorf(format, args...)
		}
	}
	ms := func(x float64) string { return fmt.Sprintf("%.1fms", x/1e6) }
	for k, rs := range h.reads {
		ws := h.writes[k]
		seen := map[string]float64{} // value -> earliest time it was known in place
		for v, w := range ws {
			if w.acked {
				seen[v] = w.end
			}
		}
		for _, r := range rs {
			if s, ok := seen[r.val]; r.val != "" && (!ok || r.end < s) {
				seen[r.val] = r.end
			}
		}
		for _, r := range rs {
			if r.val == "" {
				for v, w := range ws {
					if w.acked && w.end < r.start {
						report("%s: read by %s at %s found no item after write %s (%s) was acknowledged at %s", k, r.who, ms(r.start), v, w.who, ms(w.end))
						break
					}
				}
				continue
			}
			w := ws[r.val]
			switch {
			case w == nil:
				report("%s: read by %s returned %s, never written", k, r.who, r.val)
				continue
			case w.refused:
				report("%s: read by %s returned %s, answered in UnprocessedItems (not applied) to %s", k, r.who, r.val, w.who)
				continue
			}
			for v2, w2 := range ws {
				if v2 != r.val && w2.acked && w2.start > seen[r.val] && w2.end < r.start {
					report("%s: read by %s at %s returned %s (in place at %s), overwritten since by acknowledged %s (%s, %s to %s): applied again", k, r.who, ms(r.start), r.val, ms(seen[r.val]), v2, w2.who, ms(w2.start), ms(w2.end))
					break
				}
			}
		}
	}
}

// TestMoveBatchesUnderLoad: BatchWriteItem of several transaction groups
// and several writers on shared keys while the table moves, with a batch
// held between its groups across the fence: its first group commits in
// the source, the fence follows, then its next group finds no table
// (review M7). Before the engine fix, the router replayed that whole
// batch in the target, applying its first group again over writes made
// since; now the groups not committed come back in UnprocessedItems.
//
// The writers: one sends batches of 24 of the 96 keys, of more than 2 MiB
// of items (several groups); three send small batches of 2 keys. Every
// write stores a value of its own; the history checks the reads (by the
// test around the publish, and after the load) against the acknowledged
// writes and UnprocessedItems.
//
// The scenario is pinned by hooks, not left to timing. When the move goes
// MOVING, the small writers pause (so that a large batch commits its
// first group soon: a small write on one of its keys conflicts with it)
// and the first large commit of a BatchWriteItem in the source is held
// (an observer of the source cell's DB, called inline after the commit);
// each small writer then sends one more batch, which meets the fence, and
// the fence releases the held batch. Once the directory names the target and the writers' requests
// ended, the test reads every key, writes every key, and only then lets a
// request with the held batch's ID run in the target (a Before hook of
// the target cell), if one comes; it reads every key again after it
// ended. The small writers' last batches change 6 keys at most, so the
// first group of the held batch (23 keys) leaves values that the first
// reads see: a replay of the held batch (counted; it must not come) would
// bring them back after the test's writes, which the history reports.
func TestMoveBatchesUnderLoad(t *testing.T) {
	const (
		tb    = "mv_batches"
		nkeys = 96     // shared by every writer
		nbig  = 24     // keys of a large batch
		pad   = 88_000 // 24 items of 88 KB: two groups (23 items, then 1)
	)
	// Phases of the writers.
	const (
		run     = iota
		bigOnly // MOVING: the small writers wait
		oneMore // a batch is held: each small writer sends one more batch
	)
	hist := newHistory()
	var (
		phase       atomic.Int32
		armed, held atomic.Bool
		heldID      atomic.Pointer[string]
		heldCh      = make(chan struct{}, 1) // a large commit is held
		releaseHeld = make(chan struct{})    // the fence committed
		replayed    atomic.Int64             // the held request reached the target
		releaseRepl = make(chan struct{})    // the test wrote every key after the publish
		inflight    atomic.Int64
		published   atomic.Bool
		settled     = make(chan struct{}) // the test's steps after the publish are done
		once        sync.Once
	)
	key := func(i int) string { return fmt.Sprintf("k%02d", i) }
	var e *env
	readAll := func(who string) { // also from other goroutines: no t.Fatal
		for i := 0; i < nkeys; i++ {
			k := key(i)
			start := hist.now()
			st, g, err := tryCall(e.url, "GetItem", map[string]any{"TableName": tb, "Key": map[string]any{"pk": S(k), "sk": N(0)}, "ConsistentRead": true, "ProjectionExpression": "v"})
			if err != nil || st != 200 {
				t.Errorf("read %s by %s: %d %v %v", k, who, st, g, err)
				continue
			}
			val := ""
			if it, ok := g["Item"].(map[string]any); ok {
				val = it["v"].(map[string]any)["S"].(string)
			}
			hist.read(who, k, val, start)
		}
	}
	waitFor := func(what string, d time.Duration, ok func() bool) bool {
		deadline := time.Now().Add(d)
		for !ok() {
			if time.Now().After(deadline) {
				t.Errorf("timed out waiting for %s", what)
				return false
			}
			time.Sleep(2 * time.Millisecond)
		}
		return true
	}
	// afterPublish runs once the target published: batches wait in the
	// router until the directory names the target, after the hook.
	afterPublish := func() {
		defer close(settled)
		defer phase.Store(run)
		if !waitFor("the directory to name the target", 20*time.Second, func() bool {
			d, err := e.dir.Get(context.Background(), tb)
			return err == nil && d != nil && d.Cell == "b" && d.State == placement.StateBound
		}) {
			close(releaseRepl)
			return
		}
		// The writers' requests end in the target, but the held batch if
		// the router replays it: stopped there.
		if waitFor("the writers' requests", 20*time.Second, func() bool {
			n := inflight.Load()
			return n == 0 || n == 1 && replayed.Load() > 0
		}) {
			readAll("test before")
			for i := 0; i < nkeys; i += 24 {
				vals := map[string]string{}
				for j := i; j < min(i+24, nkeys); j++ {
					vals[key(j)] = "test:" + key(j)
				}
				sendBatch(t, e.url, tb, "test", vals, 0, hist)
			}
		}
		close(releaseRepl)
		waitFor("the held batch", 20*time.Second, func() bool { return inflight.Load() == 0 })
		readAll("test after")
	}
	e = newEnv(t, envOpts{mcfg: func(c *migrate.Config) {
		c.Hook = func(point string, r *migrate.Record) error {
			switch point {
			case migrate.PointMoving:
				phase.Store(bigOnly)
				armed.Store(true)
				select {
				case <-heldCh:
				case <-time.After(15 * time.Second):
					t.Error("no BatchWriteItem group committed in the source while MOVING")
					phase.Store(run)
				}
			case migrate.PointFenced:
				once.Do(func() { close(releaseHeld) })
			case migrate.PointPublished:
				if published.Swap(true) {
					return nil
				}
				if !held.Load() {
					close(settled)
					return nil
				}
				go afterPublish()
			}
			return nil
		}
	}})
	must(t, e.url, "CreateTable", map[string]any{
		"TableName":            tb,
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "sk", "AttributeType": "N"}},
		"KeySchema":            []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}, map[string]any{"AttributeName": "sk", "KeyType": "RANGE"}},
		"BillingMode":          "PAY_PER_REQUEST",
	})
	e.a.db.SetObserver(fdbx.ObserverFunc(func(ctx context.Context, ev fdbx.Event) {
		if ev.Kind != fdbx.EventCommit || ev.Err != nil || ev.Bytes < 1<<20 || !armed.Load() {
			return
		}
		req, ok := protocol.RequestFromContext(ctx)
		if !ok || req.Operation != "BatchWriteItem" || !held.CompareAndSwap(false, true) {
			return
		}
		id := req.RequestID
		heldID.Store(&id)
		phase.Store(oneMore)
		heldCh <- struct{}{}
		select {
		case <-releaseHeld:
		case <-time.After(20 * time.Second):
		}
	}))
	t.Cleanup(func() { e.a.db.SetObserver(nil) })
	e.b.srv.Intercept(server.Interceptor{Name: "test-held-batch", Before: func(ctx context.Context, c *server.Call) (context.Context, error) {
		if id := heldID.Load(); id != nil && c.RequestID == *id {
			replayed.Add(1)
			select {
			case <-releaseRepl:
			case <-time.After(20 * time.Second):
			}
		}
		return nil, nil
	}})

	var stop atomic.Bool
	var wg sync.WaitGroup
	var batches, large atomic.Int64
	var heldAnswer atomic.Pointer[[2]int] // status, requests in UnprocessedItems
	writer := func(who string, seed int64, n, padBytes int, rest time.Duration) {
		defer wg.Done()
		rng := rand.New(rand.NewSource(seed))
		small := n*padBytes <= 2<<20
		sentOneMore := false
		for seq := 1; !stop.Load(); seq++ {
			for !stop.Load() {
				p := phase.Load()
				if p == run {
					sentOneMore = false
					break
				}
				if small && p == oneMore && !sentOneMore {
					sentOneMore = true
					break
				}
				if !small && p == bigOnly {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if stop.Load() {
				return
			}
			vals := map[string]string{}
			for _, i := range rng.Perm(nkeys)[:n] {
				vals[key(i)] = fmt.Sprintf("%s:%d", who, seq)
			}
			wasHeld := held.Load()
			inflight.Add(1)
			st, unprocessed := sendBatch(t, e.url, tb, who, vals, padBytes, hist)
			inflight.Add(-1)
			if !small && !wasHeld && held.Load() { // the held batch: only this writer sends large ones
				heldAnswer.Store(&[2]int{st, unprocessed})
			}
			batches.Add(1)
			if !small {
				large.Add(1)
			}
			time.Sleep(rest)
		}
	}
	wg.Add(4)
	go writer("big", 1, nbig, pad, 10*time.Millisecond)
	for i := 0; i < 3; i++ {
		go writer(fmt.Sprintf("small%d", i), int64(i+2), 2, 0, 5*time.Millisecond)
	}
	time.Sleep(time.Second)
	t0 := time.Now()
	r := e.migrateNow(t, tb, "b")
	moveDur := time.Since(t0)
	select {
	case <-settled:
	case <-time.After(time.Minute):
		t.Fatal("the steps after the publish did not end")
	}
	time.Sleep(500 * time.Millisecond) // writes on the target
	stop.Store(true)
	wg.Wait()
	readAll("final")
	refused := map[string]int{}
	unanswered := map[string]int{}
	for _, ws := range hist.writes {
		for _, w := range ws {
			if w.refused {
				refused[w.who]++
			}
			if math.IsInf(w.end, 1) {
				unanswered[w.who]++
			}
		}
	}
	t.Logf("move: %v, items %d rounds %d drained %d fence %d ms; %d batches (%d large); writes in UnprocessedItems per writer %v",
		moveDur, r.Items, len(r.Rounds), r.Drained, r.FenceMs, batches.Load(), large.Load(), refused)

	if !held.Load() {
		t.Fatal("no batch was held across the fence: the scenario did not run")
	}
	if a := heldAnswer.Load(); a == nil || a[0] != 200 || a[1] == 0 {
		t.Errorf("the held batch answered %v (status, unprocessed); want 200 with its last group in UnprocessedItems", a)
	}
	if n := replayed.Load(); n != 0 {
		t.Errorf("the batch whose first group committed in the source was sent again to the target %d times (replayed whole)", n)
	}
	hist.check(t)
	if len(unanswered) != 0 {
		t.Errorf("writes without an answer of 200 (per writer, per key): %v", unanswered)
	}
}

// sendBatch writes vals (key -> value) in one BatchWriteItem, each item
// padded with pad bytes, and records it in hist. It returns the status and
// the number of requests answered in UnprocessedItems.
func sendBatch(t *testing.T, url, tb, who string, vals map[string]string, pad int, hist *history) (int, int) {
	var reqs []any
	p := strings.Repeat("x", pad)
	for k, v := range vals {
		it := map[string]any{"pk": S(k), "sk": N(0), "v": S(v)}
		if pad > 0 {
			it["p"] = S(p)
		}
		reqs = append(reqs, map[string]any{"PutRequest": map[string]any{"Item": it}})
	}
	start := hist.now()
	st, m, err := tryCall(url, "BatchWriteItem", map[string]any{"RequestItems": map[string]any{tb: reqs}})
	if err != nil {
		st = 0
	}
	if st != 200 {
		t.Logf("BatchWriteItem by %s: %d %v %v", who, st, errName(m), err)
	}
	return st, hist.write(who, tb, vals, start, st, m)
}
