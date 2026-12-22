package migrate_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Measures (MIGRATE_MEASURE=1): copy throughput and duration of a 1 GB
// move, latency of requests on the table before and during the copy, and
// the fence window over repeated moves under load. MIGRATE_CLUSTER_A and
// MIGRATE_CLUSTER_B name the cluster files of the two cells (default: the
// shared cluster and DYNAFDB_TEST_CLUSTER2); MIGRATE_MB sets the size (1024).
//
//	container exec -e MIGRATE_MEASURE=1 -e MIGRATE_CLUSTER_A=... -e MIGRATE_CLUSTER_B=... dynafdb-dev \
//	  go test -run TestMeasure -v -timeout 60m ./internal/migrate/

func measureEnv(t *testing.T) *env {
	if os.Getenv("MIGRATE_MEASURE") == "" {
		t.Skip("MIGRATE_MEASURE not set")
	}
	open := func(env string, def func(testing.TB) *fdbx.DB) *fdbx.DB {
		if f := os.Getenv(env); f != "" {
			return fdbtest.OpenCluster(t, f)
		}
		return def(t)
	}
	a := open("MIGRATE_CLUSTER_A", func(tb testing.TB) *fdbx.DB { return fdbtest.Open(tb) })
	b := open("MIGRATE_CLUSTER_B", cluster2)
	return newEnvOn(t, a, b, envOpts{mcfg: func(c *migrate.Config) {
		c.StepItems, c.StepRecords, c.LagRecords = 0, 0, 0 // defaults
		c.CleanupGrace = 10 * time.Second
	}})
}

// rateLoad sends GetItem and PutItem on keys of the table at a fixed
// rate and records each latency with its start time.
type rateLoad struct {
	url, table string
	keys       int
	mu         sync.Mutex
	samples    []sample
	errs       map[string]int
	stop       atomic.Bool
	wg         sync.WaitGroup
}

type sample struct {
	at  time.Time
	d   time.Duration
	put bool
}

func (l *rateLoad) run(perSec, workers int) {
	l.errs = map[string]int{}
	every := time.Duration(int64(time.Second) * int64(workers) / int64(perSec))
	for w := 0; w < workers; w++ {
		l.wg.Add(1)
		go func(w int) {
			defer l.wg.Done()
			tk := time.NewTicker(every)
			defer tk.Stop()
			for n := 0; !l.stop.Load(); n++ {
				<-tk.C
				k := fmt.Sprintf("k%d", (n*workers+w)*7919%l.keys)
				put := n%2 == 0
				t0 := time.Now()
				var st int
				var m map[string]any
				var err error
				if put {
					st, m, err = tryCall(l.url, "PutItem", map[string]any{"TableName": l.table, "Item": map[string]any{"pk": S(k), "v": S(strings.Repeat("y", 200))}})
				} else {
					st, m, err = tryCall(l.url, "GetItem", map[string]any{"TableName": l.table, "Key": map[string]any{"pk": S(k)}})
				}
				d := time.Since(t0)
				l.mu.Lock()
				l.samples = append(l.samples, sample{t0, d, put})
				if err != nil || st != 200 {
					l.errs[fmt.Sprintf("%d %s %v", st, errName(m), err)]++
				}
				l.mu.Unlock()
			}
		}(w)
	}
}

func (l *rateLoad) finish() { l.stop.Store(true); l.wg.Wait() }

func (l *rateLoad) between(a, b time.Time) []time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []time.Duration
	for _, s := range l.samples {
		if !s.at.Before(a) && s.at.Before(b) {
			out = append(out, s.d)
		}
	}
	return out
}

func fill(t *testing.T, e *env, table string, items, size int) {
	t.Helper()
	ctx := context.Background()
	pad := strings.Repeat("x", size)
	var next atomic.Int64
	var wg sync.WaitGroup
	t0 := time.Now()
	workers := 8
	if v, err := strconv.Atoi(os.Getenv("MIGRATE_FILL_WORKERS")); err == nil && v > 0 {
		workers = v
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(25) - 25
				if i >= int64(items) {
					return
				}
				var reqs []any
				for j := i; j < i+25 && j < int64(items); j++ {
					reqs = append(reqs, map[string]any{"PutRequest": map[string]any{"Item": map[string]any{"pk": S(fmt.Sprintf("k%d", j)), "v": S(pad)}}})
				}
				b := mustJSON(map[string]any{"RequestItems": map[string]any{table: reqs}})
				var in api.BatchWriteItemInput
				if err := protocol.Unmarshal(b, &in); err != nil {
					t.Error(err)
					return
				}
				for tries := 0; ; tries++ {
					out, err := e.a.srv.Engine.BatchWriteItem(ctx, &in)
					if err != nil {
						if tries < 30 { // the one-process cluster is saturated: wait
							time.Sleep(time.Second)
							continue
						}
						t.Error(err)
						return
					}
					if len(out.UnprocessedItems) == 0 {
						break
					}
					in.RequestItems = out.UnprocessedItems
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("filled %d items of %d bytes in %v", items, size, time.Since(t0))
}

func TestMeasure1GB(t *testing.T) {
	e := measureEnv(t)
	mb := 1024
	if v := os.Getenv("MIGRATE_MB"); v != "" {
		mb, _ = strconv.Atoi(v)
	}
	const tb = "mv_1g"
	must(t, e.url, "CreateTable", map[string]any{"TableName": tb, "AttributeDefinitions": []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}},
		"KeySchema": []any{map[string]any{"AttributeName": "pk", "KeyType": "HASH"}}, "BillingMode": "PAY_PER_REQUEST"})
	items := mb * 1024 * 1024 / 4096
	fill(t, e, tb, items, 4000)
	if t.Failed() {
		t.FailNow()
	}
	l := &rateLoad{url: e.url, table: tb, keys: items}
	l.run(200, 8)
	time.Sleep(20 * time.Second) // baseline
	t0 := time.Now()
	r := e.migrateNow(t, tb, "b")
	t1 := time.Now()
	time.Sleep(5 * time.Second)
	l.finish()
	copyS := float64(r.CopiedMs-r.StartedMs) / 1000
	t.Logf("%d MB move:", mb)
	t.Logf("move: %d items, %.1f MB copied in %.1f s (%.1f MB/s); total %.1f s (request to DONE %v); rounds %v; drained %d; fence %d ms",
		r.Items, float64(r.Bytes)/1e6, copyS, float64(r.Bytes)/1e6/copyS, float64(r.EndedMs-r.StartedMs)/1000, t1.Sub(t0), r.Rounds, r.Drained, r.FenceMs)
	base := l.between(t0.Add(-20*time.Second), t0)
	during := l.between(time.UnixMilli(r.StartedMs), time.UnixMilli(r.CopiedMs))
	after := l.between(t1, t1.Add(5*time.Second))
	t.Logf("latency before the move: p50 %v p99 %v (%d); during the copy: p50 %v p99 %v (%d); after: p50 %v p99 %v (%d); errors %v",
		pct(base, .5), pct(base, .99), len(base), pct(during, .5), pct(during, .99), len(during), pct(after, .5), pct(after, .99), len(after), l.errs)
}

func TestMeasureFence(t *testing.T) {
	e := measureEnv(t)
	const tb = "mv_fence"
	must(t, e.url, "CreateTable", tableBody(tb))
	for i := 0; i < 5000; i++ {
		must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": map[string]any{"pk": S(fmt.Sprintf("pre%d", i%100)), "sk": N(i), "g": S(fmt.Sprintf("g%d", i%7)), "v": N(i)}})
	}
	l := newLoad(e.url, tb, 8)
	l.start()
	var fences, worst []time.Duration
	to := "b"
	for i := 0; i < 20; i++ {
		time.Sleep(500 * time.Millisecond)
		n0 := len(l.lat)
		r := e.migrateNow(t, tb, to)
		l.mu.Lock()
		w := pct(l.lat[n0:], 1)
		l.mu.Unlock()
		fences = append(fences, time.Duration(r.FenceMs)*time.Millisecond)
		worst = append(worst, w)
		t.Logf("move %d to %s: fence %d ms (switch +%d ms), worst client latency %v, rounds %d, drained %d", i, to, r.FenceMs, r.SwitchMs, w, len(r.Rounds), r.Drained)
		if to == "b" {
			to = "a"
		} else {
			to = "b"
		}
		time.Sleep(1200 * time.Millisecond) // past ReclaimAfter for the way back
	}
	l.finish()
	l.verify(t)
	t.Logf("fence window over %d moves: p50 %v p99 %v max %v; worst client latency per move: p50 %v p99 %v; client latency overall p50 %v p99 %v; errors %v",
		len(fences), pct(fences, .5), pct(fences, .99), pct(fences, 1), pct(worst, .5), pct(worst, .99), pct(l.lat, .5), pct(l.lat, .99), l.errs)
}
