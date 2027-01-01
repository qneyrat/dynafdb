package ttl

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The sweep against clients that extend the expiry of an item it is about to
// delete, or write a new item under the same key, with TTL turned off and on
// (backfills), workers replaced and faults injected: an item acknowledged
// with an expiry in the future stays, and the index matches the items.
func TestSweepAgainstExtensions(t *testing.T) {
	if os.Getenv("DYNAFDB_STRESS") == "" {
		t.Skip("DYNAFDB_STRESS not set (docs/dev.md)")
	}
	ctx := context.Background()
	e := newEnv(t, Config{SweepEvery: 30 * time.Millisecond, InlineItems: 5, Batch: 7, BackfillBatch: 3})
	e.reg.Schedule(e.svc.SweepSchedule())
	e.createTable(t, "ttx", false)
	e.mustUpdate(t, "ttx", "exp", true)
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	stop, stopBg := make(chan struct{}), make(chan struct{})
	var wg, bg sync.WaitGroup
	every := func(d time.Duration, fn func(i int)) {
		bg.Add(1)
		go func() {
			defer bg.Done()
			for i := 0; ; i++ {
				select {
				case <-stopBg:
					return
				case <-time.After(d):
					fn(i)
				}
			}
		}()
	}
	every(15*time.Millisecond, func(i int) {
		switch i % 4 {
		case 0, 1:
			f.UnknownNext(1)
		case 2:
			f.TimeoutAfterCommitNext(1)
		case 3:
			f.ConflictNext(1)
		}
	})
	var toggles atomic.Int64
	every(250*time.Millisecond, func(i int) {
		if _, err := e.update(t, "ttx", "exp", i%2 == 1); err == nil {
			toggles.Add(1)
		}
	})
	for w := range 2 {
		bg.Add(1)
		go func() {
			defer bg.Done()
			for i := 0; ; i++ {
				c, cancel := context.WithCancel(ctx)
				r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: fmt.Sprintf("w%d-%d", w, i), Concurrency: 4, Poll: 10 * time.Millisecond, Lease: 500 * time.Millisecond, Logger: quiet}
				done := make(chan struct{})
				go func() { _ = r.Run(c); close(done) }()
				over := false
				select {
				case <-stopBg:
					over = true
				case <-time.After(900 * time.Millisecond):
				}
				cancel()
				<-done
				if over {
					return
				}
			}
		}()
	}
	var swept, extended atomic.Int64
	for g := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 1))
			pk := fmt.Sprintf("k%02d", g)
			put := func(exp int64, v string) {
				if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("ttx"), Item: types.Item{"pk": types.S(pk), "exp": num(exp), "v": types.S(v)}}); err != nil {
					t.Errorf("put: %v", err)
				}
			}
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				put(time.Now().Unix()-1-int64(rng.IntN(5)), "old")
				time.Sleep(time.Duration(rng.IntN(60)) * time.Millisecond)
				future := time.Now().Unix() + 1000 + int64(i)
				_, err := e.eng.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("ttx"), Key: types.Item{"pk": types.S(pk)},
					UpdateExpression: api.Ptr("SET #e = :e"), ConditionExpression: api.Ptr("attribute_exists(pk)"),
					ExpressionAttributeNames: map[string]string{"#e": "exp"}, ExpressionAttributeValues: types.Values{":e": num(future)}})
				switch {
				case protocol.IsError(err, "ConditionalCheckFailedException"):
					swept.Add(1)
					put(future, "new")
				case err != nil:
					t.Errorf("update: %v", err)
				default:
					extended.Add(1)
				}
				for range 4 {
					it := e.get(t, "ttx", pk)
					if it == nil || it["exp"].N != num(future).N {
						t.Errorf("%s: %v, want an item that expires at %d", pk, it, future)
						return
					}
					time.Sleep(time.Duration(rng.IntN(25)) * time.Millisecond)
				}
			}
		}()
	}
	time.Sleep(12 * time.Second)
	close(stop)
	wg.Wait()
	e.db.SetFaults(nil)
	for lim := time.Now().Add(10 * time.Second); time.Now().Before(lim); time.Sleep(20 * time.Millisecond) {
		if e.status(t, "ttx") == api.TimeToLiveStatusEnabled {
			break
		}
	}
	close(stopBg)
	bg.Wait()
	if e.status(t, "ttx") == api.TimeToLiveStatusDisabled {
		e.mustUpdate(t, "ttx", "exp", true)
	}
	e.runAll(t)
	ents, items := e.entries(t, "ttx"), 0
	for g := range 30 {
		pk := fmt.Sprintf("k%02d", g)
		if it := e.get(t, "ttx", pk); it != nil {
			items++
			if fmt.Sprint(ents[pk]) != it["exp"].N {
				t.Errorf("%s expires at %s, its entry says %d", pk, it["exp"].N, ents[pk])
			}
		}
	}
	if len(ents) != items || e.itemCount(t, "ttx") != int64(items) {
		t.Errorf("%d entries, %d items, count %d", len(ents), items, e.itemCount(t, "ttx"))
	}
	t.Logf("%d swept before the extension, %d extended, %d toggles of TTL, %d unknown results, %d marker hits", swept.Load(), extended.Load(), toggles.Load(), f.InjectedUnknown.Load(), f.MarkerHits.Load())
}
