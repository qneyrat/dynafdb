package mrec_test

import (
	"context"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestConvergenceTwoPods is TestConvergence with two processes per region
// (opts.pods): both replicators of a region run and share its links
// (leases), the partition and link pauses apply to every pod, and each
// region has a writer on each process: the second one sends its writes to
// pod 1's own endpoint, which stamps them with its own HLC.
func TestConvergenceTwoPods(t *testing.T) {
	g := newGroup(t, opts{pods: 2}, regionNames...)
	// second is g with each region's URL the endpoint of its pod 1 (writer
	// sends to g.regions[r].url).
	second := &group{t: g.t, ctx: g.ctx, regions: map[string]*region{}, names: g.names}
	for n, r := range g.regions {
		rc := *r
		rc.url = r.pods[1].url
		second.regions[n] = &rc
	}
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.regions[b].clock.set(400 * time.Millisecond)
	g.regions[c].clock.set(-400 * time.Millisecond)
	g.createTable(a, "conv2", nil)
	g.addReplicas(a, "conv2", b, c)
	pause := func(region, peer string, on bool) {
		for _, p := range g.regions[region].pods {
			p.rep.Pause(peer, on)
		}
	}

	phase := 1500 * time.Millisecond
	if os.Getenv("MREC_LONG") != "" {
		phase = 10 * time.Second
	}
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var errs atomic.Int64
	acked := make([]int, 6)
	for i, r := range []string{a, a, b, b, c, c} {
		wg.Add(1)
		go func(i int, r string) {
			defer wg.Done()
			on := g
			if i%2 == 1 {
				on = second
			}
			acked[i] = writer(ctx, t, on, r, "conv2", strconv.Itoa(i), 25, int64(i+1), &errs)
		}(i, r)
	}
	time.Sleep(phase)
	g.regions[c].sw.setDown(true)
	pause(c, a, true)
	pause(c, b, true)
	time.Sleep(phase)
	g.regions[c].sw.setDown(false)
	pause(c, a, false)
	pause(c, b, false)
	pause(a, b, true)
	time.Sleep(phase)
	pause(a, b, false)
	time.Sleep(phase)
	stop()
	wg.Wait()
	if errs.Load() > 0 {
		t.Fatalf("%d unexpected answers", errs.Load())
	}
	total := 0
	for i, x := range acked {
		if x == 0 {
			t.Fatalf("writer %d (pod %d) acknowledged no write", i, i%2)
		}
		total += x
	}
	start := time.Now()
	ref := g.converge("conv2", 60*time.Second)
	t.Logf("%d acknowledged writes; converged %s after the last write", total, time.Since(start).Round(time.Millisecond))
	g.checkLWW("conv2", ref)
}
