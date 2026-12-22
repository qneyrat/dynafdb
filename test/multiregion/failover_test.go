package multiregion

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// writer commits key prefix+%08d for i = 0, 1, 2... one at a time, each in
// its own transaction with a 1 s timeout. A failed attempt is retried on
// the same key (a blind set: idempotent), so writes 0..n-1 are exactly the
// acknowledged ones and any of them missing later is an acknowledged write
// lost. The same loop, with a read as operation, is the reader (startReader).
type writer struct {
	db     fdb.Database
	prefix string
	op     func(i int) error
	write  bool

	mu      sync.Mutex
	acks    []time.Time
	codes   map[int]int
	unknown int

	stop, done chan struct{}
	once       sync.Once
}

func startWriter(db fdb.Database, prefix string) *writer {
	w := &writer{db: db, prefix: prefix, write: true, codes: map[int]int{}, stop: make(chan struct{}), done: make(chan struct{})}
	val := []byte(strings.Repeat("w", 64))
	w.op = func(i int) error { return w.attempt(w.key(i), val) }
	go w.loop()
	return w
}

// startReader reads key in a new transaction (GRV and a read, 1 s timeout)
// in a loop: its acknowledgments are the successful strongly consistent
// reads.
func startReader(db fdb.Database, key fdb.Key) *writer {
	w := &writer{db: db, codes: map[int]int{}, stop: make(chan struct{}), done: make(chan struct{})}
	w.op = func(int) error {
		tr, err := db.CreateTransaction()
		if err != nil {
			return err
		}
		defer tr.Cancel()
		if err := tr.Options().SetTimeout(1000); err != nil {
			return err
		}
		_, err = tr.Get(key).Get()
		return err
	}
	go w.loop()
	return w
}

func (w *writer) key(i int) fdb.Key { return fdb.Key(fmt.Sprintf("%s%08d", w.prefix, i)) }

func (w *writer) loop() {
	defer close(w.done)
	for i := 0; ; i++ {
		for {
			select {
			case <-w.stop:
				return
			default:
			}
			err := w.op(i)
			if err == nil {
				w.mu.Lock()
				w.acks = append(w.acks, time.Now())
				w.mu.Unlock()
				break
			}
			code := errCode(err)
			w.mu.Lock()
			w.codes[code]++
			if w.write && maybeCommitted(code) {
				w.unknown++
			}
			w.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (w *writer) attempt(k fdb.Key, val []byte) error {
	tr, err := w.db.CreateTransaction()
	if err != nil {
		return err
	}
	defer tr.Cancel()
	if err := tr.Options().SetTimeout(1000); err != nil {
		return err
	}
	tr.Set(k, val)
	return tr.Commit().Get()
}

// halt stops the writer and waits for it; it may be called more than once.
func (w *writer) halt() {
	w.once.Do(func() { close(w.stop) })
	<-w.done
}

func (w *writer) snapshot() ([]time.Time, map[int]int, int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	codes := map[int]int{}
	for k, v := range w.codes {
		codes[k] = v
	}
	return append([]time.Time(nil), w.acks...), codes, w.unknown
}

// window describes the acknowledgments around an event at t.
type window struct {
	lastBefore, firstAfter time.Time
	maxGap                 time.Duration
	gapAt                  time.Time
}

func (w *writer) around(t, until time.Time) window {
	acks, _, _ := w.snapshot()
	var win window
	var prev time.Time
	for _, a := range acks {
		if !a.After(t) {
			win.lastBefore = a
		} else if win.firstAfter.IsZero() {
			win.firstAfter = a
		}
		if !prev.IsZero() && a.After(t.Add(-time.Second)) && !a.After(until) {
			if g := a.Sub(prev); g > win.maxGap {
				win.maxGap, win.gapAt = g, prev
			}
		}
		prev = a
	}
	return win
}

// waitAcks waits until the writer has acknowledged writes for d after t.
func (w *writer) waitAcks(t time.Time, d, timeout time.Duration) bool {
	t0 := time.Now()
	for time.Since(t0) < timeout {
		win := w.around(t, time.Now())
		if !win.firstAfter.IsZero() && time.Since(win.firstAfter) > d {
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}

// verify reads the writer's keys back and returns the acknowledged ones
// missing (index < n) and the count of keys present past n (committed but
// never acknowledged).
func verify(t *testing.T, db fdb.Database, prefix string, n int) (missing []int, extra int) {
	t.Helper()
	present := map[int]bool{}
	begin := fdb.Key(prefix)
	end := fdb.Key(prefix + "\xff")
	for {
		tr, err := db.CreateTransaction()
		if err != nil {
			t.Fatal(err)
		}
		_ = tr.Options().SetTimeout(10000)
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: end}, fdb.RangeOptions{Limit: 10000}).GetSliceWithError()
		tr.Cancel()
		if err != nil {
			t.Logf("verify: %v, retrying", err)
			time.Sleep(time.Second)
			continue
		}
		for _, kv := range kvs {
			i, err := strconv.Atoi(strings.TrimPrefix(string(kv.Key), prefix))
			if err != nil {
				t.Fatalf("verify: key %q", kv.Key)
			}
			present[i] = true
		}
		if len(kvs) < 10000 {
			break
		}
		begin = append(fdb.Key(nil), kvs[len(kvs)-1].Key...)
		begin = append(begin, 0)
	}
	for i := 0; i < n; i++ {
		if !present[i] {
			missing = append(missing, i)
		}
	}
	for i := range present {
		if i >= n {
			extra++
		}
	}
	return missing, extra
}

func (w *writer) report(t *testing.T, label string) {
	acks, codes, unknown := w.snapshot()
	t.Logf("%s: %d acknowledged operations, error codes %v, maybe-committed attempts %d", label, len(acks), codes, unknown)
}

func ms(d time.Duration) string { return fmt.Sprintf("%.0f ms", float64(d.Microseconds())/1000) }

// primaryDC reads \xff/primaryDatacenter (raw value).
func primaryDC(db fdb.Database) string {
	tr, err := db.CreateTransaction()
	if err != nil {
		return err.Error()
	}
	defer tr.Cancel()
	_ = tr.Options().SetReadSystemKeys()
	_ = tr.Options().SetTimeout(3000)
	v, err := tr.Get(fdb.Key("\xff/primaryDatacenter")).Get()
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("%q", v)
}

// TestPrimaryFailover is experiments (3) and (4): kill the primary DC (dc1;
// its satellite dc1s stays), measure the automatic failover to dc2 and
// check that no acknowledged write is lost; then restart dc1 and measure
// the switchback.
func TestPrimaryFailover(t *testing.T) {
	needLab(t, "1")
	l := startLab(t, "mr")
	mon := l.client("dc2")
	w := startWriter(l.client("dc2"), "mrlab/seq/")
	defer w.halt()
	r := startReader(l.client("dc2"), fdb.Key("mrlab/seq/00000000"))
	defer r.halt()
	time.Sleep(5 * time.Second)
	s0, err := status(mon, 5000)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("before: active %s, generation %d, \\xff/primaryDatacenter %s", s0.Cluster.ActivePrimaryDC, s0.Cluster.Generation, primaryDC(mon))

	l.run("kill-dc", "dc1")
	tKill := time.Now() // after the processes are gone
	dFail, s1 := waitStatus(mon, 180*time.Second, func(s *statusDoc) bool {
		return s.Client.DatabaseStatus.Available && s.Cluster.ActivePrimaryDC == "dc2"
	})
	if dFail < 0 {
		t.Fatalf("no automatic failover to dc2 within 180 s")
	}
	if !w.waitAcks(tKill, 3*time.Second, 120*time.Second) {
		t.Fatalf("no write acknowledged after the failover")
	}
	if !r.waitAcks(tKill.Add(10*time.Second), 3*time.Second, 120*time.Second) {
		t.Errorf("no read served after the failover")
	}
	win, rwin := w.around(tKill, time.Now()), r.around(tKill, time.Now())
	t.Logf("failover: status shows dc2 active after %s; writes: max gap %s, starting %s after the kill; reads (dc2 client): max gap %s, starting %s after the kill",
		ms(dFail), ms(win.maxGap), ms(win.gapAt.Sub(tKill)), ms(rwin.maxGap), ms(rwin.gapAt.Sub(tKill)))
	t.Logf("after failover: generation %d, recovery %s, GRV proxies in %v, commit proxies in %v, logs in %v, \\xff/primaryDatacenter %s",
		s1.Cluster.Generation, s1.Cluster.RecoveryState.Name, s1.roleDCs("grv_proxy"), s1.roleDCs("commit_proxy"), s1.roleDCs("log"), primaryDC(mon))
	acks, _, _ := w.snapshot()
	missing, extra := verify(t, mon, "mrlab/seq/", len(acks))
	w.report(t, "after failover")
	t.Logf("after failover: %d acknowledged writes checked, %d missing, %d committed but unacknowledged", len(acks), len(missing), extra)
	if len(missing) > 0 {
		t.Errorf("acknowledged writes lost in the failover: %v", head(missing))
	}

	// (4) dc1 comes back: automatic switchback once it has caught up.
	tRestore := time.Now()
	l.run("restore-dc", "dc1")
	lastLog := time.Now()
	back := func(s *statusDoc) bool {
		if time.Since(lastLog) > 30*time.Second {
			lastLog = time.Now()
			t.Logf("switchback: waiting %s: active %s, datacenter_lag %+v, data %s, recovery %s, logs in %v, routers in %v",
				ms(time.Since(tRestore)), s.Cluster.ActivePrimaryDC, s.Cluster.DatacenterLag, s.Cluster.Data.State.Name,
				s.Cluster.RecoveryState.Name, s.roleDCs("log"), s.roleDCs("router"))
		}
		return s.Client.DatabaseStatus.Available && s.Cluster.ActivePrimaryDC == "dc1"
	}
	// MR_SWITCHBACK_WAIT (default 150s) shortens the wait, to exercise the
	// remediation below on a switchback that is not stuck.
	wait := 150 * time.Second
	if v, err := time.ParseDuration(os.Getenv("MR_SWITCHBACK_WAIT")); err == nil {
		wait = v
	}
	dBack, s2 := waitStatus(mon, wait, back)
	if dBack < 0 {
		// Seen 3 times in 10 runs: a log router of dc1 stays on a tlog of
		// an old generation (LogRouterMetrics FetchedVersions=0,
		// NoPrimaryPeekLocationForLR), dc1 never catches up and
		// datacenter_lag grows by 1 s per second. Restarting the processes
		// that host the dc1 log routers unblocks it. The routers may not be
		// recruited yet: look again every 30 s, bounce once.
		var tBounce time.Time
		deadline := time.Now().Add(300 * time.Second)
		for dBack < 0 && time.Now().Before(deadline) {
			if tBounce.IsZero() {
				if s, err := status(mon, 10000); err == nil {
					var ports []string
					for _, p := range s.Cluster.Processes {
						for _, r := range p.Roles {
							if r.Role == "router" && p.Locality["dcid"] == "dc1" {
								ports = append(ports, p.Address[strings.LastIndex(p.Address, ":")+1:])
								break
							}
						}
					}
					if len(ports) > 0 {
						t.Logf("REMEDIATION: no switchback after %s (datacenter_lag %+v); bouncing the dc1 log router processes %v",
							ms(time.Since(tRestore)), s.Cluster.DatacenterLag, ports)
						l.run(append([]string{"bounce"}, ports...)...)
						tBounce = time.Now()
					}
				}
			}
			dBack, s2 = waitStatus(mon, 30*time.Second, back)
		}
		if dBack < 0 {
			t.Fatalf("dc1 did not become primary again (remediation tried: %v)", !tBounce.IsZero())
		}
		if !tBounce.IsZero() {
			t.Logf("REMEDIATION: dc1 active %s after the bounce", ms(time.Since(tBounce)))
		}
		dBack = time.Since(tRestore)
	}
	time.Sleep(3 * time.Second)
	win, rwin = w.around(tRestore, time.Now()), r.around(tRestore, time.Now())
	t.Logf("switchback: dc1 active again %s after its restart; writes: max gap %s (at %s after the restart); reads: max gap %s (at %s); generation %d, GRV proxies in %v",
		ms(dBack), ms(win.maxGap), ms(win.gapAt.Sub(tRestore)), ms(rwin.maxGap), ms(rwin.gapAt.Sub(tRestore)), s2.Cluster.Generation, s2.roleDCs("grv_proxy"))
	r.report(t, "reader")
	r.halt()
	w.halt()
	acks, _, _ = w.snapshot()
	missing, extra = verify(t, mon, "mrlab/seq/", len(acks))
	w.report(t, "end")
	t.Logf("end: %d acknowledged writes checked, %d missing, %d committed but unacknowledged", len(acks), len(missing), extra)
	if len(missing) > 0 {
		t.Errorf("acknowledged writes lost: %v", head(missing))
	}
}

func head(xs []int) []int {
	if len(xs) > 20 {
		return xs[:20]
	}
	return xs
}

// group is several writers, each on its own prefix, sharing one client:
// more writes in flight when the region dies than one sequential writer.
type group struct{ ws []*writer }

func startGroup(db fdb.Database, n int) *group {
	g := &group{}
	for k := 0; k < n; k++ {
		g.ws = append(g.ws, startWriter(db, fmt.Sprintf("mrlab/seq/w%02d/", k)))
	}
	return g
}

func (g *group) halt() {
	for _, w := range g.ws {
		w.halt()
	}
}

// merged returns a writer-like view of all acknowledgments (for around).
func (g *group) merged() *writer {
	m := &writer{codes: map[int]int{}}
	for _, w := range g.ws {
		acks, codes, unknown := w.snapshot()
		m.acks = append(m.acks, acks...)
		for k, v := range codes {
			m.codes[k] += v
		}
		m.unknown += unknown
	}
	sort.Slice(m.acks, func(i, j int) bool { return m.acks[i].Before(m.acks[j]) })
	return m
}

// verify returns the missing acknowledged writes per writer (by index).
func (g *group) verify(t *testing.T, db fdb.Database) (acked int, missing map[int][]int, extra int) {
	missing = map[int][]int{}
	for k, w := range g.ws {
		acks, _, _ := w.snapshot()
		m, e := verify(t, db, w.prefix, len(acks))
		acked += len(acks)
		extra += e
		if len(m) > 0 {
			missing[k] = m
		}
	}
	return acked, missing, extra
}

func countMissing(m map[int][]int) int {
	n := 0
	for _, v := range m {
		n += len(v)
	}
	return n
}

func writersN() int {
	if v, err := strconv.Atoi(os.Getenv("MR_WRITERS")); err == nil && v > 0 {
		return v
	}
	return 8
}

// lossyFailover kills dcs, waits for an automatic failover (wait), then
// forces the recovery in dc2 with data loss if there was none, and counts
// the acknowledged writes lost (MR_WRITERS concurrent writers, 8 by
// default).
func lossyFailover(t *testing.T, l *lab, wait time.Duration, kill ...string) (*group, fdb.Database, map[int][]int) {
	mon := l.client("dc2")
	g := startGroup(l.client("dc2"), writersN())
	time.Sleep(5 * time.Second)
	l.run(append([]string{"kill-dc"}, kill...)...)
	tKill := time.Now() // after the processes are gone
	d, _ := waitStatus(mon, wait, func(s *statusDoc) bool {
		return s.Client.DatabaseStatus.Available && s.Cluster.ActivePrimaryDC == "dc2"
	})
	tActive := time.Now()
	if d >= 0 {
		t.Logf("kill %v: automatic failover to dc2 after %s", kill, ms(d))
	} else {
		win := g.merged().around(tKill, time.Now())
		t.Logf("kill %v: no automatic failover in %s (writes acknowledged after the kill: %v)", kill, wait, !win.firstAfter.IsZero())
		tForce := time.Now()
		out := l.run("cli", "force_recovery_with_data_loss dc2")
		t.Logf("force_recovery_with_data_loss dc2: %s", strings.TrimSpace(out))
		d, _ = waitStatus(mon, 180*time.Second, func(s *statusDoc) bool {
			return s.Client.DatabaseStatus.Available && s.Cluster.ActivePrimaryDC == "dc2"
		})
		if d < 0 {
			t.Fatalf("no recovery in dc2 within 180 s of force_recovery_with_data_loss")
		}
		tActive = time.Now()
		t.Logf("forced recovery: dc2 active %s after the command (%s after the kill)", ms(tActive.Sub(tForce)), ms(tActive.Sub(tKill)))
	}
	if !g.ws[0].waitAcks(tActive, 3*time.Second, 120*time.Second) {
		t.Fatalf("no write acknowledged after the failover")
	}
	m := g.merged()
	win := m.around(tKill, time.Now())
	nBefore := 0
	for _, a := range m.acks {
		if !a.After(tKill) {
			nBefore++
		}
	}
	t.Logf("writes (%d writers): max gap %s, starting %s after the kill; acknowledged before the kill %d", len(g.ws), ms(win.maxGap), ms(win.gapAt.Sub(tKill)), nBefore)
	acked, missing, extra := g.verify(t, mon)
	m.report(t, "after failover")
	t.Logf("after failover: %d acknowledged writes, %d missing (per writer, first ones: %v), %d committed but unacknowledged", acked, countMissing(missing), headMap(missing), extra)
	return g, mon, missing
}

func headMap(m map[int][]int) map[int][]int {
	out := map[int][]int{}
	for k, v := range m {
		out[k] = head(v)
	}
	return out
}

// TestPrimaryRegionLoss: the whole primary region (dc1 and its satellite
// dc1s) dies at once; then the documented procedure to bring it back.
func TestPrimaryRegionLoss(t *testing.T) {
	needLab(t, "all")
	l := startLab(t, "mr")
	g, mon, lost := lossyFailover(t, l, 60*time.Second, "dc1", "dc1s")
	defer g.halt()
	if s, err := status(mon, 10000); err == nil {
		t.Logf("configuration after the forced recovery: usable_regions %d, regions %s", s.Cluster.Configuration.UsableRegions, s.Cluster.Configuration.Regions)
	}
	// Doc: "immediately follow the previous steps to drop the dead region"
	// (dc1 at a negative priority, usable_regions=1). Measured: the forced
	// recovery already left that configuration, and fdbcli refuses to set
	// it again while dc1 has no process ("Not enough processes exist").
	step := func(name string, args ...string) {
		t0 := time.Now()
		l.run(args...)
		t.Logf("rejoin: %s: %s", name, ms(time.Since(t0)))
	}
	if s, err := status(mon, 10000); err == nil && s.Cluster.Configuration.UsableRegions != 1 {
		step("dc1 priority -1", "regions", "-1", "0")
		step("usable_regions=1", "configure", "usable_regions=1")
	}
	t0 := time.Now()
	step("restart dc1, dc1s", "restore-dc", "dc1", "dc1s")
	if d, _ := waitStatus(mon, 300*time.Second, func(s *statusDoc) bool { return s.Cluster.Data.State.Name == "healthy" }); d < 0 {
		t.Fatal("not healthy after the restart of dc1")
	}
	step("usable_regions=2", "configure", "usable_regions=2")
	d, _ := waitStatus(mon, 600*time.Second, func(s *statusDoc) bool {
		return s.Cluster.Configuration.UsableRegions == 2 && s.Cluster.Data.State.Name == "healthy" &&
			s.Cluster.Data.MovingData.InFlightBytes == 0 && s.Cluster.Data.MovingData.InQueueBytes == 0
	})
	// Data distribution may not have started yet: this check can pass at
	// once; the priority change below is refused by fdbcli (and retried by
	// dev-mr) until dc1 holds a full replica, so it times the rebuild.
	t.Logf("rejoin: data healthy %s after usable_regions=2", ms(d))
	tBack := time.Now()
	step("dc1 priority 1", "regions", "1", "0")
	d, _ = waitStatus(mon, 300*time.Second, func(s *statusDoc) bool {
		return s.Client.DatabaseStatus.Available && s.Cluster.ActivePrimaryDC == "dc1"
	})
	time.Sleep(3 * time.Second)
	win := g.merged().around(tBack, time.Now())
	t.Logf("rejoin: dc1 active %s after the priority change (%s after the restart of dc1); max gap between acknowledged writes %s", ms(d), ms(time.Since(t0)), ms(win.maxGap))
	g.halt()
	acked, missing, _ := g.verify(t, mon)
	newly := 0
	for k, v := range missing {
		lostSet := map[int]bool{}
		for _, i := range lost[k] {
			lostSet[i] = true
		}
		for _, i := range v {
			if !lostSet[i] {
				newly++
			}
		}
	}
	t.Logf("end: %d acknowledged writes, %d missing (%d lost in the forced recovery, %d after)", acked, countMissing(missing), countMissing(lost), newly)
	if newly > 0 {
		t.Errorf("acknowledged writes lost after the forced recovery: %d", newly)
	}
}

// TestNoSatelliteFailover is experiment (6) for failures: without
// satellites, losing dc1 loses every log of the active region.
func TestNoSatelliteFailover(t *testing.T) {
	needLab(t, "all")
	l := startLab(t, "nosat")
	g, _, _ := lossyFailover(t, l, 60*time.Second, "dc1")
	g.halt()
}

// TestRemoteRegionLoss is experiment (5): the remote region (dc2, dc2s)
// dies; the primary keeps committing; then it comes back and catches up.
func TestRemoteRegionLoss(t *testing.T) {
	needLab(t, "all")
	l := startLab(t, "mr")
	c1, c2 := l.client("dc1"), l.client("dc2")
	w := startWriter(c1, "mrlab/seq/")
	defer w.halt()
	time.Sleep(5 * time.Second)
	s0, err := status(c1, 5000)
	if err != nil {
		t.Fatal(err)
	}
	l.run("kill-dc", "dc2", "dc2s")
	tKill := time.Now()
	time.Sleep(20 * time.Second)
	win := w.around(tKill, time.Now())
	s1, err := status(c1, 5000)
	if err != nil {
		t.Fatal(err)
	}
	acks, _, _ := w.snapshot()
	var during []time.Duration
	for i := 1; i < len(acks); i++ {
		if acks[i].After(tKill.Add(5 * time.Second)) {
			during = append(during, acks[i].Sub(acks[i-1]))
		}
	}
	t.Logf("remote loss: max gap between acknowledged writes %s (at %s after the kill); interval between writes 5-20 s after %v; generation %d -> %d; datacenter_lag %+v",
		ms(win.maxGap), ms(win.gapAt.Sub(tKill)), summarize(during), s0.Cluster.Generation, s1.Cluster.Generation, s1.Cluster.DatacenterLag)
	_, tot, _, codes, err := readOnce(c2, w.key(0), 0)
	t.Logf("remote loss: read by the dc2 client: %s, retried %v, err %v", ms(tot), codes, err)

	// A strong reader pinned to dc2: while dc2 catches up, its storage is
	// behind the read versions of the active region.
	r2 := startReader(c2, w.key(0))
	defer r2.halt()
	tRestore := time.Now()
	l.run("restore-dc", "dc2", "dc2s")
	d, s2 := waitStatus(c1, 600*time.Second, func(s *statusDoc) bool {
		if s.Cluster.DatacenterLag.Versions > 1_000_000 || s.Cluster.Data.State.Name != "healthy" {
			return false
		}
		for _, p := range s.Cluster.Processes {
			if p.Locality["dcid"] == "dc2" {
				for _, r := range p.Roles {
					if r.Role == "storage" {
						return true
					}
				}
			}
		}
		return false
	})
	time.Sleep(3 * time.Second)
	win = w.around(tRestore, time.Now())
	if d < 0 {
		t.Errorf("dc2 did not catch up within 600 s")
	} else {
		t.Logf("remote back: caught up (datacenter_lag < 1 s of versions, data healthy) %s after the restart, lag %+v; max gap between acknowledged writes %s; generation %d",
			ms(d), s2.Cluster.DatacenterLag, ms(win.maxGap), s2.Cluster.Generation)
	}
	rwin := r2.around(tRestore, time.Now())
	t.Logf("remote back: dc2 strong reader: max gap %s (at %s after the restart)", ms(rwin.maxGap), ms(rwin.gapAt.Sub(tRestore)))
	r2.report(t, "remote back: dc2 strong reader")
	r2.halt()
	w.halt()
	acks, _, _ = w.snapshot()
	missing, _ := verify(t, c2, "mrlab/seq/", len(acks))
	w.report(t, "end")
	t.Logf("end: %d acknowledged writes, %d missing", len(acks), len(missing))
	if len(missing) > 0 {
		t.Errorf("acknowledged writes lost: %v", head(missing))
	}
}

// TestForcedRecoveryLoss checks that the loss ledger does see lost writes:
// without satellites, dc2 dies first, the writers go on in dc1 alone (their
// writes exist only in dc1's logs), then dc1 dies, dc2 comes back and is
// forced to recover. The writes acknowledged between the two kills are
// expected to be lost.
func TestForcedRecoveryLoss(t *testing.T) {
	needLab(t, "all")
	l := startLab(t, "nosat")
	mon := l.client("dc2")
	g := startGroup(l.client("dc2"), writersN())
	defer g.halt()
	time.Sleep(5 * time.Second)
	l.run("kill-dc", "dc2")
	tK2 := time.Now()
	time.Sleep(5 * time.Second)
	l.run("kill-dc", "dc1")
	tK1 := time.Now()
	l.run("restore-dc", "dc2")
	time.Sleep(5 * time.Second)
	out := l.run("cli", "force_recovery_with_data_loss dc2")
	t.Logf("force_recovery_with_data_loss dc2: %s", strings.TrimSpace(out))
	d, _ := waitStatus(mon, 180*time.Second, func(s *statusDoc) bool {
		return s.Client.DatabaseStatus.Available && s.Cluster.ActivePrimaryDC == "dc2"
	})
	if d < 0 {
		t.Fatal("no recovery in dc2 within 180 s")
	}
	if !g.ws[0].waitAcks(time.Now(), 2*time.Second, 120*time.Second) {
		t.Fatal("no write acknowledged after the forced recovery")
	}
	// Acknowledged writes per period, and the lost ones per period.
	var before, between, after int
	for _, w := range g.ws {
		acks, _, _ := w.snapshot()
		for _, a := range acks {
			switch {
			case !a.After(tK2):
				before++
			case !a.After(tK1):
				between++
			default:
				after++
			}
		}
	}
	lostBefore, lostBetween := 0, 0
	acked, missing, _ := g.verify(t, mon)
	for k, idx := range missing {
		acks, _, _ := g.ws[k].snapshot()
		for _, i := range idx {
			if acks[i].After(tK2) {
				lostBetween++
			} else {
				lostBefore++
			}
		}
	}
	t.Logf("acknowledged: %d before the dc2 kill, %d between the kills, %d after the recovery (%d checked); lost: %d of those before, %d of those between",
		before, between, after, acked, lostBefore, lostBetween)
	if between > 0 && lostBetween == 0 {
		t.Errorf("no loss detected for the %d writes acknowledged while only dc1 had them", between)
	}
}
