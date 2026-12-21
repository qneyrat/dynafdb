package throttle

import (
	"context"
	"encoding/json"
	"math"
	"sort"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// Keys of the cell's "throttle" directory:
//
//	('pod', podID)  heartbeat (JSON): read version and demand per resource
//	('alloc')       allocation (JSON) written by the leader: share of each pod per resource
//
// FDB read versions advance about 1,000,000 per second: they are the
// clock shared by all pods (liveness, freshness of the allocation).
type heartbeat struct {
	V int64             `json:"v"`
	D map[string]demand `json:"d,omitempty"`
	A int64             `json:"a"` // version of the allocation the pod applied
}

// demand is what a pod publishes for one resource (key
// tableID/scope/kind): its smoothed consumption in units per second,
// whether it refused requests lately (constrained: it would use more),
// and the resource's total rate.
type demand struct {
	C float64 `json:"c"`
	T bool    `json:"t,omitempty"`
	R float64 `json:"r"`
}

// allocation is the leader's: version N (incremented on every change),
// read version V when written, share of each pod per resource. A resource
// it does not list is shared equally; a pod it does not list for a
// resource gets nothing of it until the next version.
type allocation struct {
	N int64                         `json:"n"`
	V int64                         `json:"v"`
	S map[string]map[string]float64 `json:"s"`
}

// versionsPerSecond is FDB's nominal version rate.
const versionsPerSecond = 1e6

// Allocation parameters: an unconstrained pod is given what it consumes
// plus headroom (20 % and 1 % of the resource), constrained pods share the
// rest equally (max-min fairness).
const (
	headroomFactor = 1.2
	headroomFloor  = 0.01
	hotTicks       = 2
)

// allocate returns the share of each pod (sorted IDs) of one resource:
// max-min fair shares of 1 for the demands d (fractions of the resource;
// +Inf for a constrained pod), what is left once every demand is met being
// spread equally. The shares sum to 1.
func allocate(pods []string, d map[string]float64) map[string]float64 {
	type pd struct {
		id string
		d  float64
	}
	list := make([]pd, len(pods))
	for i, id := range pods {
		list[i] = pd{id, d[id]}
	}
	sort.SliceStable(list, func(i, j int) bool { return list[i].d < list[j].d })
	out := make(map[string]float64, len(pods))
	left := 1.0
	for i, p := range list {
		fair := left / float64(len(list)-i)
		if p.d >= fair {
			for _, q := range list[i:] {
				out[q.id] = fair
			}
			return out
		}
		out[p.id] = p.d
		left -= p.d
	}
	for id := range out { // every demand met: spread the rest
		out[id] += left / float64(len(list))
	}
	return out
}

// Run keeps the pod's heartbeat and recomputes the shares every
// Config.Heartbeat until ctx ends, then removes the heartbeat (the other
// pods take its share at once instead of after PodTTL).
func (l *Limiter) Run(ctx context.Context) {
	var dir directory.DirectorySubspace
	for {
		d, err := l.db.Dir(ctx, "throttle")
		if err == nil {
			dir = d
			break
		}
		l.log.Warn("throttle: open directory", "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(l.cfg.Heartbeat):
		}
	}
	key := dir.Pack(tuple.Tuple{"pod", l.cfg.PodID})
	if l.first != nil {
		l.first(l.tick(ctx, dir)) // Start waits for the first heartbeat
		l.first = nil
	} else if err := l.tick(ctx, dir); err != nil && ctx.Err() == nil {
		l.log.Warn("throttle: heartbeat", "err", err)
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = fdbx.Run(cctx, l.db, func(tr fdb.Transaction) (struct{}, error) {
			tr.Clear(key)
			return struct{}{}, nil
		})
	}()
	t := time.NewTicker(l.cfg.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := l.tick(ctx, dir); err != nil && ctx.Err() == nil {
			l.log.Warn("throttle: heartbeat", "err", err)
		}
	}
}

// Start runs Run in a goroutine bound to Config.Context, and waits (2 s at
// most) for its first heartbeat, so that a pod knows the others before it
// serves; Wait waits for the loop to end (heartbeat removed).
func (l *Limiter) Start() {
	done := make(chan error, 1)
	l.first = func(err error) { done <- err }
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.Run(l.cfg.Context)
	}()
	select {
	case err := <-done:
		if err != nil {
			l.log.Warn("throttle: first heartbeat", "err", err)
		}
	case <-time.After(2 * time.Second):
		l.log.Warn("throttle: first heartbeat still running")
	case <-l.cfg.Context.Done():
	}
}

// Wait waits for the loop started by Start to end, after Config.Context.
func (l *Limiter) Wait() { l.wg.Wait() }

// tick: smooth the consumption of the last period, publish it with the
// heartbeat, read the live pods; the leader (smallest live pod ID)
// allocates every published resource and writes the allocation, the others
// read it. Then reload the limits of the tables in use and apply the
// shares.
func (l *Limiter) tick(ctx context.Context, dir directory.DirectorySubspace) error {
	now := l.cfg.Now()
	l.mu.Lock()
	dt := now.Sub(l.lastTick).Seconds()
	l.lastTick = now
	states := make([]*tableState, 0, len(l.tables))
	for name, st := range l.tables {
		if now.Sub(time.Unix(0, st.used.Load())) > idleTable {
			delete(l.tables, name)
			continue
		}
		states = append(states, st)
	}
	l.mu.Unlock()
	if dt <= 0 {
		dt = l.cfg.Heartbeat.Seconds()
	}
	own := map[string]demand{}
	for _, st := range states {
		st.mu.Lock()
		for _, r := range st.res {
			r.rate = 0.5*r.rate + 0.5*r.used/dt
			r.used = 0
			if r.refused > 0 {
				r.hot = hotTicks
			} else if r.hot > 0 {
				r.hot--
			}
			r.refused = 0
			if r.rate > 1e-3 || r.hot > 0 {
				own[r.key] = demand{C: math.Round(r.rate*1000) / 1000, T: r.hot > 0, R: r.total}
			}
		}
		st.mu.Unlock()
	}

	ttl := int64(l.cfg.PodTTL.Seconds() * versionsPerSecond)
	podPrefix := dir.Pack(tuple.Tuple{"pod"})
	self := dir.Pack(tuple.Tuple{"pod", l.cfg.PodID})
	allocKey := dir.Pack(tuple.Tuple{"alloc"})
	type result struct {
		pods   int
		alloc  map[string]float64
		allocN int64
		descs  map[string]*catalog.Table
	}
	l.mu.RLock()
	appliedN := l.allocN
	l.mu.RUnlock()
	res, err := fdbx.Run(ctx, l.db, func(tr fdb.Transaction) (result, error) {
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return result{}, err
		}
		b, err := json.Marshal(heartbeat{V: rv, D: own, A: appliedN})
		if err != nil {
			return result{}, err
		}
		tr.Set(self, b)
		kvs, err := fdbx.ReadAll(tr.Snapshot(), podPrefix, append(append([]byte(nil), podPrefix...), 0xff))
		if err != nil {
			return result{}, err
		}
		live := map[string]map[string]demand{l.cfg.PodID: own}
		acks := map[string]int64{}
		for _, kv := range kvs {
			if string(kv.Key) == string(self) {
				continue
			}
			var hb heartbeat
			if json.Unmarshal(kv.Value, &hb) != nil {
				continue
			}
			if rv-hb.V > ttl {
				if rv-hb.V > 4*ttl { // long dead: tidy up
					if err := tr.AddReadConflictKey(kv.Key); err != nil {
						return result{}, err
					}
					tr.Clear(kv.Key)
				}
				continue
			}
			tu, err := dir.Unpack(kv.Key)
			if err != nil || len(tu) != 2 {
				continue
			}
			if id, ok := tu[1].(string); ok {
				live[id], acks[id] = hb.D, hb.A
			}
		}
		ids := make([]string, 0, len(live))
		for id := range live {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		out := result{pods: len(ids), descs: map[string]*catalog.Table{}}
		var cur allocation
		if v, err := tr.Snapshot().Get(allocKey).Get(); err != nil {
			return result{}, err
		} else if v != nil {
			_ = json.Unmarshal(v, &cur)
		}
		if ids[0] == l.cfg.PodID { // leader
			if next, changed := l.nextAllocation(cur, ids, live, acks); changed {
				next.V = rv
				ab, err := json.Marshal(next)
				if err != nil {
					return result{}, err
				}
				tr.Set(allocKey, ab)
				cur = next
			}
		}
		out.allocN = cur.N
		out.alloc = map[string]float64{}
		for key, shares := range cur.S {
			out.alloc[key] = shares[l.cfg.PodID] // 0 when not allocated yet
		}
		for _, st := range states {
			t, err := l.cat.Lookup(tr.Snapshot(), st.name)
			if err != nil {
				return result{}, err
			}
			out.descs[st.name] = t
		}
		return out, nil
	})
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.alloc, l.allocN, l.pods = res.alloc, res.allocN, res.pods
	l.mu.Unlock()
	for _, st := range states {
		l.apply(st, res.descs[st.name], now)
		st.mu.Lock()
		for _, r := range st.res {
			l.reshare(r, now, true)
		}
		st.mu.Unlock()
	}
	return nil
}

// nextAllocation is the leader's step. Target shares come from the
// demands (allocate). Versions are published so that the shares the pods
// apply never sum above 1, whatever the order of their heartbeats: while
// some live pod has not acknowledged the current version (its heartbeat's
// A), nothing changes, so the pods always apply one of two consecutive
// versions; in a new version a share goes down to its target at once, and
// up only into what the current version leaves unallocated (capacity freed
// by the decreases of an earlier version, applied by every pod). A shift of
// demand from one pod to another thus takes two versions, about two
// heartbeats.
func (l *Limiter) nextAllocation(cur allocation, ids []string, live map[string]map[string]demand, acks map[string]int64) (allocation, bool) {
	for _, id := range ids {
		if id != l.cfg.PodID && acks[id] < cur.N {
			return cur, false
		}
	}
	totals := map[string]float64{}
	for _, d := range live {
		for k, e := range d {
			totals[k] = max(totals[k], e.R)
		}
	}
	for k := range cur.S {
		if _, ok := totals[k]; !ok {
			totals[k] = 0 // nobody asks any more: back to equal shares
		}
	}
	equal := 1 / float64(len(ids))
	next := allocation{N: cur.N, S: map[string]map[string]float64{}}
	changed := false
	for k, total := range totals {
		old, listed := cur.S[k]
		now := func(id string) float64 {
			if !listed {
				return equal
			}
			return old[id] // 0 for a pod that joined since
		}
		d := make(map[string]float64, len(ids))
		for _, id := range ids {
			e := live[id][k]
			if e.T {
				d[id] = math.Inf(1)
			} else if total > 0 {
				d[id] = min(1, e.C*headroomFactor/total+headroomFloor)
			}
		}
		target := allocate(ids, d)
		// Decreases apply at once; increases only use what the current
		// version leaves unallocated (freed by earlier decreases, which
		// every pod has applied): sum of max(current, next) <= 1.
		slack, need := 1.0, 0.0
		for _, id := range ids {
			slack -= now(id)
			if target[id] > now(id) {
				need += target[id] - now(id)
			}
		}
		grow := 1.0
		if need > 0 {
			grow = max(0, min(1, slack/need))
		}
		shares := make(map[string]float64, len(ids))
		diff, isEqual := 0.0, true
		for _, id := range ids {
			v := target[id]
			if v > now(id) {
				v = now(id) + (v-now(id))*grow
			}
			shares[id] = v
			diff = max(diff, math.Abs(v-now(id)))
			isEqual = isEqual && math.Abs(v-equal) < 1e-9
		}
		if diff < 0.002 { // not worth a new version
			if listed {
				next.S[k] = old
			}
			continue
		}
		changed = true
		if isEqual && totals[k] == 0 {
			continue // equal shares: no need to list it
		}
		next.S[k] = shares
	}
	if len(next.S) != len(cur.S) {
		changed = true
	}
	if changed {
		next.N = cur.N + 1
	}
	return next, changed
}

// Sync runs one heartbeat now (tests and tools; Run does it periodically).
func (l *Limiter) Sync(ctx context.Context) error {
	dir, err := l.db.Dir(ctx, "throttle")
	if err != nil {
		return err
	}
	return l.tick(ctx, dir)
}
