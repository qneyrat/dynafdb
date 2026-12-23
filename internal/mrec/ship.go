package mrec

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Run is the supervisor of the region's links (worker role) until ctx
// ends: every ScanEvery (and when a link is created here) it lists the
// global tables of the cell, creates the links their state asks for (one
// per other replica region, CREATING ones included: a link must exist
// before the outbox entries it needs could be trimmed; the region
// creating a replica turns its link into a backfill in Start), drops the
// links of regions no longer in the state, takes under lease the links and
// tombstone collectors nobody holds, and clears the replication data of
// tables that are no longer global.
func (r *Replicator) Run(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.bound:
	}
	var wg sync.WaitGroup
	seen := map[string]bool{} // tables seen global (name/id): checked for cleanup
	first := true
	tick := time.NewTicker(r.cfg.ScanEvery)
	defer tick.Stop()
	for {
		if err := r.scan(ctx, &wg, seen, first); err != nil && ctx.Err() == nil {
			r.cfg.Logger.Warn("mrec: supervisor scan", "err", err)
		} else {
			first = false
		}
		select {
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		case <-tick.C:
		case <-r.kickc:
		}
	}
}

func (r *Replicator) scan(ctx context.Context, wg *sync.WaitGroup, seen map[string]bool, all bool) error {
	var names []string
	start := ""
	for {
		page, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) ([]string, error) {
			n, more, err := r.cat.ListNames(tr, start, 100)
			if err != nil {
				return nil, err
			}
			if more {
				n = append(n, "") // marker
			}
			return n, nil
		})
		if err != nil {
			return err
		}
		more := len(page) > 0 && page[len(page)-1] == ""
		if more {
			page = page[:len(page)-1]
		}
		names = append(names, page...)
		if !more || len(page) == 0 {
			break
		}
		start = page[len(page)-1]
	}
	now := map[string]bool{}
	for _, name := range names {
		type view struct {
			t     *catalog.Table
			st    *globaltables.State
			repl  bool
			links map[string]*link
			data  bool
		}
		v, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (view, error) {
			t, err := r.cat.Lookup(tr, name)
			if err != nil || t == nil {
				return view{}, err
			}
			st, ok := replicating(t)
			out := view{t: t, st: st, repl: ok}
			if !ok && !all && !seen[t.Name+"/"+t.ID] {
				return out, nil
			}
			if out.links, err = readLinks(tr.Snapshot(), t); err != nil {
				return out, err
			}
			if !ok {
				for _, tag := range []byte{keys.TagReplication, keys.TagVersion} {
					kvs, err := tr.Snapshot().GetRange(spaceRange(t, tag), fdb.RangeOptions{Limit: 1}).GetSliceWithError()
					if err != nil {
						return out, err
					}
					out.data = out.data || len(kvs) > 0
				}
			}
			return out, nil
		})
		if err != nil {
			return err
		}
		if v.t == nil {
			continue
		}
		id := v.t.Name + "/" + v.t.ID
		if !v.repl {
			if v.data {
				if err := r.cleanup(ctx, v.t); err != nil {
					r.cfg.Logger.Warn("mrec: cleanup", "table", name, "err", err)
				}
			}
			continue
		}
		now[id] = true
		peers := r.svc.Config().Peers
		for _, rp := range v.st.Replicas {
			if rp.Region == r.region() || v.links[rp.Region] != nil || peers[rp.Region] == "" {
				continue
			}
			if rp.Status == globaltables.StatusDeleting || rp.Status == globaltables.StatusCreationFailed {
				continue
			}
			if err := r.ensureLink(ctx, v.t, rp.Region, v.st.Group); err != nil {
				return err
			}
			v.links[rp.Region] = &link{Target: rp.Region}
		}
		if len(v.links) == 0 && !shipping(v.st, r.region()) {
			// Every other replica failed its creation: no link, and the
			// hook appends nothing more; what the failed creations left in
			// the outbox goes.
			if err := r.clearOutbox(ctx, v.t); err != nil {
				return err
			}
		}
		for target, l := range v.links {
			rp := v.st.Replica(target)
			switch {
			case l.Phase != "" && linkStale(v.st, l):
				// The target left the group (its replica was deleted), or its
				// replica failed its creation: the link goes, so that a
				// replica created there again starts from a backfill, not
				// from this link's old cursors, and the outbox is trimmed
				// without it (a failed replica leaves CREATION_FAILED by a
				// Delete, then a Create, which pins or creates its links
				// again from the slowest cursors: links.go, Start; doc.go
				// for the Update the control plane also accepts).
				if err := r.dropStale(ctx, v.t, target); err != nil {
					return err
				}
				continue
			case rp != nil && l.Pinned && rp.Status == globaltables.StatusActive:
				if err := r.unpin(ctx, v.t, target); err != nil {
					return err
				}
			}
			r.spawn(ctx, wg, id+"/link/"+target, func(ctx context.Context) { r.runLink(ctx, v.t.Name, v.t.ID, target) })
		}
		r.spawn(ctx, wg, id+"/gc", func(ctx context.Context) { r.runGC(ctx, v.t.Name, v.t.ID) })
	}
	for id := range seen {
		if !now[id] {
			delete(seen, id)
		}
	}
	for id := range now {
		seen[id] = true
	}
	return nil
}

// ensureLink creates the live link of a replica found in the state.
func (r *Replicator) ensureLink(ctx context.Context, t0 *catalog.Table, target, group string) error {
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.table(tr, t0.Name, t0.ID)
		if err != nil || t == nil {
			return struct{}{}, err
		}
		if _, ok := replicating(t); !ok {
			return struct{}{}, nil
		}
		l, err := readLink(tr, t, target)
		if err != nil || l != nil {
			return struct{}{}, err
		}
		return struct{}{}, createLink(tr, t, &link{Target: target, Group: group, Phase: phaseLive, Created: r.now().UnixMilli()})
	})
	return err
}

// linkStale reports whether l must go, by the state st of its table: its
// target is no replica (unless l is pinned: a creation in progress
// elsewhere), or a CREATION_FAILED one (unless l was pinned after this
// region recorded that failure: FailedSince, a later attempt). A link to
// a failed replica would otherwise be shipped (and retried) forever and
// hold the outbox trim at its cursors.
func linkStale(st *globaltables.State, l *link) bool {
	rp := st.Replica(l.Target)
	switch {
	case rp == nil:
		return !l.Pinned
	case rp.Status == globaltables.StatusCreationFailed:
		return !l.Pinned || l.FailedSince != rp.Since
	}
	return false
}

// dropStale drops the link to target if, in a transaction that reads the
// descriptor, it still is stale (linkStale).
func (r *Replicator) dropStale(ctx context.Context, t0 *catalog.Table, target string) error {
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.cat.ReadForUpdate(tr, t0.Name)
		if err != nil || t == nil || t.ID != t0.ID {
			return struct{}{}, err
		}
		l, err := readLink(tr, t, target)
		if err != nil || l == nil || !linkStale(globaltables.Get(t), l) {
			return struct{}{}, err
		}
		dropLink(tr, t, target)
		return struct{}{}, nil
	})
	return err
}

// clearOutbox clears the outbox of a replicated table that has no link
// and whose other replicas all failed their creation (shipping false), in
// a transaction that reads the descriptor and the links with conflicts:
// a Create committed meanwhile (a CREATING replica: the hook appends
// again) or a link created meanwhile makes it retry, and see it.
func (r *Replicator) clearOutbox(ctx context.Context, t0 *catalog.Table) error {
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.cat.ReadForUpdate(tr, t0.Name)
		if err != nil || t == nil || t.ID != t0.ID {
			return struct{}{}, err
		}
		st, ok := replicating(t)
		if !ok || shipping(st, r.region()) {
			return struct{}{}, nil
		}
		links, err := readLinks(tr, t)
		if err != nil || len(links) > 0 {
			return struct{}{}, err
		}
		kvs, err := tr.Snapshot().GetRange(outboxRange(t), fdb.RangeOptions{Limit: 1}).GetSliceWithError()
		if err != nil || len(kvs) == 0 {
			return struct{}{}, err
		}
		tr.ClearRange(outboxRange(t))
		return struct{}{}, nil
	})
	return err
}

// unpin marks the link to target as an ordinary one (its replica is
// ACTIVE in this region's state): dropped when the replica goes.
func (r *Replicator) unpin(ctx context.Context, t0 *catalog.Table, target string) error {
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.table(tr, t0.Name, t0.ID)
		if err != nil || t == nil {
			return struct{}{}, err
		}
		l, err := readLink(tr, t, target)
		if err != nil || l == nil || !l.Pinned {
			return struct{}{}, err
		}
		l.Pinned, l.FailedSince = false, 0
		return struct{}{}, writeLink(tr, t, l)
	})
	return err
}

// cleanup clears the replication data (stamps, tombstones, outbox, links)
// of a table that is no longer global, in a transaction that checks it.
func (r *Replicator) cleanup(ctx context.Context, t0 *catalog.Table) error {
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.cat.ReadForUpdate(tr, t0.Name)
		if err != nil || t == nil || t.ID != t0.ID {
			return struct{}{}, err
		}
		if _, ok := replicating(t); ok {
			return struct{}{}, nil
		}
		for _, tag := range []byte{keys.TagReplication, keys.TagVersion, keys.TagTombstone} {
			tr.ClearRange(spaceRange(t, tag))
		}
		return struct{}{}, nil
	})
	return err
}

// spawn runs fn under key unless it already runs in this process.
func (r *Replicator) spawn(ctx context.Context, wg *sync.WaitGroup, key string, fn func(context.Context)) {
	r.mu.Lock()
	if r.running[key] != nil {
		r.mu.Unlock()
		return
	}
	cctx, cancel := context.WithCancel(ctx)
	r.running[key] = cancel
	r.mu.Unlock()
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			r.mu.Lock()
			delete(r.running, key)
			r.mu.Unlock()
			cancel()
		}()
		fn(cctx)
	}()
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// errStop ends a link's goroutine (lease held elsewhere, link or table
// gone).
var errStop = errors.New("mrec: link stopped")

// runLink ships one link while this process holds its lease.
func (r *Replicator) runLink(ctx context.Context, name, id, target string) {
	var held *lease
	poll := r.cfg.PollMin
	lastTrim := time.Time{}
	for ctx.Err() == nil {
		if r.isPaused(target) {
			sleep(ctx, r.cfg.PollMax)
			continue
		}
		n, err := r.shipOnce(ctx, name, id, target, &held)
		if errors.Is(err, errStop) {
			return
		}
		if err != nil {
			if ctx.Err() == nil {
				r.cfg.Logger.Debug("mrec: shipment", "table", name, "target", target, "err", err)
				r.m.shipErrors.WithLabelValues(target).Inc()
			}
			poll = min(max(poll*2, 50*time.Millisecond), time.Second)
			sleep(ctx, poll)
			continue
		}
		if time.Since(lastTrim) > time.Second {
			lastTrim = time.Now()
			if err := r.trim(ctx, name, id); err != nil && ctx.Err() == nil {
				r.cfg.Logger.Debug("mrec: outbox trim", "table", name, "err", err)
			}
		}
		if n == 0 {
			// Idle: wait for an append (watch on the shard ticks), or for
			// the time to renew the lease.
			r.idle(ctx, name, id, target, r.cfg.Lease/3)
		}
		poll = r.cfg.PollMin
	}
}

// idle waits until a local write appends to the outbox of the table (a
// watch on every shard tick, set in a transaction that first checks that
// nothing is pending after the link's cursors), at most max.
func (r *Replicator) idle(ctx context.Context, name, id, target string, max time.Duration) {
	ws, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) ([]fdb.FutureNil, error) {
		t, err := r.table(tr, name, id)
		if err != nil || t == nil {
			return nil, err
		}
		l, err := readLink(tr.Snapshot(), t, target)
		if err != nil || l == nil || l.Phase != phaseLive {
			return nil, err
		}
		for sh := 0; sh < Shards; sh++ {
			c, err := tr.Snapshot().Get(cursorKey(t, target, sh)).Get()
			if err != nil {
				return nil, err
			}
			kvs, err := tr.Snapshot().GetRange(entriesAfter(t, sh, c, nil), fdb.RangeOptions{Limit: 1}).GetSliceWithError()
			if err != nil || len(kvs) > 0 {
				return nil, err
			}
		}
		out := make([]fdb.FutureNil, Shards)
		for sh := range out {
			out[sh] = tr.Watch(tickKey(t, sh))
		}
		return out, nil
	})
	if err != nil || ws == nil {
		sleep(ctx, r.cfg.PollMax)
		return
	}
	woke := make(chan struct{}, Shards)
	for _, w := range ws {
		go func(w fdb.FutureNil) {
			_ = w.Get()
			woke <- struct{}{}
		}(w)
	}
	t := time.NewTimer(max)
	select {
	case <-ctx.Done():
	case <-t.C:
	case <-woke:
		r.m.wakeups.Inc()
	}
	t.Stop()
	for _, w := range ws {
		w.Cancel()
	}
}

// batch is what one shipment read: the versions to send and where the
// link resumes after them.
type batch struct {
	t        *catalog.Table
	link     *link
	inState  bool
	versions []version
	read     int // entries or items read
	cursors  map[int][]byte
	scan     []byte // backfill: next resume suffix
	scanDone bool
	empty    bool // live: every shard was read to its end
	backlog  int64
	oldest   int64
	lag      linkLag // as stored
}

// shipOnce ships one batch of a link: read (one read version), send,
// then commit the new cursors under the lease. It returns the number of
// entries or items read.
func (r *Replicator) shipOnce(ctx context.Context, name, id, target string, held **lease) (int, error) {
	if *held == nil {
		l, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (*lease, error) {
			t, err := r.table(tr, name, id)
			if err != nil || t == nil {
				return nil, err
			}
			if lk, err := readLink(tr, t, target); err != nil || lk == nil {
				return nil, err
			}
			l, ok, err := r.takeLease(tr, t, linkLease(target), nil)
			if !ok {
				return nil, err
			}
			return l, err
		})
		if err != nil {
			return 0, err
		}
		if l == nil {
			return 0, errStop
		}
		*held = l
	}
	t0 := time.Now()
	b, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (*batch, error) {
		return r.readBatch(tr, name, id, target)
	})
	tRead := time.Since(t0)
	if err != nil {
		return 0, err
	}
	if b == nil {
		return 0, errStop
	}
	if b.link.Phase == phaseStart {
		return 0, nil
	}
	if len(b.versions) > 0 {
		req := applyRequest{Table: name, Group: b.link.Group, Backfill: b.link.Phase == phaseBackfill, Versions: b.versions}
		var resp applyResponse
		start := time.Now()
		if err := r.svc.CallPeer(ctx, target, opApply, req, &resp, r.cfg.CallTimeout); err != nil {
			var pe *globaltables.PeerError
			if errors.As(err, &pe) && pe.Code == codeNotMember && !b.inState && pe.Status == http.StatusConflict {
				// The target is not (or no longer) a replica, and this
				// region's state does not list it: a pin of an abandoned
				// creation, or a replica deleted since.
				_, derr := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
					t, err := r.table(tr, name, id)
					if err != nil || t == nil {
						return struct{}{}, err
					}
					dropLink(tr, t, target)
					return struct{}{}, nil
				})
				if derr == nil {
					return 0, errStop
				}
			}
			return 0, err
		}
		r.m.shipped(target, len(b.versions), time.Since(start))
	}
	tSend := time.Since(t0)
	defer func() {
		if d := time.Since(t0); d > 200*time.Millisecond {
			r.cfg.Logger.Debug("mrec: slow shipment", "target", target, "versions", len(b.versions), "read", tRead, "send", tSend-tRead, "total", d)
		}
	}()
	lagChanged := b.backlog != b.lag.Backlog || b.oldest != b.lag.Oldest
	changed := b.read > 0 || b.scanDone || (b.link.Phase == phaseLive && b.empty && !b.link.Synced) || lagChanged
	if !changed && time.UnixMilli((*held).Expiry).Sub(r.now()) > r.cfg.Lease*2/3 {
		return 0, nil
	}
	lost := false
	_, err = fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		lost = false
		t, err := r.table(tr, name, id)
		if err != nil || t == nil {
			lost = true
			return struct{}{}, err
		}
		nl, ok, err := r.takeLease(tr, t, linkLease(target), *held)
		if err != nil {
			return struct{}{}, err
		}
		if !ok {
			lost = true
			return struct{}{}, nil
		}
		l, err := readLink(tr, t, target)
		if err != nil {
			return struct{}{}, err
		}
		if l == nil || l.Created != b.link.Created {
			lost = true
			return struct{}{}, nil
		}
		*held = nl
		switch l.Phase {
		case phaseBackfill:
			l.Scan = b.scan
			if b.scanDone {
				l.Phase, l.Scan = phaseLive, nil
			}
			return struct{}{}, writeLink(tr, t, l)
		case phaseLive:
			for sh, c := range b.cursors {
				tr.Set(cursorKey(t, target, sh), c)
			}
			if lagChanged {
				lg, _ := json.Marshal(linkLag{Backlog: b.backlog, Oldest: b.oldest})
				tr.Set(lagKey(t, target), lg)
			}
			if b.empty && !l.Synced {
				l.Synced = true
				return struct{}{}, writeLink(tr, t, l)
			}
		}
		return struct{}{}, nil
	})
	if err != nil {
		return 0, err
	}
	if lost {
		*held = nil
		return 0, errStop
	}
	r.m.setBacklog(name, target, b.backlog, b.oldest, r.now())
	return b.read, nil
}

// readBatch reads the next batch of a link (nil when the link or its
// table is gone).
func (r *Replicator) readBatch(tr fdb.ReadTransaction, name, id, target string) (*batch, error) {
	t, err := r.table(tr, name, id)
	if err != nil || t == nil {
		return nil, err
	}
	tr = tr.Snapshot()
	l, err := readLink(tr, t, target)
	if err != nil || l == nil {
		return nil, err
	}
	b := &batch{t: t, link: l}
	if raw, err := tr.Get(lagKey(t, target)).Get(); err != nil {
		return nil, err
	} else if raw != nil {
		_ = json.Unmarshal(raw, &b.lag)
	}
	if st := globaltables.Get(t); st != nil && st.Replica(target) != nil {
		b.inState = true
	}
	switch l.Phase {
	case phaseStart:
		return b, nil
	case phaseBackfill:
		return b, r.readBackfill(tr, b)
	}
	return b, r.readLive(tr, b)
}

// readBackfill reads one page of items from the link's resume point, with
// their stamps (zero for items written before the table became global).
func (r *Replicator) readBackfill(tr fdb.ReadTransaction, b *batch) error {
	t := b.t
	space := keys.ItemSpace(t.Prefix)
	begin := append(append([]byte(nil), space...), b.link.Scan...)
	end, _ := keys.Strinc(space)
	var recs []engine.ItemRecord
	res, err := engine.ScanItems(tr, t, engine.RangeOptions{Begin: begin, End: end, Limit: r.cfg.BackfillItems, MaxBytes: r.cfg.BatchBytes, Snapshot: true},
		func(rec engine.ItemRecord) (bool, error) {
			recs = append(recs, rec)
			return true, nil
		})
	if err != nil {
		return err
	}
	futs := make([]fdb.FutureByteSlice, len(recs))
	for i, rec := range recs {
		futs[i] = tr.Get(versionKey(t, rec.Prefix[len(t.Prefix)+1:]))
	}
	for i, rec := range recs {
		raw, err := futs[i].Get()
		if err != nil {
			return err
		}
		s := Stamp{}
		if raw != nil {
			if s, err = decodeStamp(raw); err != nil {
				return err
			}
		}
		b.versions = append(b.versions, version{Key: types.EncodeItem(keyOnly(t.KeySchema, rec.Item)), Item: types.EncodeItem(rec.Item), Stamp: s.encode()})
	}
	b.read = len(recs)
	if res.More {
		b.scan = res.ResumeBegin[len(space):]
	} else {
		b.scanDone = true
	}
	return nil
}

type entry struct {
	shard  int
	vs     []byte
	suffix []byte
	wall   int64
}

// readLive reads the outbox entries after the link's cursors (every shard
// in parallel), then the current version of each key written (its item
// and stamp at this read version: several writes of one key are sent
// once, as the latest; the order per key is kept since a key stays in one
// shard and its versions only grow).
func (r *Replicator) readLive(tr fdb.ReadTransaction, b *batch) error {
	t, target := b.t, b.link.Target
	legacy := globaltables.Get(t).Legacy()
	cs := make([][]byte, Shards)
	for sh := 0; sh < Shards; sh++ {
		raw, err := tr.Get(cursorKey(t, target, sh)).Get()
		if err != nil {
			return err
		}
		cs[sh] = raw
	}
	rrs := make([]fdb.RangeResult, Shards)
	for sh := 0; sh < Shards; sh++ {
		rrs[sh] = tr.GetRange(entriesAfter(t, sh, cs[sh], nil), fdb.RangeOptions{Limit: r.cfg.ShardEntries, Mode: fdb.StreamingModeWantAll})
	}
	var ents []entry
	b.empty = true
	b.cursors = map[int][]byte{}
	for sh := 0; sh < Shards; sh++ {
		kvs, err := rrs[sh].GetSliceWithError()
		if err != nil {
			return err
		}
		if len(kvs) >= r.cfg.ShardEntries {
			b.empty = false
		}
		for _, kv := range kvs {
			vs, err := entryVS(t, sh, kv.Key)
			if err != nil {
				return err
			}
			wall, suffix, err := decodeJournalValue(kv.Value)
			if err != nil {
				return err
			}
			ents = append(ents, entry{shard: sh, vs: vs, suffix: suffix, wall: wall})
		}
	}
	// Current versions of the distinct keys.
	idx := map[string]int{}
	var suffixes [][]byte
	for _, e := range ents {
		if _, ok := idx[string(e.suffix)]; !ok {
			idx[string(e.suffix)] = len(suffixes)
			suffixes = append(suffixes, e.suffix)
		}
	}
	futs := make([]fdb.FutureByteSlice, len(suffixes))
	klist := make([]types.Item, len(suffixes))
	for i, s := range suffixes {
		futs[i] = tr.Get(versionKey(t, s))
		k, err := decodeSuffix(t, s)
		if err != nil {
			return err
		}
		klist[i] = k
	}
	items, err := engine.ReadItems(tr, t, klist)
	if err != nil {
		return err
	}
	type cur struct {
		v    *version
		size int
		sent bool
	}
	curs := make([]cur, len(suffixes))
	for i := range suffixes {
		raw, err := futs[i].Get()
		if err != nil {
			return err
		}
		if raw == nil {
			continue // stamp gone (table left the group meanwhile): nothing to send
		}
		s, err := decodeStamp(raw)
		if err != nil {
			return err
		}
		if s.Service && legacy {
			continue // 2017: a TTL deletion stays local (also when it replaced a write not shipped yet)
		}
		v := &version{Key: types.EncodeItem(klist[i]), Stamp: s.encode()}
		if !s.Deleted {
			if items[i].Item == nil {
				continue // cannot happen: a live stamp without its item
			}
			v.Item = types.EncodeItem(items[i].Item)
		}
		curs[i] = cur{v: v, size: len(v.Item) + len(v.Key)}
	}
	// Ship in shard order, within the byte budget; a shard's cursor stops
	// at its last entry shipped.
	bytes := 0
	full := false
	pending := map[int]bool{}
	for _, e := range ents {
		if full {
			b.empty = false
			pending[e.shard] = true
			continue
		}
		if pending[e.shard] {
			continue
		}
		c := &curs[idx[string(e.suffix)]]
		if c.v != nil && !c.sent {
			if bytes > 0 && bytes+c.size > r.cfg.BatchBytes {
				full = true
				b.empty = false
				pending[e.shard] = true
				continue
			}
			bytes += c.size
			c.sent = true
			b.versions = append(b.versions, *c.v)
		}
		b.cursors[e.shard] = e.vs
		b.read++
	}
	// Lag left after this batch: entries read but not shipped, and the
	// oldest of them (a lower bound when a shard was full).
	for _, e := range ents {
		if c, ok := b.cursors[e.shard]; ok && !vsLess(c, e.vs) {
			continue
		}
		b.backlog++
		if b.oldest == 0 || e.wall < b.oldest {
			b.oldest = e.wall
		}
	}
	return nil
}

// trim clears the outbox entries every link of the table has shipped.
// The cursors are read without conflict (they only move forward, and a
// new link starts at the slowest existing cursors: never below what is
// cleared here), the links with one (a link created or dropped meanwhile
// makes the trim retry). Its retries are bounded (1 s): a trim skipped
// is done by the next one.
func (r *Replicator) trim(ctx context.Context, name, id string) error {
	ctx = fdbx.WithRetryDeadline(ctx, time.Now().Add(time.Second))
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.table(tr, name, id)
		if err != nil || t == nil {
			return struct{}{}, err
		}
		links, err := readLinks(tr, t)
		if err != nil || len(links) == 0 {
			return struct{}{}, err
		}
		cur, err := readCursors(tr.Snapshot(), t)
		if err != nil {
			return struct{}{}, err
		}
		for sh := 0; sh < Shards; sh++ {
			var low []byte
			for target := range links {
				cs := cur[target]
				if cs == nil || cs[sh] == nil || len(cs[sh]) == 0 {
					low = nil
					break
				}
				if low == nil || vsLess(cs[sh], low) {
					low = cs[sh]
				}
			}
			if low == nil {
				continue
			}
			p := shardPrefix(t, sh)
			end := append(append(append([]byte(nil), p...), low...), 0)
			tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(p), End: fdb.Key(end)})
		}
		return struct{}{}, nil
	})
	return err
}
