package mrec

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// A link ships the versions of one table from this region to one target
// region. Phases:
//
//	start     created by Start (the region creating a replica): the other
//	          writing regions pin their own link to the target first
//	backfill  fuzzy copy of the table, by pages of items (with their stamps)
//	live      outbox: versions of the keys written here, in order per shard
const (
	phaseStart    = "start"
	phaseBackfill = "backfill"
	phaseLive     = "live"
)

type link struct {
	Target string `json:"target"`
	Group  string `json:"group"`
	Phase  string `json:"phase"`
	// Scan is where the backfill resumes (nil: from the first item).
	Scan []byte `json:"scan,omitempty"`
	// Synced is set once a live shipment found the outbox empty.
	Synced bool `json:"synced,omitempty"`
	// Pinned: created on a peer's request (opLink) before the target is a
	// replica in this region's state.
	Pinned bool `json:"pinned,omitempty"`
	// FailedSince, on a pinned link, is the Since of the target's
	// CREATION_FAILED replica in this region's state when the pin was
	// asked (0: none): the pin is then for a later attempt (this region
	// missed the state without that replica) and the supervisor keeps it.
	// Any other link to a CREATION_FAILED replica is dropped (ship.go,
	// linkStale). Absent from links written before it: such a pin goes
	// with its failed replica.
	FailedSince int64 `json:"failedSince,omitempty"`
	Created     int64 `json:"created"`
	// Since is the Since of the target's replica (State) when Start made
	// the link: a replica created again (another Since) needs a new
	// backfill even if a link to its region is left from before.
	Since int64 `json:"since,omitempty"`
	// Drain is the versionstamp up to which Drain waits (nil: no drain).
	Drain []byte `json:"drain,omitempty"`
}

// linkLag is the last lag measured by a link's shipper (lagKey): records
// pending (read but not shipped yet: a lower bound when a shard is
// behind by more than one read) and the wall time (ms) of the oldest.
type linkLag struct {
	Backlog int64 `json:"backlog,omitempty"`
	Oldest  int64 `json:"oldest,omitempty"`
}

func readLink(tr fdb.ReadTransaction, t *catalog.Table, target string) (*link, error) {
	raw, err := tr.Get(linkKey(t, target)).Get()
	if err != nil || raw == nil {
		return nil, err
	}
	var l link
	if err := json.Unmarshal(raw, &l); err != nil {
		return nil, err
	}
	return &l, nil
}

func writeLink(tr fdb.Transaction, t *catalog.Table, l *link) error {
	b, err := json.Marshal(l)
	if err != nil {
		return err
	}
	tr.Set(linkKey(t, l.Target), b)
	return nil
}

// readLinks returns every link of t, by target.
func readLinks(tr fdb.ReadTransaction, t *catalog.Table) (map[string]*link, error) {
	kvs, err := tr.GetRange(linkRange(t), fdb.RangeOptions{}).GetSliceWithError()
	if err != nil {
		return nil, err
	}
	out := map[string]*link{}
	for _, kv := range kvs {
		var l link
		if err := json.Unmarshal(kv.Value, &l); err != nil {
			return nil, err
		}
		out[l.Target] = &l
	}
	return out, nil
}

// readCursors returns the cursors of every link: target -> shard ->
// versionstamp (nil: from the start of the outbox).
func readCursors(tr fdb.ReadTransaction, t *catalog.Table) (map[string][][]byte, error) {
	kvs, err := tr.GetRange(cursorRange(t), fdb.RangeOptions{}).GetSliceWithError()
	if err != nil {
		return nil, err
	}
	out := map[string][][]byte{}
	base := repl(t, subCursor)
	for _, kv := range kvs {
		rest := kv.Key[len(base):]
		target, n, err := keys.DecodeS(rest)
		if err != nil {
			return nil, err
		}
		shard, _, err := keys.DecodeUint(rest[n:])
		if err != nil || shard >= Shards {
			return nil, errors.New("mrec: bad cursor key")
		}
		cs := out[target]
		if cs == nil {
			cs = make([][]byte, Shards)
			out[target] = cs
		}
		cs[shard] = kv.Value
	}
	return out, nil
}

func vsLess(a, b []byte) bool { return bytes.Compare(a, b) < 0 }

// createLink stores a new link to target with the cursors of the slowest
// existing link (shard by shard; the start of the outbox when there is
// none): nothing the other links still need is skipped, so a pinned link
// covers every local write the region creating the replica may not have
// received yet (links.go, Start). The cursors are read with conflicts:
// a concurrent trim (gc.go) retries.
func createLink(tr fdb.Transaction, t *catalog.Table, l *link) error {
	cur, err := readCursors(tr, t)
	if err != nil {
		return err
	}
	links, err := readLinks(tr, t)
	if err != nil {
		return err
	}
	low := make([][]byte, Shards)
	first := true
	for target := range links {
		cs := cur[target]
		for sh := 0; sh < Shards; sh++ {
			var c []byte
			if cs != nil {
				c = cs[sh]
			}
			if first || vsLess(c, low[sh]) {
				low[sh] = c
			}
		}
		first = false
	}
	for sh := 0; sh < Shards; sh++ {
		tr.Set(cursorKey(t, l.Target, sh), append([]byte{}, low[sh]...))
	}
	return writeLink(tr, t, l)
}

// repinLink saves l with, for each shard, the lower of its cursor and the
// slowest cursor of the table's other links.
func repinLink(tr fdb.Transaction, t *catalog.Table, l *link) error {
	cur, err := readCursors(tr, t)
	if err != nil {
		return err
	}
	links, err := readLinks(tr, t)
	if err != nil {
		return err
	}
	own := cur[l.Target]
	for sh := 0; sh < Shards; sh++ {
		var low []byte
		if own != nil {
			low = own[sh]
		}
		for target := range links {
			if target == l.Target {
				continue
			}
			var c []byte
			if cs := cur[target]; cs != nil {
				c = cs[sh]
			}
			if vsLess(c, low) {
				low = c
			}
		}
		tr.Set(cursorKey(t, l.Target, sh), append([]byte{}, low...))
	}
	return writeLink(tr, t, l)
}

// dropLink removes a link, its cursors and its lease.
func dropLink(tr fdb.Transaction, t *catalog.Table, target string) {
	tr.Clear(linkKey(t, target))
	b := cursorPrefix(t, target)
	e, _ := keys.Strinc(b)
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	tr.Clear(leaseKey(t, linkLease(target)))
	tr.Clear(lagKey(t, target))
}

func linkLease(target string) string { return "link/" + target }

// lease is a link (or collector) held by one process: its renewals and
// its cursors commit only while it holds it (owner, epoch, not expired).
type lease struct {
	Owner  string `json:"owner"`
	Epoch  int64  `json:"epoch"`
	Expiry int64  `json:"expiry"` // Unix ms
}

func readLease(tr fdb.ReadTransaction, t *catalog.Table, name string) (*lease, error) {
	raw, err := tr.Get(leaseKey(t, name)).Get()
	if err != nil || raw == nil {
		return nil, err
	}
	var l lease
	return &l, json.Unmarshal(raw, &l)
}

// takeLease takes (or renews) name for owner; ok false when another
// process holds it.
func (r *Replicator) takeLease(tr fdb.Transaction, t *catalog.Table, name string, held *lease) (*lease, bool, error) {
	cur, err := readLease(tr, t, name)
	if err != nil {
		return nil, false, err
	}
	now := r.now().UnixMilli()
	switch {
	case cur == nil:
		cur = &lease{Owner: r.cfg.Owner, Epoch: 1}
	case held != nil:
		if cur.Owner != held.Owner || cur.Epoch != held.Epoch || cur.Expiry < now {
			return nil, false, nil // lost
		}
	case cur.Owner == r.cfg.Owner && cur.Expiry >= now:
	case cur.Expiry < now:
		cur = &lease{Owner: r.cfg.Owner, Epoch: cur.Epoch + 1}
	default:
		return nil, false, nil
	}
	cur.Expiry = now + r.cfg.Lease.Milliseconds()
	b, err := json.Marshal(cur)
	if err != nil {
		return nil, false, err
	}
	tr.Set(leaseKey(t, name), b)
	return cur, true, nil
}

// table reads the local table of spec (nil when it is gone or another
// table now has the name).
func (r *Replicator) table(tr fdb.ReadTransaction, name, id string) (*catalog.Table, error) {
	t, err := r.cat.Lookup(tr, name)
	if err != nil || t == nil || (id != "" && t.ID != id) {
		return nil, err
	}
	return t, nil
}

type linkRequest struct {
	Table  string `json:"table"`
	Group  string `json:"group"`
	Target string `json:"target"`
}

// Start implements globaltables.Replicator (called by the replica
// creation job of this region, the source, once the replica table exists
// in Target, then at every step until Progress reports ready). First
// call: a link in phase start. Then every other region of the group that
// accepts writes (ACTIVE or UPDATING here) pins its own link to Target
// (opLink); only when all have answered does the backfill begin. A write
// of region B that reached this region after the backfill read its key
// is then shipped by B's pinned link, whose cursors are those of B's
// slowest link at pin time (createLink): B's writes not yet applied here.
func (r *Replicator) Start(ctx context.Context, spec globaltables.ReplicaSpec) error {
	if err := r.ready(); err != nil {
		return err
	}
	type res struct {
		phase string
		pins  []string
	}
	got, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (res, error) {
		t, err := r.table(tr, spec.Table, spec.TableID)
		if err != nil || t == nil {
			return res{}, err
		}
		l, err := readLink(tr, t, spec.Target)
		if err != nil {
			return res{}, err
		}
		st := globaltables.Get(t)
		var since int64
		if rp := st.Replica(spec.Target); rp != nil {
			since = rp.Since
		}
		if l == nil {
			l = &link{Target: spec.Target, Group: spec.Group, Phase: phaseStart, Created: r.now().UnixMilli(), Since: since}
			if err := createLink(tr, t, l); err != nil {
				return res{}, err
			}
		} else if l.Since != since || l.Group != spec.Group {
			// A link left from before (pinned for an earlier attempt, or
			// the live link of a replica since deleted and now created
			// again): this replica needs its own backfill. Its cursors stay
			// (everything before them is in the table the backfill reads),
			// or go back to the slowest link's.
			l.Phase, l.Pinned, l.FailedSince, l.Scan, l.Synced, l.Since, l.Group, l.Drain = phaseStart, false, 0, nil, false, since, spec.Group, nil
			if err := repinLink(tr, t, l); err != nil {
				return res{}, err
			}
		}
		out := res{phase: l.Phase}
		if st != nil {
			for _, rp := range st.Replicas {
				if rp.Region != r.region() && rp.Region != spec.Target && (rp.Status == globaltables.StatusActive || rp.Status == globaltables.StatusUpdating) {
					out.pins = append(out.pins, rp.Region)
				}
			}
		}
		return out, nil
	})
	if err != nil || got.phase != phaseStart {
		return err
	}
	for _, p := range got.pins {
		if err := r.svc.CallPeer(ctx, p, opLink, linkRequest{Table: spec.Table, Group: spec.Group, Target: spec.Target}, nil, r.cfg.CallTimeout); err != nil {
			return err
		}
	}
	_, err = fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.table(tr, spec.Table, spec.TableID)
		if err != nil || t == nil {
			return struct{}{}, err
		}
		l, err := readLink(tr, t, spec.Target)
		if err != nil || l == nil || l.Phase != phaseStart {
			return struct{}{}, err
		}
		l.Phase = phaseBackfill
		return struct{}{}, writeLink(tr, t, l)
	})
	r.kick()
	return err
}

// serveLink pins a link to req.Target (opLink), live from the cursors of
// the slowest existing link. Idempotent.
func (r *Replicator) serveLink(ctx context.Context, caller string, body []byte) (any, error) {
	var req linkRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	if req.Target == r.region() {
		return nil, globaltables.NewPeerError(http.StatusBadRequest, "BadRequest", "link to self")
	}
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.target(tr, req.Table, req.Group)
		if err != nil {
			return struct{}{}, err
		}
		l, err := readLink(tr, t, req.Target)
		if err != nil {
			return struct{}{}, err
		}
		// A pin asked while this region's state still has the target
		// CREATION_FAILED is for a later attempt: the creating region
		// deleted that replica (a Create is refused while it is there), and
		// the state without it has not reached this region yet.
		var failed int64
		if rp := globaltables.Get(t).Replica(req.Target); rp != nil && rp.Status == globaltables.StatusCreationFailed {
			failed = rp.Since
		}
		if l != nil {
			// A link left from an earlier replica of that region: its
			// cursors may be ahead of what the creating region has received
			// from here; bring them back to the slowest link's.
			l.Pinned, l.Group, l.FailedSince = true, req.Group, failed
			return struct{}{}, repinLink(tr, t, l)
		}
		return struct{}{}, createLink(tr, t, &link{Target: req.Target, Group: req.Group, Phase: phaseLive, Pinned: true, FailedSince: failed, Created: r.now().UnixMilli()})
	})
	if err != nil {
		return nil, err
	}
	r.kick()
	return struct{}{}, nil
}

// Progress implements globaltables.Replicator: the share of the hash
// space the backfill has read, and ready once the link is live and found
// the outbox empty.
func (r *Replicator) Progress(ctx context.Context, spec globaltables.ReplicaSpec) (int, bool, error) {
	if err := r.ready(); err != nil {
		return 0, false, err
	}
	l, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (*link, error) {
		t, err := r.table(tr, spec.Table, spec.TableID)
		if err != nil || t == nil {
			return nil, err
		}
		return readLink(tr, t, spec.Target)
	})
	if err != nil || l == nil {
		return 0, false, err
	}
	switch l.Phase {
	case phaseStart:
		return 0, false, nil
	case phaseBackfill:
		return scanPercent(l.Scan), false, nil
	}
	return 100, l.Synced, nil
}

// scanPercent is the share of the 32-bit partition hash space before the
// resume point of a backfill (an item suffix: its first 4 bytes are the
// partition hash).
func scanPercent(scan []byte) int {
	if len(scan) < 4 {
		return 0
	}
	return int(uint64(binary.BigEndian.Uint32(scan[:4])) * 100 >> 32)
}

// Drain implements globaltables.Replicator: done once every outbox entry
// committed before the first call has been shipped to Target.
func (r *Replicator) Drain(ctx context.Context, spec globaltables.ReplicaSpec) (bool, error) {
	if err := r.ready(); err != nil {
		return false, err
	}
	return fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (bool, error) {
		t, err := r.table(tr, spec.Table, spec.TableID)
		if err != nil || t == nil {
			return true, err
		}
		l, err := readLink(tr, t, spec.Target)
		if err != nil || l == nil {
			return true, err
		}
		if l.Drain == nil {
			rv, err := tr.GetReadVersion().Get()
			if err != nil {
				return false, err
			}
			l.Drain = drainStamp(rv)
			return false, writeLink(tr, t, l)
		}
		cur, err := readCursors(tr, t)
		if err != nil {
			return false, err
		}
		for sh := 0; sh < Shards; sh++ {
			var c []byte
			if cs := cur[spec.Target]; cs != nil {
				c = cs[sh]
			}
			kvs, err := tr.Snapshot().GetRange(entriesAfter(t, sh, c, l.Drain), fdb.RangeOptions{Limit: 1}).GetSliceWithError()
			if err != nil {
				return false, err
			}
			if len(kvs) > 0 {
				return false, nil
			}
		}
		return true, nil
	})
}

// drainStamp is the first versionstamp after every commit at or before
// read version rv.
func drainStamp(rv int64) []byte {
	b := make([]byte, 12)
	v := uint64(rv + 1)
	for i := 7; i >= 0; i-- {
		b[i] = byte(v)
		v >>= 8
	}
	return b
}

// Stop implements globaltables.Replicator: the link is dropped (cursors,
// lease); its shipper stops at its next step.
func (r *Replicator) Stop(ctx context.Context, spec globaltables.ReplicaSpec) error {
	if err := r.ready(); err != nil {
		return err
	}
	_, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		t, err := r.table(tr, spec.Table, spec.TableID)
		if err != nil || t == nil {
			return struct{}{}, err
		}
		dropLink(tr, t, spec.Target)
		return struct{}{}, nil
	})
	return err
}

// Lag implements globaltables.Replicator: the backlog last measured by
// the link's shipper (records pending, capped; age of the oldest).
func (r *Replicator) Lag(ctx context.Context, spec globaltables.ReplicaSpec) (globaltables.Lag, error) {
	if err := r.ready(); err != nil {
		return globaltables.Lag{}, err
	}
	l, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (*linkLag, error) {
		t, err := r.table(tr, spec.Table, spec.TableID)
		if err != nil || t == nil {
			return nil, err
		}
		raw, err := tr.Get(lagKey(t, spec.Target)).Get()
		if err != nil || raw == nil {
			return nil, err
		}
		var lg linkLag
		return &lg, json.Unmarshal(raw, &lg)
	})
	if err != nil || l == nil {
		return globaltables.Lag{}, err
	}
	out := globaltables.Lag{Records: l.Backlog}
	if l.Oldest > 0 {
		out.Age = r.now().Sub(time.UnixMilli(l.Oldest))
	}
	return out, nil
}
