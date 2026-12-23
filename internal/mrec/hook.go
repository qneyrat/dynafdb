package mrec

import (
	"context"
	"sync"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/types"
)

// OriginOp is the engine Origin.Op of the writes applied by the
// replicator (apply.go): the hook keeps their remote stamp and writes no
// outbox entry, so a replicated write is never replicated again.
const OriginOp = "Replication"

// replicating reports whether writes of t are replicated: an MREC (2019
// EVENTUAL) or 2017 global table with another replica. Only a map lookup
// for any other table: no read, nothing written (default mode unchanged).
func replicating(t *catalog.Table) (*globaltables.State, bool) {
	raw, ok := t.Ext[globaltables.ExtName]
	if !ok {
		return nil, false
	}
	st := decodedState(raw, t)
	if st == nil || (!st.Eventual() && !st.Legacy()) || len(st.Replicas) < 2 {
		return nil, false
	}
	return st, true
}

// shipping reports whether some replica of st other than region's own can
// still receive versions: not CREATION_FAILED (DELETING ones included,
// until they leave the state). A replicated table whose other replicas all
// failed their creation keeps stamping its writes, but appends nothing to
// its outbox: no link would ever ship or trim those entries (ship.go,
// clearOutbox). A new Create commits a CREATING replica to the descriptor,
// which every write reads with a conflict, so appending resumes for every
// write committed after it.
func shipping(st *globaltables.State, region string) bool {
	for _, rp := range st.Replicas {
		if rp.Region != region && rp.Status != globaltables.StatusCreationFailed {
			return true
		}
	}
	return false
}

// stateCache keeps the decoded state of the descriptors seen last (by
// their raw JSON: a descriptor is decoded once, not at every write).
var stateCache struct {
	sync.Mutex
	m map[string]*globaltables.State
}

func decodedState(raw []byte, t *catalog.Table) *globaltables.State {
	stateCache.Lock()
	defer stateCache.Unlock()
	if st, ok := stateCache.m[string(raw)]; ok {
		return st
	}
	if stateCache.m == nil || len(stateCache.m) > 256 {
		stateCache.m = map[string]*globaltables.State{}
	}
	st := globaltables.Get(t)
	stateCache.m[string(raw)] = st
	return st
}

// stampsKey is the Tx.Scratch key of the stamps an apply hands to the
// hook (version key -> stamp: the table and the item, as for Prefetch).
type stampsKey struct{}

func scratchStamps(tx *engine.Tx) map[string]Stamp {
	m, _ := tx.Scratch()[stampsKey{}].(map[string]Stamp)
	if m == nil {
		m = map[string]Stamp{}
		tx.Scratch()[stampsKey{}] = m
	}
	return m
}

// prefetchKey is the Tx.Scratch key of the stamp reads started by
// Prefetch (version key -> future). The version key holds the table: one
// transaction can write the same key in several tables, and each write
// must read its own table's stamp.
type prefetchKey struct{}

// Prefetch implements engine.Prefetcher: the stamp of a replicated
// table's item is read in parallel with the item (Check), not after it.
func (h hook) Prefetch(tx *engine.Tx, t *catalog.Table, key types.Item) {
	if _, ok := replicating(t); !ok {
		return
	}
	suffix, err := itemSuffix(t, key)
	if err != nil {
		return
	}
	m, _ := tx.Scratch()[prefetchKey{}].(map[string]fdb.FutureByteSlice)
	if m == nil {
		m = map[string]fdb.FutureByteSlice{}
		tx.Scratch()[prefetchKey{}] = m
	}
	vk := versionKey(t, suffix)
	m[string(vk)] = tx.Tr.Get(vk)
}

func prefetched(tx *engine.Tx, vk fdb.Key) (fdb.FutureByteSlice, bool) {
	m, _ := tx.Scratch()[prefetchKey{}].(map[string]fdb.FutureByteSlice)
	f, ok := m[string(vk)]
	if ok {
		delete(m, string(vk)) // a second write of the item in tx reads again
	}
	return f, ok
}

// counterKey is the Tx.Scratch key of the outbox user versions.
type counterKey struct{}

type hook struct{ r *Replicator }

func (h hook) Name() string { return "mrec" }

// OnMutation stamps every write of a replicated table, in its
// transaction (every write the engine reports: a DeleteItem of an item
// absent here, tombstone or not, calls no hook, so it gets no stamp and
// is not replicated: doc.go):
//
//   - a local write gets max(Clock.Now, stored stamp + 1) and the local
//     region: it is newer than every version this region holds for the
//     item, whatever the process and its clock, so a local overwrite
//     always wins against what it overwrote, and the region never gives
//     one item the same HLC twice. The key goes into the outbox (shard of
//     its partition hash, versionstamped key), unless every other replica
//     is CREATION_FAILED (shipping): the shipper sends the current version
//     later. A 2017 table's TTL deletions stay local (developer guide: not
//     replicated in 2017.11.29).
//   - a replicated write (OriginOp) keeps the stamp of the version it
//     applies and goes into no outbox.
//
// A deletion keeps its stamp as a tombstone (and an entry of the
// tombstone index, collected after the horizon: gc.go).
func (h hook) OnMutation(ctx context.Context, m *engine.Mutation) error {
	st, ok := replicating(m.Table)
	if !ok {
		return nil
	}
	t, tr := m.Table, m.Tx.Tr
	suffix, err := itemSuffix(t, m.Key)
	if err != nil {
		return err
	}
	vk := versionKey(t, suffix)
	if m.Tx.Origin.Op == OriginOp {
		if s, ok := scratchStamps(m.Tx)[string(vk)]; ok {
			s.Deleted = m.New == nil
			writeStamp(tr, t, suffix, s, h.r.now().UnixMilli())
			return nil
		}
	}
	f, ok := prefetched(m.Tx, vk)
	if !ok {
		f = tr.Get(vk)
	}
	raw, err := f.Get()
	if err != nil {
		return err
	}
	var hlc uint64
	if raw != nil {
		old, err := decodeStamp(raw)
		if err != nil {
			return err
		}
		hlc = h.r.clock.After(old.HLC)
	} else {
		hlc = h.r.clock.Now()
	}
	s := Stamp{HLC: hlc, Region: h.r.region(), Deleted: m.New == nil, Service: m.Tx.Origin.Service && m.New == nil}
	wall := m.Tx.Now.UnixMilli()
	writeStamp(tr, t, suffix, s, h.r.now().UnixMilli())
	if s.Service && st.Legacy() {
		return nil // 2017: TTL deletions are not replicated
	}
	n, _ := m.Tx.Scratch()[counterKey{}].(uint16)
	m.Tx.Scratch()[counterKey{}] = n + 1
	if shipping(st, h.r.region()) {
		sh := shardOf(suffix)
		tr.SetVersionstampedKey(fdb.Key(journalKey(t, sh, n)), journalValue(wall, suffix))
		tr.Add(tickKey(t, sh), one)
	}
	if h.r.cfg.Audit {
		writeAudit(tr, t, n, s, suffix, m.New)
	}
	return nil
}

// writeStamp stores the stamp of the item at suffix; a tombstone also
// gets its entry in the time index (now: ms).
func writeStamp(tr fdb.Transaction, t *catalog.Table, suffix []byte, s Stamp, now int64) {
	tr.Set(versionKey(t, suffix), s.encode())
	if s.Deleted {
		tr.Set(tombstoneKey(t, uint64(now), suffix), s.encode())
	}
}
