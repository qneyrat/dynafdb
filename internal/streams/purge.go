package streams

import (
	"bytes"
	"context"
	"encoding/json"
	"math/big"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Purge job (plan §4.6).
const (
	// KindPurge trims records older than the retention, drops expired
	// generations and streams, and splits hot streams.
	KindPurge = "streams.purge"
	// PurgeEvery is the period of the purge job.
	PurgeEvery = time.Minute
)

type purgeState struct {
	Table   string `json:"table,omitempty"`   // table being purged ("" before the first)
	Orphans bool   `json:"orphans,omitempty"` // phase 2: store entries of dropped tables
	After   string `json:"after,omitempty"`   // phase 2: last table ID looked at
}

// PurgeHandler is the handler of KindPurge jobs. One step handles one
// table: for every shard it finds, by bisection over the versionstamps,
// the first record younger than the retention and clears everything
// before it with one ClearRange, recording the trim point
// (TrimmedDataAccessException). Generations closed for longer than the
// retention are cleared whole and removed from the state, with the
// streams disabled for longer than that. A shard that received more than
// SplitThreshold records in the last complete minute doubles the shard
// count of its stream (Split). A last phase forgets the boundaries of
// dropped tables.
func (s *Service) PurgeHandler() jobs.Handler {
	return jobs.Handler{Step: func(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		var ps purgeState
		if len(task.State) > 0 {
			if err := json.Unmarshal(task.State, &ps); err != nil {
				return jobs.Step{}, err
			}
		}
		step := func(ps purgeState) (jobs.Step, error) {
			raw, err := json.Marshal(ps)
			return jobs.Step{State: raw}, err
		}
		snap := tr.Snapshot()
		if ps.Orphans {
			ids, err := s.store.tableIDsAfter(snap, ps.After, 50)
			if err != nil {
				return jobs.Step{}, err
			}
			for _, id := range ids {
				name, err := s.cat.TableByID(snap, id)
				if err != nil {
					return jobs.Step{}, err
				}
				if name == "" {
					// Kept for the retention after DeleteTable (records.go).
					if err := s.dropOrphan(tr, id); err != nil {
						return jobs.Step{}, err
					}
				}
			}
			if len(ids) < 50 {
				return jobs.Step{Done: true}, nil
			}
			return step(purgeState{Orphans: true, After: ids[len(ids)-1]})
		}
		// Tables without streams are skipped cheaply (cached
		// descriptors); one table with streams is purged per step.
		names, more, err := s.cat.ListNames(snap, ps.Table, purgeScan)
		if err != nil {
			return jobs.Step{}, err
		}
		for _, name := range names {
			t, err := s.cat.Lookup(snap, name)
			if err != nil {
				return jobs.Step{}, err
			}
			if t == nil || t.Ext[ExtName] == nil {
				continue
			}
			if err := s.PurgeTable(tr, name); err != nil {
				return jobs.Step{}, err
			}
			return step(purgeState{Table: name})
		}
		if !more {
			return step(purgeState{Orphans: true})
		}
		return step(purgeState{Table: names[len(names)-1]})
	}}
}

const (
	// purgeScan is the number of table names a purge step looks at.
	purgeScan = 100
	// purgeParallel bounds the shards purged at once.
	purgeParallel = 64
)

// PurgeTable runs the purge of one table in tr (see PurgeHandler).
func (s *Service) PurgeTable(tr fdb.Transaction, name string) error {
	snap := tr.Snapshot()
	t, err := s.cat.Lookup(snap, name)
	if err != nil || t == nil || !t.Active() {
		return err
	}
	st, err := ReadState(t)
	if err != nil || len(st.Streams) == 0 {
		return err
	}
	now := s.cfg.Now()
	cutoff := now.Add(-s.cfg.Retention)
	prefix := st.recPrefix(t)
	expired := map[uint64]bool{}
	type shardRef struct {
		gen   uint64
		shard int
	}
	var todo []shardRef
	for _, stream := range st.Streams {
		for _, g := range stream.Gens {
			if g.Closed && g.ClosedAt.Before(cutoff) {
				b, e := keys.StreamGenRange(prefix, g.Num)
				tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
				s.store.clearGen(tr, t.ID, g.Num)
				expired[g.Num] = true
				continue
			}
			for i := 0; i < g.Shards; i++ {
				todo = append(todo, shardRef{g.Num, i})
			}
		}
	}
	// Shards are purged in parallel (a transaction may be used by several
	// goroutines): a bisection is a few dozen dependent reads, so the
	// step's latency stays that of one shard.
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
		sem   = make(chan struct{}, purgeParallel)
	)
	for _, ref := range todo {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			if err := s.purgeShard(tr, t.ID, prefix, ref.gen, ref.shard, cutoff.UnixMilli()); err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	split, err := s.hot(tr, t, st, now)
	if err != nil {
		return err
	}
	dropStream := func(x *Stream) bool {
		if x.Enabled() || !x.Disabled.Before(cutoff) {
			return false
		}
		for _, g := range x.Gens {
			if !expired[g.Num] {
				return false
			}
		}
		return true
	}
	changed := split
	for _, x := range st.Streams {
		if dropStream(x) {
			changed = true
		}
	}
	if len(expired) > 0 {
		changed = true
	}
	if !changed {
		return nil
	}
	_, err = s.cat.MutateTx(tr, name, func(tr fdb.Transaction, t *catalog.Table) error {
		st, err := ReadState(t)
		if err != nil {
			return err
		}
		kept := st.Streams[:0]
		for _, x := range st.Streams {
			gens := x.Gens[:0]
			for _, g := range x.Gens {
				if !expired[g.Num] {
					gens = append(gens, g)
				}
			}
			x.Gens = gens
			if !dropStream(x) && !(len(x.Gens) == 0 && !x.Enabled()) {
				kept = append(kept, x)
			}
		}
		st.Streams = kept
		if err := t.SetExt(ExtName, st); err != nil {
			return err
		}
		if split {
			if err := s.splitTx(tr, t); err != nil && err != ErrMaxShards && err != ErrNoStream {
				return err
			}
		}
		return nil
	})
	return err
}

// purgeShard clears the records of a shard older than cutoffMs.
func (s *Service) purgeShard(tr fdb.Transaction, tableID string, prefix []byte, gen uint64, shard int, cutoffMs int64) error {
	snap := tr.Snapshot()
	young, last, err := s.firstSince(snap, prefix, gen, shard, cutoffMs)
	if err != nil || last == nil {
		return err // nothing older than the cutoff
	}
	var cut keys.Versionstamp
	if young != nil {
		cut = young.vs
	} else {
		// Everything is old: cut after the last record.
		next, ok := nextVS(last.vs)
		if !ok {
			return nil
		}
		cut = next
	}
	begin, _ := keys.StreamShardRange(prefix, gen, uint64(shard))
	cutKey := keys.StreamRecordPrefix(prefix, gen, uint64(shard), cut)
	if bytes.Compare(cutKey, begin) <= 0 {
		return nil
	}
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(cutKey)})
	old, err := s.store.readTrim(snap, tableID, gen, shard)
	if err != nil {
		return err
	}
	if bytes.Compare(cut[:], old[:]) > 0 {
		tr.Set(s.store.trimKey(tableID, gen, shard), cut[:])
	}
	return nil
}

// firstSince returns the first record of a shard written at ms or later, nil
// when there is none, by bisection over the versionstamps: records are ordered
// by commit, hence by time. last is the last record of the shard when older
// records exist, nil otherwise.
func (s *Service) firstSince(tr fdb.ReadTransaction, prefix []byte, gen uint64, shard int, ms int64) (since, last *recordRef, err error) {
	begin, end := keys.StreamShardRange(prefix, gen, uint64(shard))
	first, err := firstRecord(tr, prefix, begin, end)
	if err != nil || first == nil || first.ms >= ms {
		return first, nil, err
	}
	if last, err = lastRecord(tr, prefix, begin, end); err != nil || last == nil {
		return nil, nil, err
	}
	if last.ms < ms {
		return nil, last, nil
	}
	// Records at lo are old, the first record >= hi is not; stop when
	// hi = lo + 1.
	lo, hi := vsInt(first.vs), vsInt(last.vs)
	one := big.NewInt(1)
	mid := new(big.Int)
	for new(big.Int).Sub(hi, lo).Cmp(one) > 0 {
		mid.Add(lo, hi).Rsh(mid, 1)
		r, err := firstRecord(tr, prefix, keys.StreamRecordPrefix(prefix, gen, uint64(shard), intVS(mid)), end)
		if err != nil {
			return nil, nil, err
		}
		if r != nil && r.ms < ms {
			lo.Set(mid)
		} else {
			hi.Set(mid)
		}
	}
	since, err = firstRecord(tr, prefix, keys.StreamRecordPrefix(prefix, gen, uint64(shard), intVS(hi)), end)
	return since, last, err
}

type recordRef struct {
	vs keys.Versionstamp
	ms int64
}

// firstRecord returns the first record whose first chunk is in [begin,
// end).
func firstRecord(tr fdb.ReadTransaction, prefix []byte, begin, end []byte) (*recordRef, error) {
	for {
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Limit: 1}).GetSliceWithError()
		if err != nil || len(kvs) == 0 {
			return nil, err
		}
		_, _, vs, chunk, err := keys.DecodeStreamKey(prefix, kvs[0].Key)
		if err != nil {
			return nil, err
		}
		if chunk != 0 {
			begin = append(append([]byte(nil), kvs[0].Key...), 0)
			continue
		}
		ms, err := recordTime(kvs[0].Value)
		if err != nil {
			return nil, err
		}
		return &recordRef{vs, ms}, nil
	}
}

// lastRecord returns the last record of [begin, end).
func lastRecord(tr fdb.ReadTransaction, prefix []byte, begin, end []byte) (*recordRef, error) {
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Limit: 1, Reverse: true}).GetSliceWithError()
	if err != nil || len(kvs) == 0 {
		return nil, err
	}
	gen, shard, vs, _, err := keys.DecodeStreamKey(prefix, kvs[0].Key)
	if err != nil {
		return nil, err
	}
	return firstRecord(tr, prefix, keys.StreamRecordPrefix(prefix, gen, shard, vs), end)
}

func vsInt(vs keys.Versionstamp) *big.Int { return new(big.Int).SetBytes(vs[:]) }

func intVS(n *big.Int) keys.Versionstamp {
	var vs keys.Versionstamp
	n.FillBytes(vs[:])
	return vs
}

// hot reports whether a shard of the open generation received more than
// SplitThreshold records in the last complete minute; it clears the
// counters of older minutes.
func (s *Service) hot(tr fdb.Transaction, t *catalog.Table, st *State, now time.Time) (bool, error) {
	if s.cfg.SplitThreshold <= 0 {
		return false, nil
	}
	cur := st.Current()
	if cur == nil {
		return false, nil
	}
	g := cur.Open()
	if g == nil || g.Shards*2 > s.cfg.MaxShards {
		return false, nil
	}
	r := s.store.rateRange(t.ID, g.Num)
	kvs, err := fdbx.ReadAll(tr.Snapshot(), r.Begin.FDBKey(), r.End.FDBKey())
	if err != nil {
		return false, err
	}
	last := minuteOf(now.UnixMilli()) - 1
	hot := false
	for _, kv := range kvs {
		tu, err := s.store.sub.Unpack(kv.Key)
		if err != nil || len(tu) != 5 {
			continue
		}
		m, _ := tu[4].(int64)
		switch {
		case m < last:
			tr.Clear(kv.Key)
		case m == last && fdbx.DecodeInt64(kv.Value) > s.cfg.SplitThreshold:
			hot = true
		}
	}
	return hot, nil
}
