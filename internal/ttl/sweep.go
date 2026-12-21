package ttl

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// SweepRanges returns the tasks of a sweep job: one per TTL bucket, the
// bucket number in the task's Begin (the tables' prefixes are not known
// when the job is scheduled).
func SweepRanges() [][2][]byte {
	out := make([][2][]byte, keys.TTLBuckets)
	for b := range out {
		out[b] = [2][]byte{{byte(b)}, nil}
	}
	return out
}

// SweepSchedule is the periodic sweep job (every Config.SweepEvery).
func (s *Service) SweepSchedule() jobs.Schedule {
	return jobs.Schedule{Kind: KindSweep, Every: s.cfg.SweepEvery, Ranges: SweepRanges}
}

type sweepState struct {
	// Table is the table being swept ("" before the first); Next is true
	// once it is finished.
	Table string `json:"table,omitempty"`
	Next  bool   `json:"next,omitempty"`
	// After is the last TTL entry handled in Table.
	After []byte `json:"after,omitempty"`
}

// ownerKey holds the ID of the sweep job that owns a bucket.
func (s *Service) ownerKey(bucket uint64) fdb.Key {
	return s.dir.Pack(tuple.Tuple{"sweep", int64(bucket)})
}

// own makes job the owner of bucket unless a newer sweep job owns it. A
// sweep enqueued while an older one is still running a bucket (large
// backlog) takes over: the older task stops at its next step (the owner
// key is read with a conflict, so the two never commit work concurrently
// on one bucket for long).
func (s *Service) own(tr fdb.Transaction, bucket uint64, job string) (bool, error) {
	k := s.ownerKey(bucket)
	v, err := tr.Get(k).Get()
	if err != nil {
		return false, err
	}
	if cur := string(v); cur != job {
		if cur > job {
			return false, nil
		}
		tr.Set(k, []byte(job))
	}
	return true, nil
}

type budget struct{ entries, bytes int }

// SweepHandler is the handler of KindSweep. A task sweeps one TTL bucket
// of every table whose TTL is enabled, in table name order: it reads the
// entries whose expiry is <= now (snapshot read), reads each item again in
// the step's transaction (normal read: a concurrent write makes the step
// retry) and deletes it only when its TTL attribute still holds that
// expiry, in the past and less than MaxAge ago. The deletion goes through
// the engine's write path (Check and Apply: statistics, secondary indexes,
// TTL index, stream record) with Origin{Op: "TTL", Service: true}. An
// entry that no longer matches its item is cleared. A step handles at most
// Config.Batch entries and Config.MaxBytes of deleted items.
func (s *Service) SweepHandler() jobs.Handler {
	return jobs.Handler{Step: func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		if len(task.Begin) != 1 || int(task.Begin[0]) >= keys.TTLBuckets {
			return jobs.Step{}, fmt.Errorf("ttl: bad sweep task range %x", task.Begin)
		}
		bucket := uint64(task.Begin[0])
		if ok, err := s.own(tr, bucket, task.Job.ID); err != nil || !ok {
			return jobs.Step{Done: true}, err
		}
		var st sweepState
		if len(task.State) > 0 {
			if err := json.Unmarshal(task.State, &st); err != nil {
				return jobs.Step{}, err
			}
		}
		now := s.cfg.Now()
		tx := engine.NewTx(tr, engine.Origin{Op: OriginOp, RequestID: protocol.NewUUID(), Service: true}, now)
		bud := budget{entries: s.cfg.Batch, bytes: s.cfg.MaxBytes}
		save := func() (jobs.Step, error) {
			raw, err := json.Marshal(st)
			return jobs.Step{State: raw}, err
		}
		for range sweepTablesPerStep {
			if st.Table == "" || st.Next {
				names, _, err := s.Catalog.ListNames(tr.Snapshot(), st.Table, 1)
				if err != nil {
					return jobs.Step{}, err
				}
				if len(names) == 0 {
					return jobs.Step{Done: true}, nil
				}
				st = sweepState{Table: names[0]}
			}
			more, err := s.sweepTable(ctx, tx, &st, bucket, now, &bud)
			if err != nil {
				return jobs.Step{}, err
			}
			if more {
				return save()
			}
			st.Next, st.After = true, nil
			if bud.entries <= 0 || bud.bytes <= 0 {
				return save()
			}
		}
		return save()
	}}
}

type ttlEntry struct {
	raw []byte
	exp uint64
	key types.Item
}

// sweepTable handles the expired entries of one bucket of st.Table from
// st.After, within the budget. It reports whether entries may remain.
func (s *Service) sweepTable(ctx context.Context, tx *engine.Tx, st *sweepState, bucket uint64, now time.Time, bud *budget) (bool, error) {
	snap := tx.Tr.Snapshot()
	tb, err := s.Catalog.Lookup(snap, st.Table)
	if err != nil || tb == nil || !tb.Active() || !tb.TTL.Enabled {
		return false, err
	}
	sec := now.Unix()
	if sec < 0 {
		return false, nil
	}
	b, e := keys.TTLExpiredRange(tb.Prefix, bucket, uint64(sec))
	if st.After != nil {
		b = append(append([]byte(nil), st.After...), 0x00)
	}
	limit := bud.entries
	kvs, err := snap.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Limit: limit, Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
	if err != nil {
		return false, err
	}
	entries := make([]ttlEntry, 0, len(kvs))
	itemKeys := make([]types.Item, 0, len(kvs))
	for _, kv := range kvs {
		_, exp, key, err := keys.DecodeTTLKey(tb.Prefix, tb.KeySchema, kv.Key)
		if err != nil {
			// Not ours to interpret: leave it (never written by this package).
			s.cfg.Logger.Warn("ttl: undecodable entry", "table", tb.Name, "key", fmt.Sprintf("%x", kv.Key), "err", err)
			st.After = kv.Key
			continue
		}
		entries = append(entries, ttlEntry{raw: kv.Key, exp: exp, key: key})
		itemKeys = append(itemKeys, key)
	}
	for i, ent := range entries {
		if bud.bytes <= 0 {
			return true, nil
		}
		if i%sweepPrefetch == 0 {
			// Issue the reads of the next few items at once; Check reads
			// them again from the transaction's read cache. Small groups:
			// the byte budget may stop the step after a few large items.
			if _, err := engine.ReadItems(tx.Tr, tb, itemKeys[i:min(i+sweepPrefetch, len(itemKeys))]); err != nil {
				return false, err
			}
		}
		ch, err := s.Engine.Check(ctx, tx, &engine.WriteOp{Kind: engine.WriteDelete, Table: tb, Key: ent.key})
		if protocol.IsError(err, "ResourceNotFoundException") {
			return false, nil // dropped or recreated meanwhile
		}
		if err != nil {
			return false, err
		}
		t := ch.Table
		if !t.TTL.Enabled || t.TTL.AttributeName != tb.TTL.AttributeName {
			return false, nil
		}
		exp, ok := itemExpiry(ch.Old.Item, t.TTL.AttributeName)
		if ok && exp == ent.exp && eligible(exp, now) {
			if _, err := s.Engine.Apply(ctx, tx, ch); err != nil {
				return false, err
			}
			bud.bytes -= max(ch.Old.Size, 1)
		} else {
			// The item changed without its entry (should not happen with
			// the hook) or is older than MaxAge: drop the entry.
			tx.Tr.Clear(fdb.Key(ent.raw))
		}
		bud.entries--
		st.After = ent.raw
	}
	if len(kvs) < limit {
		return false, nil
	}
	bud.entries = 0
	return true, nil
}
