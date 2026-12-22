package mrec

import (
	"context"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

const gcLease = "gc"

// runGC collects the tombstones of one table older than the horizon,
// every GCEvery, while this process holds the table's collector lease.
func (r *Replicator) runGC(ctx context.Context, name, id string) {
	var held *lease
	for ctx.Err() == nil {
		n, err := r.collect(ctx, name, id, &held)
		if err == errStop {
			return
		}
		if err != nil && ctx.Err() == nil {
			r.cfg.Logger.Debug("mrec: tombstone collection", "table", name, "err", err)
		}
		if n > 0 {
			r.m.collected.Add(float64(n))
			continue
		}
		sleep(ctx, r.cfg.GCEvery)
	}
}

// collect removes up to 500 tombstones older than the horizon. A stamp is removed only if it still is the tombstone indexed
// (the item was not written again since); the index entry goes anyway.
func (r *Replicator) collect(ctx context.Context, name, id string, held **lease) (int, error) {
	return fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (int, error) {
		t, err := r.table(tr, name, id)
		if err != nil || t == nil {
			return 0, errStop
		}
		if _, ok := replicating(t); !ok {
			return 0, errStop
		}
		nl, ok, err := r.takeLease(tr, t, gcLease, *held)
		if err != nil {
			return 0, err
		}
		if !ok {
			if *held != nil {
				*held = nil
				return 0, nil
			}
			return 0, errStop
		}
		*held = nl
		cut := r.now().Add(-r.cfg.TombstoneHorizon).UnixMilli()
		kvs, err := tr.GetRange(tombstoneRangeBefore(t, uint64(cut)), fdb.RangeOptions{Limit: 500}).GetSliceWithError()
		if err != nil || len(kvs) == 0 {
			return 0, err
		}
		base := keys.Space(t.Prefix, keys.TagTombstone)
		n := 0
		for _, kv := range kvs {
			_, w, err := keys.DecodeUint(kv.Key[len(base):])
			if err != nil {
				return 0, err
			}
			suffix := kv.Key[len(base)+w:]
			want, err := decodeStamp(kv.Value)
			if err != nil {
				return 0, err
			}
			raw, err := tr.Get(versionKey(t, suffix)).Get()
			if err != nil {
				return 0, err
			}
			if raw != nil {
				cur, err := decodeStamp(raw)
				if err != nil {
					return 0, err
				}
				if cur.Deleted && cur.Same(want) {
					tr.Clear(versionKey(t, suffix))
					n++
				}
			}
			tr.Clear(kv.Key)
		}
		return max(n, 1), nil
	})
}

// horizon reports the tombstone horizon (doc.go).
func (r *Replicator) horizon() time.Duration { return r.cfg.TombstoneHorizon }
