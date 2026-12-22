package streams

import (
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// OldestRecord returns the time of the oldest stream record still stored
// for t, over every stream, generation and shard of its state (ok false
// when there is none). Minus the retention, its age is how far the purge
// job is behind on t: records older than the retention (Config.Retention,
// 24 h) should be gone within a PurgeEvery or two. It reads the first key
// of every shard, all at once, with snapshot reads.
func OldestRecord(tr fdb.ReadTransaction, t *catalog.Table) (oldest time.Time, ok bool, err error) {
	st, err := ReadState(t)
	if err != nil || st == nil {
		return time.Time{}, false, err
	}
	snap := tr.Snapshot()
	type shard struct {
		begin, end []byte
		f          fdb.RangeResult
	}
	var shards []shard
	for _, s := range st.Streams {
		for _, g := range s.Gens {
			for i := range g.Shards {
				b, e := keys.StreamShardRange(st.recPrefix(t), g.Num, uint64(i))
				shards = append(shards, shard{b, e, snap.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Limit: 1})})
			}
		}
	}
	var min int64
	for _, sh := range shards {
		kvs, err := sh.f.GetSliceWithError()
		if err != nil {
			return time.Time{}, false, err
		}
		if len(kvs) == 0 {
			continue
		}
		var ms int64
		if _, _, _, chunk, derr := keys.DecodeStreamKey(st.recPrefix(t), kvs[0].Key); derr == nil && chunk == 0 {
			if ms, err = recordTime(kvs[0].Value); err != nil {
				continue
			}
		} else {
			// A trimmed shard may start on a later chunk: find the first
			// whole record.
			r, err := firstRecord(snap, st.recPrefix(t), sh.begin, sh.end)
			if err != nil {
				return time.Time{}, false, err
			}
			if r == nil {
				continue
			}
			ms = r.ms
		}
		if !ok || ms < min {
			min, ok = ms, true
		}
	}
	if !ok {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(min), true, nil
}
