package ttl

import (
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Backlog returns the oldest expiry date of t's TTL index that is not
// after now: the item the sweep should have deleted first and has not yet
// (ok false when nothing is due). now minus that date is how far the sweep
// is behind on t (a few seconds up to Config.SweepEvery when it keeps up).
// It reads the first entry of each of the keys.TTLBuckets buckets, all at
// once, with snapshot reads (no conflict with the sweep). Tables without
// TTL have no entry.
func Backlog(tr fdb.ReadTransaction, t *catalog.Table, now time.Time) (oldest time.Time, ok bool, err error) {
	sec := now.Unix()
	if sec < 0 || !t.TTL.Enabled {
		return time.Time{}, false, nil
	}
	snap := tr.Snapshot()
	futs := make([]fdb.RangeResult, keys.TTLBuckets)
	for b := range futs {
		begin, end := keys.TTLExpiredRange(t.Prefix, uint64(b), uint64(sec))
		futs[b] = snap.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Limit: 1})
	}
	var min uint64
	for _, f := range futs {
		kvs, err := f.GetSliceWithError()
		if err != nil {
			return time.Time{}, false, err
		}
		if len(kvs) == 0 {
			continue
		}
		_, exp, _, err := keys.DecodeTTLKey(t.Prefix, t.KeySchema, kvs[0].Key)
		if err != nil {
			continue // not ours to interpret (the sweep skips it too)
		}
		if !ok || exp < min {
			min, ok = exp, true
		}
	}
	if !ok {
		return time.Time{}, false, nil
	}
	return time.Unix(int64(min), 0), true, nil
}
