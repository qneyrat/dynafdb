package backup

import (
	"context"
	"encoding/binary"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// The cut of a restore time T is a commit versionstamp: the restored table
// holds exactly the writes committed before it. It is the smallest
// versionstamp, over every journal shard of the table, of a record created
// after T (record times are request times, so such a write committed after
// T, and so did everything committed after it), or limit when there is
// none. The restored state is the table as it was at one commit version:
// a TransactWriteItems is restored whole or not at all.
//
// Record times are not quite in commit order (taken before the retry loop,
// clocks of several API processes); Config.CutMargin bounds the disorder.
// Within a shard a bisection over commit versions finds a record created
// before T - 2*margin; every record before it was created before T, so a
// forward scan from there meets the first record created after T.

// cutAt returns the cut of time t for a table's journal, capped at limit.
func (s *Service) cutAt(ctx context.Context, tableID string, t time.Time, limit keys.Versionstamp) (keys.Versionstamp, error) {
	cut := limit
	tMs := t.UnixMilli()
	lowMs := tMs - 2*s.cfg.CutMargin.Milliseconds()
	for shard := range LogShards {
		sub := s.l.logShard(tableID, shard)
		r, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (cutResult, error) {
			v, ok, err := firstAfter(tr.Snapshot(), sub, lowMs, tMs, cut)
			return cutResult{v, ok}, err
		})
		if err != nil {
			return cut, err
		}
		if r.ok && vsLess(r.vs, cut) {
			cut = r.vs
		}
	}
	return cut, nil
}

type cutResult struct {
	vs keys.Versionstamp
	ok bool
}

// firstAfter finds, in one shard, the first record (commit order) created
// after tMs and before limit.
func firstAfter(tr fdb.ReadTransaction, sub subspace.Subspace, lowMs, tMs int64, limit keys.Versionstamp) (keys.Versionstamp, bool, error) {
	b, e := sub.FDBRangeKeys()
	end := vsKey(sub, limit)
	if bytesLess(e.FDBKey(), end) {
		end = e.FDBKey()
	}
	first, ok, err := recordAt(tr, sub, b.FDBKey(), end)
	if err != nil || !ok {
		return keys.Versionstamp{}, false, err
	}
	start := first
	if first.ms <= lowMs {
		// Bisection on commit versions between a record created at or
		// before lowMs (lo) and the end (hi).
		lo := vsVersion(first.vs)
		hi := vsVersion(limit) + 1
		for hi-lo > 1 {
			mid := lo + (hi-lo)/2
			r, ok, err := recordAt(tr, sub, vsKey(sub, versionStart(mid)), end)
			if err != nil {
				return keys.Versionstamp{}, false, err
			}
			if !ok || r.ms > lowMs {
				hi = mid
			} else {
				lo, start = vsVersion(r.vs), r // r is at or after mid
			}
		}
	}
	// Scan forward from start to the first record created after tMs.
	it := tr.GetRange(fdb.KeyRange{Begin: vsKey(sub, start.vs), End: end}, fdb.RangeOptions{Mode: fdb.StreamingModeIterator}).Iterator()
	for it.Advance() {
		kv, err := it.Get()
		if err != nil {
			return keys.Versionstamp{}, false, err
		}
		t, err := sub.Unpack(kv.Key)
		if err != nil || len(t) != 2 {
			return keys.Versionstamp{}, false, errCorrupt
		}
		if c, _ := t[1].(int64); c != 0 {
			continue
		}
		ms, err := recordTime(kv.Value)
		if err != nil {
			return keys.Versionstamp{}, false, err
		}
		if ms > tMs {
			tv, _ := t[0].(tuple.Versionstamp)
			return vsOf(tv), true, nil
		}
	}
	return keys.Versionstamp{}, false, nil
}

type recPos struct {
	vs keys.Versionstamp
	ms int64
}

// recordAt reads the first record at or after begin (before end).
func recordAt(tr fdb.ReadTransaction, sub subspace.Subspace, begin, end fdb.Key) (recPos, bool, error) {
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: end}, fdb.RangeOptions{Limit: 1}).GetSliceWithError()
	if err != nil || len(kvs) == 0 {
		return recPos{}, false, err
	}
	t, err := sub.Unpack(kvs[0].Key)
	if err != nil || len(t) != 2 {
		return recPos{}, false, errCorrupt
	}
	tv, ok := t[0].(tuple.Versionstamp)
	if !ok {
		return recPos{}, false, errCorrupt
	}
	ms, err := recordTime(kvs[0].Value)
	if err != nil {
		// Not a first chunk: the next record starts after this one.
		return recPos{}, false, err
	}
	return recPos{vs: vsOf(tv), ms: ms}, true, nil
}

// versionStart is the smallest versionstamp of commit version v.
func versionStart(v int64) keys.Versionstamp {
	var vs keys.Versionstamp
	binary.BigEndian.PutUint64(vs[:8], uint64(v))
	return vs
}

func bytesLess(a, b []byte) bool { return string(a) < string(b) }
