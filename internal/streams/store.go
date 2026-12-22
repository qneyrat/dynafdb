package streams

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// store is the cell's "streams" directory (tuple keys):
//
//	('b', tableID, gen, 0)         start boundary of a generation (versionstamp)
//	('b', tableID, gen, 1)         end boundary of a closed generation
//	('t', tableID, gen, shard)     trim point: records before it were purged
//	('r', tableID, gen, shard, m)  records written in minute m (atomic add)
//	('k',)                         iterator signing key
//
// Boundaries are written with SetVersionstampedValue in the transaction that
// opens or closes the generation: every record of the generation was
// committed strictly between them (item writes conflict with the
// descriptor change).
type store struct {
	sub subspace.Subspace

	keyMu sync.Mutex
	key   []byte
}

const (
	boundStart = 0
	boundEnd   = 1
)

func openStore(ctx context.Context, db *fdbx.DB) (*store, error) {
	dir, err := db.Dir(ctx, "streams")
	if err != nil {
		return nil, err
	}
	return &store{sub: dir}, nil
}

func (s *store) boundKey(tableID string, gen uint64, which int) fdb.Key {
	return s.sub.Pack(tuple.Tuple{"b", tableID, int64(gen), int64(which)})
}

func (s *store) trimKey(tableID string, gen uint64, shard int) fdb.Key {
	return s.sub.Pack(tuple.Tuple{"t", tableID, int64(gen), int64(shard)})
}

func (s *store) rateKey(tableID string, gen uint64, shard int, minute int64) fdb.Key {
	return s.sub.Pack(tuple.Tuple{"r", tableID, int64(gen), int64(shard), minute})
}

func (s *store) rateRange(tableID string, gen uint64) fdb.KeyRange {
	b, e := s.sub.Sub("r", tableID, int64(gen)).FDBRangeKeys()
	return fdb.KeyRange{Begin: b, End: e}
}

// setBoundary writes the versionstamp of this transaction's commit (with
// user version 0xFFFF for a start, 0 for an end) as a boundary. No record
// shares that commit, so either user version keeps the generation's
// records strictly between its boundaries; these ones make a child's
// start, written with its parent's end by a split, greater than that end
// (StartingSequenceNumber above the parent's EndingSequenceNumber).
func (s *store) setBoundary(tr fdb.Transaction, tableID string, gen uint64, which int) {
	var v [keys.VersionstampLen + 4]byte
	for i := 0; i < 10; i++ {
		v[i] = 0xFF
	}
	if which == boundStart {
		v[10], v[11] = 0xFF, 0xFF
	}
	// v[12:16] = offset 0, little-endian (SetVersionstampedValue, API >= 520).
	tr.SetVersionstampedValue(s.boundKey(tableID, gen, which), v[:])
}

// bounds holds the start and end boundaries of the generations of a table.
type bounds map[uint64][2]*keys.Versionstamp

// readBounds reads every boundary of a table.
func (s *store) readBounds(tr fdb.ReadTransaction, tableID string) (bounds, error) {
	b, e := s.sub.Sub("b", tableID).FDBRangeKeys()
	kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
	if err != nil {
		return nil, err
	}
	out := bounds{}
	for _, kv := range kvs {
		t, err := s.sub.Unpack(kv.Key)
		if err != nil || len(t) != 4 || len(kv.Value) != keys.VersionstampLen {
			continue
		}
		gen, _ := t[2].(int64)
		which, _ := t[3].(int64)
		var vs keys.Versionstamp
		copy(vs[:], kv.Value)
		cur := out[uint64(gen)]
		if which == boundStart || which == boundEnd {
			cur[which] = &vs
		}
		out[uint64(gen)] = cur
	}
	return out, nil
}

// readTrim returns the trim point of a shard (zero when nothing was purged).
func (s *store) readTrim(tr fdb.ReadTransaction, tableID string, gen uint64, shard int) (keys.Versionstamp, error) {
	var vs keys.Versionstamp
	v, err := tr.Get(s.trimKey(tableID, gen, shard)).Get()
	if err != nil {
		return vs, err
	}
	if len(v) == keys.VersionstampLen {
		copy(vs[:], v)
	}
	return vs, nil
}

// clearGen removes the boundaries, trim points and counters of a
// generation.
func (s *store) clearGen(tr fdb.Transaction, tableID string, gen uint64) {
	for _, p := range []string{"b", "t", "r"} {
		b, e := s.sub.Sub(p, tableID, int64(gen)).FDBRangeKeys()
		tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	}
}

// clearTable removes everything the store keeps about a table.
func (s *store) clearTable(tr fdb.Transaction, tableID string) {
	for _, p := range []string{"b", "t", "r"} {
		b, e := s.sub.Sub(p, tableID).FDBRangeKeys()
		tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	}
}

// tableIDsAfter lists up to limit table IDs that have boundaries, after
// the given one.
func (s *store) tableIDsAfter(tr fdb.ReadTransaction, after string, limit int) ([]string, error) {
	sub := s.sub.Sub("b")
	b, e := sub.FDBRangeKeys()
	begin := b.FDBKey()
	if after != "" {
		_, ae := sub.Sub(after).FDBRangeKeys()
		begin = ae.FDBKey()
	}
	var out []string
	for len(out) < limit {
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: e}, fdb.RangeOptions{Limit: 1}).GetSliceWithError()
		if err != nil {
			return nil, err
		}
		if len(kvs) == 0 {
			break
		}
		t, err := sub.Unpack(kvs[0].Key)
		if err != nil || len(t) == 0 {
			return nil, fmt.Errorf("streams: bad boundary key %x", kvs[0].Key)
		}
		id, _ := t[0].(string)
		out = append(out, id)
		_, ne := sub.Sub(id).FDBRangeKeys()
		begin = ne.FDBKey()
	}
	return out, nil
}

// signingKey returns the cell's iterator signing key, creating it on first
// use. Every API process of the cell shares it.
func (s *store) signingKey(ctx context.Context, db *fdbx.DB) ([]byte, error) {
	s.keyMu.Lock()
	defer s.keyMu.Unlock()
	if s.key != nil {
		return s.key, nil
	}
	k := s.sub.Pack(tuple.Tuple{"k"})
	var fresh [32]byte
	if _, err := rand.Read(fresh[:]); err != nil {
		return nil, err
	}
	key, err := fdbx.Run(ctx, db, func(tr fdb.Transaction) ([]byte, error) {
		v, err := tr.Get(k).Get()
		if err != nil {
			return nil, err
		}
		if len(v) == 32 {
			return v, nil
		}
		tr.Set(k, fresh[:])
		return fresh[:], nil
	})
	if err != nil {
		return nil, err
	}
	s.key = key
	return key, nil
}

// minuteOf returns the rate counter bucket of a time in Unix ms.
func minuteOf(ms int64) int64 { return ms / 60_000 }

// addRate counts one record in the shard's current minute.
func (s *store) addRate(tr fdb.Transaction, tableID string, gen uint64, shard int, ms int64) {
	var one [8]byte
	binary.LittleEndian.PutUint64(one[:], 1)
	tr.Add(s.rateKey(tableID, gen, shard, minuteOf(ms)), one[:])
}
