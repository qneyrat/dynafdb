package streams

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Moving a table to another cell (package migrate, P6).
//
// The stream follows the table: its records (every generation still
// stored, their keys unchanged under the target's records directory) and
// its boundaries and trim points are copied, so that the StreamArn, the
// shard IDs and the sequence numbers of the records written before the
// move are the same in the target cell. The generation open when the
// source was fenced is closed there, its end boundary being the fence's
// versionstamp, and a child generation (same shard count: shard j's
// parent is shard j) receives the records written in the target cell.
//
// Sequence numbers: the target cluster's commit versions are unrelated
// to the source's and may be lower. Every generation carries an offset
// (Gen.SeqOffset, 0 unless opened by a move) added to the commit version
// of its records and boundaries when they are shown (DescribeStream,
// GetRecords, eventID) and subtracted from a sequence number given to
// GetShardIterator. The child's offset makes its first sequence number
// larger than the parent's end, and a split in the target gives its
// children their parent's offset (splitTx: same cluster), so sequence
// numbers keep growing along the lineage, across any number of moves and
// splits (each generation keeps the offset it was born with when its
// records are copied again).
//
// Iterators issued by the source cell are signed with its key: MoveInTx
// records that key as accepted in the target (decodeForeign), so that a
// reader holding one keeps reading (the positions are those of the copied
// records).

// RecordsPrefix returns the prefix of t's stream records (the records
// directory of its state), and false when t has no records directory:
// no stream ever, or a state older than records directories, whose
// records live in the table's prefix (such a table is not moved).
func RecordsPrefix(t *catalog.Table) ([]byte, bool, error) {
	st, err := ReadState(t)
	if err != nil {
		return nil, false, err
	}
	if st.Records == nil || st.RecordsOf != t.ID {
		return nil, len(st.Streams) == 0, nil
	}
	return st.Records, true, nil
}

// LegacyRecords reports whether t has streams whose records live in its
// own prefix (a state from before records directories).
func LegacyRecords(t *catalog.Table) (bool, error) {
	st, err := ReadState(t)
	if err != nil {
		return false, err
	}
	return len(st.Streams) > 0 && (st.Records == nil || st.RecordsOf != t.ID), nil
}

// ShardRef names one shard of a generation.
type ShardRef struct {
	Gen   uint64 `json:"gen"`
	Shard int    `json:"shard"`
}

// Shards lists every shard of every generation of t's streams.
func Shards(t *catalog.Table) ([]ShardRef, error) {
	st, err := ReadState(t)
	if err != nil {
		return nil, err
	}
	var out []ShardRef
	for _, s := range st.Streams {
		for _, g := range s.Gens {
			for i := 0; i < g.Shards; i++ {
				out = append(out, ShardRef{g.Num, i})
			}
		}
	}
	return out, nil
}

// ShardRange is the key range of the records of one shard under the
// records prefix recs.
func ShardRange(recs []byte, r ShardRef) (begin, end []byte) {
	return keys.StreamShardRange(recs, r.Gen, uint64(r.Shard))
}

// AllocRecordsTx creates (or opens) the records directory of table id in
// this cell and returns its prefix.
func (s *Service) AllocRecordsTx(tr fdb.Transaction, id string) ([]byte, error) {
	d, err := s.recDir.CreateOrOpen(tr, []string{id}, nil)
	if err != nil {
		return nil, fmt.Errorf("streams: records directory of %s: %w", id, err)
	}
	return d.Bytes(), nil
}

// StoreEntry is a key of the "streams" directory, relative to it.
type StoreEntry struct {
	Key   tuple.Tuple
	Value []byte
}

// StoreEntriesTx reads the boundaries and trim points of table id.
func (s *Service) StoreEntriesTx(tr fdb.ReadTransaction, id string) ([]StoreEntry, error) {
	var out []StoreEntry
	for _, p := range []string{"b", "t"} {
		b, e := s.store.sub.Sub(p, id).FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		for _, kv := range kvs {
			t, err := s.store.sub.Unpack(kv.Key)
			if err != nil {
				return nil, err
			}
			out = append(out, StoreEntry{Key: t, Value: kv.Value})
		}
	}
	return out, nil
}

// PutStoreEntriesTx writes entries read by StoreEntriesTx in another cell.
func (s *Service) PutStoreEntriesTx(tr fdb.Transaction, entries []StoreEntry) {
	for _, e := range entries {
		tr.Set(s.store.sub.Pack(e.Key), e.Value)
	}
}

// SigningKey returns this cell's iterator signing key.
func (s *Service) SigningKey(ctx context.Context) ([]byte, error) {
	return s.store.signingKey(ctx, s.db)
}

func (s *Service) foreignKey(key []byte) fdb.Key {
	return s.store.sub.Pack(tuple.Tuple{"kx", key})
}

// AcceptKeyTx makes this cell accept iterators signed with key (the key
// of the cell a table moved from).
func (s *Service) AcceptKeyTx(tr fdb.Transaction, key []byte) {
	tr.Set(s.foreignKey(key), nil)
}

// decodeForeign decodes an iterator signed by one of the accepted keys of
// other cells (AcceptKeyTx). The iterator must still name a table of this
// cell with the ID it was issued for: GetRecords checks it.
func (s *Service) decodeForeign(ctx context.Context, it string) (string, position, bool) {
	ks, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) ([][]byte, error) {
		b, e := s.store.sub.Sub("kx").FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr.Snapshot(), b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		var out [][]byte
		for _, kv := range kvs {
			t, err := s.store.sub.Unpack(kv.Key)
			if err != nil || len(t) != 2 {
				continue
			}
			if k, ok := t[1].([]byte); ok {
				out = append(out, k)
			}
		}
		return out, nil
	})
	if err != nil {
		return "", position{}, false
	}
	for _, k := range ks {
		if arn, p, ok := decodeIterator(k, it); ok {
			return arn, p, true
		}
	}
	return "", position{}, false
}

// MoveInTx sets the stream state of t, a table moved into this cell, in
// the transaction tr that publishes it (t is saved by the caller
// afterwards): its records are under recs (copied, keys unchanged), the
// generation open when the source was fenced is closed with end boundary
// fence (the versionstamp of the fence's commit in the source cluster),
// and a child generation is opened at tr's commit with the offset that
// keeps sequence numbers growing (see the top of this file). A table
// without stream state is left alone.
func (s *Service) MoveInTx(tr fdb.Transaction, t *catalog.Table, recs []byte, fence keys.Versionstamp) error {
	if t.Ext[ExtName] == nil {
		return nil
	}
	st, err := ReadState(t)
	if err != nil {
		return err
	}
	if recs != nil {
		st.Records, st.RecordsOf = recs, t.ID
	}
	now := s.cfg.Now()
	if cur := st.Current(); cur != nil && t.Stream.Enabled {
		if g := cur.Open(); g != nil {
			g.Closed, g.ClosedAt = true, now
			end := fence
			end[10], end[11] = 0xFF, 0xFF
			tr.Set(s.store.boundKey(t.ID, g.Num, boundEnd), end[:])
			rv, err := tr.GetReadVersion().Get()
			if err != nil {
				return err
			}
			parentEnd := binary.BigEndian.Uint64(end[:8]) + g.SeqOffset
			ng := s.newGen(st, g.Shards, g.Num, now)
			if parentEnd > uint64(rv) {
				ng.SeqOffset = parentEnd - uint64(rv)
			}
			cur.Gens = append(cur.Gens, ng)
			s.store.setBoundary(tr, t.ID, ng.Num, boundStart)
		}
	}
	return t.SetExt(ExtName, st)
}

// ForgetTx removes what this cell keeps of the streams of table id (a
// table that moved away, or an aborted copy): records directory,
// boundaries, trim points and counters.
func (s *Service) ForgetTx(tr fdb.Transaction, id string) error {
	if _, err := s.recDir.Remove(tr, []string{id}); err != nil {
		return err
	}
	s.store.clearTable(tr, id)
	return nil
}
