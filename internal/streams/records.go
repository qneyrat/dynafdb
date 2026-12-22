package streams

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Streams of deleted tables.
//
// DynamoDB keeps the streams of a deleted table readable, DISABLED, for 24
// hours: DescribeStream, GetShardIterator, GetRecords and ListStreams still
// answer (DynamoDB Local, observed). The records of a table live outside
// its key space, in a directory of the cell's "stream-records" directory
// named by the table ID (State.Records, allocated when the table's first
// stream is enabled), so that DeleteTable's ClearRange leaves them. In the
// transaction that drops the table (catalog.DropTx, also from the
// catalog.drop-table job), onDrop closes the enabled stream and writes a
// tombstone in the "streams" directory: the table ID, name, key schema and
// stream state. Lookups by StreamArn fall back on the tombstones of the
// name when the live table (if any, perhaps recreated under the same name)
// has no stream of that label. ListStreams lists them with a TableName
// (before the live table's streams), not in the cell-wide listing:
// DynamoDB Local lists them there too, but a cell-wide page of 100 then
// fills with dropped tables' streams (the Alternator and ExtendDB suites
// expect a new table's stream on the first page). The purge job's orphan phase removes the
// records directory, the store entries and the tombstone once the drop is
// older than the retention; until then, records older than the retention
// stay readable (they are not trimmed shard by shard).

// tombstone is what remains of a dropped table that had streams.
type tombstone struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	KeySchema types.KeySchema `json:"keySchema"`
	State     *State          `json:"state"`
	Dropped   time.Time       `json:"dropped"`
	table     *catalog.Table  // not stored: the table as lookups see it
}

func (s *store) tombKey(id string) fdb.Key { return s.sub.Pack(tuple.Tuple{"d", id}) }

func (s *store) tombNameKey(name, id string) fdb.Key {
	return s.sub.Pack(tuple.Tuple{"dn", name, id})
}

func (s *store) putTomb(tr fdb.Transaction, tb *tombstone) error {
	b, err := json.Marshal(tb)
	if err != nil {
		return err
	}
	tr.Set(s.tombKey(tb.ID), b)
	tr.Set(s.tombNameKey(tb.Name, tb.ID), nil)
	return nil
}

func (s *store) clearTomb(tr fdb.Transaction, tb *tombstone) {
	tr.Clear(s.tombKey(tb.ID))
	tr.Clear(s.tombNameKey(tb.Name, tb.ID))
}

func decodeTomb(v []byte) (*tombstone, error) {
	var tb tombstone
	if err := json.Unmarshal(v, &tb); err != nil {
		return nil, err
	}
	if tb.State == nil {
		tb.State = &State{}
	}
	tb.table = &catalog.Table{ID: tb.ID, Name: tb.Name, KeySchema: tb.KeySchema}
	return &tb, nil
}

// tomb returns the tombstone of a table ID, or nil.
func (s *store) tomb(tr fdb.ReadTransaction, id string) (*tombstone, error) {
	v, err := tr.Get(s.tombKey(id)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	return decodeTomb(v)
}

// tombsByName returns the tombstones of the tables dropped under name,
// oldest drop first.
func (s *store) tombsByName(tr fdb.ReadTransaction, name string) ([]*tombstone, error) {
	b, e := s.sub.Sub("dn", name).FDBRangeKeys()
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: b, End: e}, fdb.RangeOptions{}).GetSliceWithError()
	if err != nil {
		return nil, err
	}
	futs := make([]fdb.FutureByteSlice, len(kvs))
	for i, kv := range kvs {
		t, err := s.sub.Unpack(kv.Key)
		if err != nil || len(t) != 3 {
			return nil, fmt.Errorf("streams: bad tombstone key %x", kv.Key)
		}
		id, _ := t[2].(string)
		futs[i] = tr.Get(s.tombKey(id))
	}
	var out []*tombstone
	for _, f := range futs {
		v, err := f.Get()
		if err != nil {
			return nil, err
		}
		if v == nil {
			continue
		}
		tb, err := decodeTomb(v)
		if err != nil {
			return nil, err
		}
		out = append(out, tb)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Dropped.Before(out[j].Dropped) })
	return out, nil
}

// live reports whether a tombstone is still within the retention.
func (s *Service) live(tb *tombstone) bool {
	return s.cfg.Now().Sub(tb.Dropped) < s.cfg.Retention
}

// deadStreams returns the streams of the live tombstones of name, oldest
// drop first, with their tombstones.
func (s *Service) deadStreams(tr fdb.ReadTransaction, name string) ([]*tombstone, error) {
	tbs, err := s.store.tombsByName(tr, name)
	if err != nil {
		return nil, err
	}
	kept := tbs[:0]
	for _, tb := range tbs {
		if s.live(tb) && len(tb.State.Streams) > 0 {
			kept = append(kept, tb)
		}
	}
	return kept, nil
}

// allocRecords gives t its records directory, in the transaction that
// enables its first stream.
func (s *Service) allocRecords(tr fdb.Transaction, t *catalog.Table, st *State) error {
	if st.Records != nil && st.RecordsOf == t.ID {
		return nil
	}
	if len(st.Streams) > 0 {
		return nil // records already in the table's prefix (older state)
	}
	d, err := s.recDir.CreateOrOpen(tr, []string{t.ID}, nil)
	if err != nil {
		return fmt.Errorf("streams: records directory: %w", err)
	}
	st.Records, st.RecordsOf = d.Bytes(), t.ID
	return nil
}

// onDrop runs in the transaction that drops t (catalog.StreamHooks.OnDrop):
// the enabled stream is closed and a tombstone keeps the streams readable
// for the retention. A table whose records are in its own prefix (older
// state) keeps the previous behavior: the records go with the table.
func (s *Service) onDrop(tr fdb.Transaction, t *catalog.Table) error {
	st, err := ReadState(t)
	if err != nil || st == nil {
		return err
	}
	if st.Records == nil || st.RecordsOf != t.ID {
		return nil
	}
	if len(st.Streams) == 0 {
		_, err := s.recDir.Remove(tr, []string{t.ID})
		return err
	}
	now := s.cfg.Now()
	if cur := st.Current(); cur != nil {
		s.closeStream(tr, t, cur, now)
	}
	return s.store.putTomb(tr, &tombstone{ID: t.ID, Name: t.Name, KeySchema: t.KeySchema, State: st, Dropped: now})
}

// dropOrphan forgets a table ID that has store entries but no descriptor:
// nothing while its tombstone is within the retention, else the records
// directory, the store entries and the tombstone.
func (s *Service) dropOrphan(tr fdb.Transaction, id string) error {
	tb, err := s.store.tomb(tr.Snapshot(), id)
	if err != nil {
		return err
	}
	if tb != nil {
		if s.live(tb) {
			return nil
		}
		s.store.clearTomb(tr, tb)
	}
	if _, err := s.recDir.Remove(tr, []string{id}); err != nil {
		return err
	}
	s.store.clearTable(tr, id)
	return nil
}
