package engine

import (
	"bytes"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Stored is an item as read from FoundationDB.
type Stored struct {
	Item types.Item // nil when absent
	// Size is the DynamoDB size of the item (types.ItemSize), 0 when absent.
	Size int
}

// ReadItem reads one item by primary key: one range read of
// keys.ItemRange (exactly the item's chunks). Pass tr.Snapshot() for a
// read without conflict. key may hold more than the key attributes.
func ReadItem(tr fdb.ReadTransaction, t *catalog.Table, key types.Item) (Stored, error) {
	f, err := startRead(tr, t, key)
	if err != nil {
		return Stored{}, err
	}
	return f.get()
}

type itemFuture struct {
	rr fdb.RangeResult
}

func startRead(tr fdb.ReadTransaction, t *catalog.Table, key types.Item) (itemFuture, error) {
	b, e, err := keys.ItemRange(t.Prefix, t.KeySchema, key)
	if err != nil {
		return itemFuture{}, err
	}
	rr := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
	return itemFuture{rr: rr}, nil
}

func (f itemFuture) get() (Stored, error) {
	kvs, err := f.rr.GetSliceWithError()
	if err != nil {
		return Stored{}, err
	}
	if len(kvs) == 0 {
		return Stored{}, nil
	}
	return decodeChunks(kvs)
}

func decodeChunks(kvs []fdb.KeyValue) (Stored, error) {
	var enc []byte
	if len(kvs) == 1 {
		enc = kvs[0].Value
	} else {
		n := 0
		for _, kv := range kvs {
			n += len(kv.Value)
		}
		enc = make([]byte, 0, n)
		for _, kv := range kvs {
			enc = append(enc, kv.Value...)
		}
	}
	it, err := types.DecodeItem(enc)
	if err != nil {
		return Stored{}, fmt.Errorf("engine: decode item: %w", err)
	}
	return Stored{Item: it, Size: types.ItemSize(it)}, nil
}

// ReadItems reads several items of one table in parallel (all the range
// reads are issued before any is waited for). The result is in key order;
// missing items have a nil Item.
func ReadItems(tr fdb.ReadTransaction, t *catalog.Table, keyList []types.Item) ([]Stored, error) {
	fs := make([]itemFuture, len(keyList))
	for i, k := range keyList {
		f, err := startRead(tr, t, k)
		if err != nil {
			return nil, err
		}
		fs[i] = f
	}
	out := make([]Stored, len(keyList))
	for i, f := range fs {
		s, err := f.get()
		if err != nil {
			return nil, err
		}
		out[i] = s
	}
	return out, nil
}

// putItem replaces the stored chunks of an item: one ClearRange of the
// item's range (so a shrinking item leaves no stale chunk) then one Set
// per chunk (keys.ChunkSize bytes each).
func putItem(tr fdb.Transaction, t *catalog.Table, key, item types.Item) error {
	b, e, err := keys.ItemRange(t.Prefix, t.KeySchema, key)
	if err != nil {
		return err
	}
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	for i, c := range keys.SplitChunks(types.EncodeItem(item)) {
		k, err := keys.ItemKey(t.Prefix, t.KeySchema, key, i)
		if err != nil {
			return err
		}
		tr.Set(fdb.Key(k), c)
	}
	return nil
}

// deleteItem clears every chunk of an item.
func deleteItem(tr fdb.Transaction, t *catalog.Table, key types.Item) error {
	b, e, err := keys.ItemRange(t.Prefix, t.KeySchema, key)
	if err != nil {
		return err
	}
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	return nil
}

// RangeOptions selects a part of a table's item space for ScanItems.
type RangeOptions struct {
	// Begin and End bound the raw keys read (from keys.PartitionRange,
	// keys.SortKeyRange, keys.SegmentRange, or ItemRange ends to resume).
	Begin, End []byte
	// Reverse reads in descending key order (Query ScanIndexForward=false).
	Reverse bool
	// Limit stops after this many items (0: no limit).
	Limit int
	// MaxBytes stops once the sizes of the items read reach it (DynamoDB's
	// 1 MB page, counted before any filter); 0: no limit. The item that
	// crosses the limit is still returned, as DynamoDB does.
	MaxBytes int
	// Snapshot reads without conflicts (Scan, eventually consistent Query).
	Snapshot bool
}

// ItemRecord is one item returned by ScanItems.
type ItemRecord struct {
	Item types.Item
	Size int
	// Prefix is the item's raw key without chunk number (keys.ItemPrefix):
	// keys.ComponentRange(Prefix) gives where to resume (its end going
	// forward, its begin going backward).
	Prefix []byte
}

// ScanResult tells why ScanItems stopped.
type ScanResult struct {
	Count, Bytes int
	// More is true when the scan stopped on Limit, MaxBytes or the callback,
	// even on the last item of the range (DynamoDB then returns a
	// LastEvaluatedKey too); ResumeBegin and ResumeEnd are then the range to
	// read next (same direction).
	More                   bool
	ResumeBegin, ResumeEnd []byte
}

// ScanItems reads the items of t in [Begin, End) and calls fn for each,
// reassembling chunked items (in both directions; a page never ends inside
// an item). fn returns false to stop. It is the building block of Query
// and Scan on the table; index reads decode their own entries and fetch
// base items with ReadItems.
func ScanItems(tr fdb.ReadTransaction, t *catalog.Table, o RangeOptions, fn func(ItemRecord) (bool, error)) (ScanResult, error) {
	if o.Snapshot {
		tr = tr.Snapshot()
	}
	res := ScanResult{}
	it := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(o.Begin), End: fdb.Key(o.End)},
		fdb.RangeOptions{Reverse: o.Reverse, Mode: fdb.StreamingModeIterator}).Iterator()
	var (
		group  []fdb.KeyValue
		prefix []byte
	)
	stop := false
	flush := func() error {
		if len(group) == 0 {
			return nil
		}
		if o.Reverse {
			for i, j := 0, len(group)-1; i < j; i, j = i+1, j-1 {
				group[i], group[j] = group[j], group[i]
			}
		}
		s, err := decodeChunks(group)
		if err != nil {
			return err
		}
		res.Count++
		res.Bytes += s.Size
		cont, err := fn(ItemRecord{Item: s.Item, Size: s.Size, Prefix: prefix})
		if err != nil {
			return err
		}
		if !cont || (o.Limit > 0 && res.Count >= o.Limit) || (o.MaxBytes > 0 && res.Bytes >= o.MaxBytes) {
			stop = true
			if o.Reverse {
				res.ResumeBegin, res.ResumeEnd = o.Begin, prefix
			} else {
				_, end := keys.ComponentRange(prefix)
				res.ResumeBegin, res.ResumeEnd = end, o.End
			}
		}
		group = group[:0]
		return nil
	}
	for it.Advance() {
		kv, err := it.Get()
		if err != nil {
			return res, err
		}
		p, err := chunkPrefix(t, kv.Key)
		if err != nil {
			return res, err
		}
		if prefix != nil && !bytes.Equal(p, prefix) {
			if err := flush(); err != nil {
				return res, err
			}
			if stop {
				res.More = true
				return res, nil
			}
		}
		prefix = p
		group = append(group, kv)
	}
	if err := flush(); err != nil {
		return res, err
	}
	res.More = stop
	return res, nil
}

// chunkPrefix returns the item prefix of a chunk key.
func chunkPrefix(t *catalog.Table, k []byte) ([]byte, error) {
	_, chunk, err := keys.DecodeItemKey(t.Prefix, t.KeySchema, k)
	if err != nil {
		return nil, err
	}
	n := len(keys.AppendUint(nil, uint64(chunk)))
	return append([]byte(nil), k[:len(k)-n]...), nil
}
