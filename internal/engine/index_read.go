package engine

import (
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// IndexRecord is one entry returned by ScanIndex.
type IndexRecord struct {
	// Entry is the raw index entry key; a forward read resumes at
	// append(Entry, 0x00), a backward read ends at Entry.
	Entry []byte
	// Key holds the decoded entry: the index key attributes and the table
	// key attributes (keys.DecodeLSIKey, keys.DecodeGSIKey).
	Key types.Item
	// Item is the base item the entry points to (decision D6: entries are
	// pointers, projections are applied by the caller) and Size its
	// DynamoDB size.
	Item types.Item
	Size int
}

// indexBatch is how many entries ScanIndex resolves with one round of
// parallel base item reads.
const indexBatch = 64

// ScanIndex reads the entries of a secondary index of t in [Begin, End)
// (keys.LSIPartitionRange, keys.GSIPartitionRange, keys.SortKeyRange on
// their prefixes, keys.SpaceSegmentRange(keys.GSISpace...) for a parallel
// scan), forward or backward, and fetches the base items in the same
// transaction (parallel reads, ReadItems). Options and ScanResult are those
// of ScanItems; Limit and MaxBytes count base items. An entry whose base
// item is missing is skipped (it cannot happen with indexes maintained in
// the item's transaction).
func ScanIndex(tr fdb.ReadTransaction, t *catalog.Table, ix *catalog.Index, o RangeOptions, fn func(IndexRecord) (bool, error)) (ScanResult, error) {
	if o.Snapshot {
		tr = tr.Snapshot()
	}
	res := ScanResult{}
	it := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(o.Begin), End: fdb.Key(o.End)},
		fdb.RangeOptions{Reverse: o.Reverse, Mode: fdb.StreamingModeIterator}).Iterator()
	var batch []IndexRecord
	stopped := false
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		tkeys := make([]types.Item, len(batch))
		for i, r := range batch {
			tkeys[i] = types.KeyOf(r.Key, t.KeySchema)
		}
		items, err := ReadItems(tr, t, tkeys)
		if err != nil {
			return err
		}
		for i, r := range batch {
			if items[i].Item == nil {
				continue
			}
			r.Item, r.Size = items[i].Item, items[i].Size
			res.Count++
			res.Bytes += r.Size
			cont, err := fn(r)
			if err != nil {
				return err
			}
			if !cont || (o.Limit > 0 && res.Count >= o.Limit) || (o.MaxBytes > 0 && res.Bytes >= o.MaxBytes) {
				stopped = true
				if o.Reverse {
					res.ResumeBegin, res.ResumeEnd = o.Begin, r.Entry
				} else {
					res.ResumeBegin, res.ResumeEnd = append(append([]byte(nil), r.Entry...), 0x00), o.End
				}
				break
			}
		}
		batch = batch[:0]
		return nil
	}
	for it.Advance() {
		kv, err := it.Get()
		if err != nil {
			return res, err
		}
		key, err := decodeIndexKey(t, ix, kv.Key)
		if err != nil {
			return res, err
		}
		batch = append(batch, IndexRecord{Entry: append([]byte(nil), kv.Key...), Key: key})
		want := indexBatch
		if o.Limit > 0 && o.Limit-res.Count < want {
			want = o.Limit - res.Count
		}
		if len(batch) >= want {
			if err := flush(); err != nil {
				return res, err
			}
			if stopped {
				res.More = true
				return res, nil
			}
		}
	}
	if err := flush(); err != nil {
		return res, err
	}
	res.More = stopped
	return res, nil
}

func decodeIndexKey(t *catalog.Table, ix *catalog.Index, k []byte) (types.Item, error) {
	if ix.IsMulti() {
		return keys.DecodeGSIMultiKey(t.Prefix, ix.Num, ix.HashAttrs(), ix.RangeAttrs(), t.KeySchema, k)
	}
	if ix.Global {
		return keys.DecodeGSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, k)
	}
	key, err := keys.DecodeLSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, k)
	if err != nil {
		return nil, fmt.Errorf("engine: index %s: %w", ix.Name, err)
	}
	return key, nil
}
