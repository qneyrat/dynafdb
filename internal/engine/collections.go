package engine

import (
	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Collections lists the item collections that a request writes
// (ReturnItemCollectionMetrics SIZE): one per partition key value of a table
// with local secondary indexes, whatever its number of writes, and also when
// the write changes nothing. The size is not measured: the estimate is always
// [0, 1] GB.
type Collections struct {
	seen map[string]bool
	// Tables are the collections by table name, never nil: a request on
	// tables without local index is answered an empty map.
	Tables map[string][]api.ItemCollectionMetrics
}

// NewCollections returns an empty list when the request asks for one, else
// nil, on which Add does nothing.
func NewCollections(mode *api.ReturnItemCollectionMetrics) *Collections {
	if mode == nil || *mode != api.ReturnItemCollectionMetricsSize {
		return nil
	}
	return &Collections{seen: map[string]bool{}, Tables: map[string][]api.ItemCollectionMetrics{}}
}

// Add adds the collection of a written key of t.
func (c *Collections) Add(t *catalog.Table, key types.Item) {
	if c == nil || len(t.LSIs) == 0 {
		return
	}
	pk := t.KeySchema.PartitionKey
	enc, err := keys.AppendKeyValue(nil, key[pk]) // 1 and 1.0 are one key
	id := t.Name + "\x00" + string(enc)
	if err != nil || c.seen[id] {
		return
	}
	c.seen[id] = true
	c.Tables[t.Name] = append(c.Tables[t.Name], api.ItemCollectionMetrics{
		ItemCollectionKey: types.Item{pk: key[pk]}, SizeEstimateRangeGB: []api.Double{0, 1}})
}

// itemCollection is the ItemCollectionMetrics of a single write: nil without
// a local index.
func itemCollection(mode *api.ReturnItemCollectionMetrics, op *WriteOp) *api.ItemCollectionMetrics {
	c := NewCollections(mode)
	c.Add(op.Table, op.Key)
	if c == nil || len(c.Tables) == 0 {
		return nil
	}
	return &c.Tables[op.Table.Name][0]
}
