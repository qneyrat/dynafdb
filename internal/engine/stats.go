package engine

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// StatsHook maintains the ItemCount and TableSizeBytes of DescribeTable
// with conflict-free atomic adds, sharded by partition key hash.
type StatsHook struct {
	Catalog *catalog.Catalog
}

// Name implements MutationHook.
func (StatsHook) Name() string { return "stats" }

// OnMutation implements MutationHook.
func (h StatsHook) OnMutation(_ context.Context, m *Mutation) error {
	var items int64
	switch {
	case m.Old == nil && m.New != nil:
		items = 1
	case m.Old != nil && m.New == nil:
		items = -1
	}
	size := int64(m.NewSize - m.OldSize)
	if items == 0 && size == 0 {
		return nil
	}
	shard := 0
	if pk, ok := m.Key[m.Table.KeySchema.PartitionKey]; ok {
		if enc, err := keys.AppendKeyValue(nil, pk); err == nil {
			shard = int(keys.Hash32(enc) % catalog.StatsShards)
		}
	}
	h.Catalog.AddStats(m.Tx.Tr, m.Table, shard, items, size)
	return nil
}
