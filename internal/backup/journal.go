package backup

import (
	"context"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Hook returns the mutation hook that writes the journal of tables with
// point-in-time recovery or an on-demand backup in progress (Ext). Other
// tables pay one map lookup per write.
func (s *Service) Hook() engine.MutationHook { return journalHook{s} }

type journalHook struct{ s *Service }

func (journalHook) Name() string { return "backup" }

// recordCounter is the Tx.Scratch key of the journal's user versions: the
// records of one transaction get 0, 1, 2... without touching the stream
// record index (engine.Tx.NextRecordIndex).
type recordCounter struct{}

func (h journalHook) OnMutation(_ context.Context, m *engine.Mutation) error {
	t := m.Table
	if _, ok := t.Ext[ExtName]; !ok {
		return nil
	}
	ext, err := readExt(t)
	if err != nil {
		return err
	}
	if !ext.logging() || types.EqualItems(m.Old, m.New) {
		return nil
	}
	shard, err := shardOf(t.KeySchema, m.Key)
	if err != nil {
		return err
	}
	rec := &record{CreatedMs: m.Tx.Now.UnixMilli(), Key: keyOnly(t.KeySchema, m.Key), New: m.New}
	if ext.oldImages() {
		rec.HasOld, rec.Old = true, m.Old
	}
	sc := m.Tx.Scratch()
	uv, _ := sc[recordCounter{}].(uint16)
	sc[recordCounter{}] = uv + 1
	sub := h.s.l.logShard(t.ID, shard)
	for i, c := range keys.SplitChunks(rec.encode()) {
		k, err := sub.PackWithVersionstamp(tuple.Tuple{tuple.IncompleteVersionstamp(uv), int64(i)})
		if err != nil {
			return err
		}
		m.Tx.Tr.SetVersionstampedKey(k, c)
	}
	return nil
}

// shardOf is the journal shard of an item: Hash32 of its encoded partition
// key modulo LogShards.
func shardOf(ks types.KeySchema, key types.Item) (int, error) {
	pk, ok := key[ks.PartitionKey]
	if !ok {
		return 0, fmt.Errorf("backup: key without partition key %q", ks.PartitionKey)
	}
	enc, err := keys.AppendKeyValue(nil, pk)
	if err != nil {
		return 0, err
	}
	return int(keys.Hash32(enc) % LogShards), nil
}

// keyOnly returns the key attributes of item.
func keyOnly(ks types.KeySchema, item types.Item) types.Item {
	k := types.Item{ks.PartitionKey: item[ks.PartitionKey]}
	if ks.HasSortKey() {
		k[ks.SortKey] = item[ks.SortKey]
	}
	return k
}
