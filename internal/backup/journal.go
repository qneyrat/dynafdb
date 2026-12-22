package backup

import (
	"context"
	"fmt"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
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

func (h journalHook) OnMutation(ctx context.Context, m *engine.Mutation) error {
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
	if ext.oldImages() && !preJournaledFor(ctx, t, ext, m.Key) {
		rec.HasOld, rec.Old = true, m.Old
	}
	sc := m.Tx.Scratch()
	uv, _ := sc[recordCounter{}].(uint16)
	sc[recordCounter{}] = uv + 1
	return h.s.writeRecord(m.Tx.Tr, t.ID, shard, uv, rec)
}

// writeRecord writes rec into a journal shard of a table, at the commit
// versionstamp of tr with user version uv.
func (s *Service) writeRecord(tr fdb.Transaction, tableID string, shard int, uv uint16, rec *record) error {
	sub := s.l.logShard(tableID, shard)
	for i, c := range keys.SplitChunks(rec.encode()) {
		k, err := sub.PackWithVersionstamp(tuple.Tuple{tuple.IncompleteVersionstamp(uv), int64(i)})
		if err != nil {
			return err
		}
		tr.SetVersionstampedKey(k, c)
	}
	return nil
}

// ---- Writes too large for one transaction during an on-demand backup.

// PrepareLargeWrite implements engine.LargeWriteHook. While an on-demand
// backup of a table is being taken, every record carries the old item: a
// TransactWriteItems of large items (deletes above all, whose request
// holds only keys) can take its transaction past FoundationDB's 10 MB.
// Before it runs again, this journals, in transactions of its own, one
// record per existing target item holding it unchanged (new and old image
// the current item). Replayed, such a record changes nothing; to the undo
// phase it is a change after the capture start, older than the rerun's,
// with the old image the undo needs: the rerun's records of those keys go
// without one (backupUndoStep skips them). The rerun omits them only while
// its descriptor shows no capture that the pre-records did not see (a
// capture started since needs its own old images).
func (h journalHook) PrepareLargeWrite(ctx context.Context, targets []engine.WriteTarget) (context.Context, bool, error) {
	byTable := map[string][]engine.WriteTarget{}
	var order []string
	for _, tg := range targets {
		if _, ok := byTable[tg.Table.ID]; !ok {
			order = append(order, tg.Table.ID)
		}
		byTable[tg.Table.ID] = append(byTable[tg.Table.ID], tg)
	}
	pre := preJournaled{}
	for _, id := range order {
		pt, err := h.s.preJournal(ctx, byTable[id])
		if err != nil {
			return ctx, false, err
		}
		if pt != nil {
			pre[id] = pt
		}
	}
	if len(pre) == 0 {
		return ctx, false, nil
	}
	return context.WithValue(ctx, preJournaledKey{}, pre), true, nil
}

// preJournaledKey is the context key of the preJournaled of a rerun.
type preJournaledKey struct{}

// preJournaled is, per table ID, what PrepareLargeWrite journaled.
type preJournaled map[string]*preTable

// preTable lists the keys (keys.ItemPrefix) journaled with their current
// item and the captures that every transaction doing so saw.
type preTable struct {
	captures []string
	keys     map[string]bool
}

// preJournalBytes bounds the item bytes journaled by one transaction of
// PrepareLargeWrite (each record holds the item twice).
const preJournalBytes = 2 << 20

// preJournal journals the current item of each target (one table) that
// exists, in as many transactions as their size needs. It returns nil
// when the table has no capture (or is gone).
func (s *Service) preJournal(ctx context.Context, tgs []engine.WriteTarget) (*preTable, error) {
	type step struct {
		n        int // targets handled
		keys     []string
		captures []string
		stop     bool
	}
	t0 := tgs[0].Table
	pt := &preTable{keys: map[string]bool{}}
	for i := 0; i < len(tgs); {
		r, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (step, error) {
			t, err := s.cat.Lookup(tr, t0.Name)
			if err != nil {
				return step{}, err
			}
			if t == nil || t.ID != t0.ID {
				return step{stop: true}, nil
			}
			ext, err := readExt(t)
			if err != nil {
				return step{}, err
			}
			if !ext.oldImages() {
				return step{stop: true}, nil
			}
			st := step{captures: ext.Captures}
			now := s.eng.Now().UnixMilli()
			bytes := 0
			var uv uint16
			for _, tg := range tgs[i:] {
				cur, err := engine.ReadItem(tr, t, tg.Key)
				if err != nil {
					return step{}, err
				}
				if st.n > 0 && bytes+cur.Size > preJournalBytes {
					break
				}
				st.n++
				if cur.Item == nil {
					continue // the old image is nil: small
				}
				bytes += cur.Size
				shard, err := shardOf(t.KeySchema, tg.Key)
				if err != nil {
					return step{}, err
				}
				k, err := keys.ItemPrefix(nil, t.KeySchema, tg.Key)
				if err != nil {
					return step{}, err
				}
				rec := &record{CreatedMs: now, Key: keyOnly(t.KeySchema, tg.Key), New: cur.Item, HasOld: true, Old: cur.Item}
				if err := s.writeRecord(tr, t.ID, shard, uv, rec); err != nil {
					return step{}, err
				}
				uv++
				st.keys = append(st.keys, string(k))
			}
			return st, nil
		})
		if err != nil {
			return nil, err
		}
		if r.stop {
			break
		}
		if i == 0 {
			pt.captures = r.captures
		} else {
			pt.captures = slices.DeleteFunc(pt.captures, func(c string) bool { return !slices.Contains(r.captures, c) })
		}
		for _, k := range r.keys {
			pt.keys[k] = true
		}
		i += r.n
	}
	if len(pt.keys) == 0 {
		return nil, nil
	}
	return pt, nil
}

// preJournaledFor reports whether the change of key in t may go without
// its old image: PrepareLargeWrite journaled the item, and every capture
// of the descriptor (read in this transaction) was on then.
func preJournaledFor(ctx context.Context, t *catalog.Table, ext Ext, key types.Item) bool {
	pre, _ := ctx.Value(preJournaledKey{}).(preJournaled)
	pt := pre[t.ID]
	if pt == nil {
		return false
	}
	for _, c := range ext.Captures {
		if !slices.Contains(pt.captures, c) {
			return false
		}
	}
	k, err := keys.ItemPrefix(nil, t.KeySchema, key)
	return err == nil && pt.keys[string(k)]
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
