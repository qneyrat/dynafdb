package index

import (
	"bytes"
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Hook maintains the LSIs and GSIs of a table in the transaction of every
// item write (decision D6) and validates their key attributes in written
// items. Register it with engine.AddHook (the server's indexes feature
// does).
type Hook struct{}

var (
	_ engine.MutationHook  = Hook{}
	_ engine.ItemValidator = Hook{}
)

// Name implements engine.MutationHook.
func (Hook) Name() string { return "index" }

// OnMutation implements engine.MutationHook: for each maintained index, the
// entry of the old item is cleared and the entry of the new one set when
// the entry key changes (blind writes: no read, no conflict), and the
// index write units are charged when the projected entry changes.
func (Hook) OnMutation(_ context.Context, m *engine.Mutation) error {
	t := m.Table
	for _, ix := range t.LSIs {
		if err := apply(m, t, ix); err != nil {
			return err
		}
	}
	for _, ix := range t.GSIs {
		if !Maintained(ix) {
			continue
		}
		if err := apply(m, t, ix); err != nil {
			return err
		}
	}
	return nil
}

func apply(m *engine.Mutation, t *catalog.Table, ix *catalog.Index) error {
	oldKey, oldOK, err := EntryKey(t, ix, m.Old)
	if err != nil {
		return err
	}
	newKey, newOK, err := EntryKey(t, ix, m.New)
	if err != nil {
		return err
	}
	if !oldOK && !newOK {
		return nil
	}
	sameKey := oldOK && newOK && bytes.Equal(oldKey, newKey)
	if !sameKey {
		if oldOK {
			m.Tx.Tr.Clear(fdb.Key(oldKey))
		}
		if newOK {
			m.Tx.Tr.Set(fdb.Key(newKey), nil)
		}
	}
	if m.Consumed == nil {
		return nil
	}
	var oldEntry, newEntry types.Item
	if oldOK {
		oldEntry = Project(t, ix, m.Old)
	}
	if newOK {
		newEntry = Project(t, ix, m.New)
	}
	if sameKey && types.EqualItems(oldEntry, newEntry) {
		return nil // the entry does not change: DynamoDB charges nothing
	}
	oldSize, newSize := 0, 0
	if oldOK {
		oldSize = entrySize(ix, oldEntry)
	}
	if newOK {
		newSize = entrySize(ix, newEntry)
	}
	units := capacity.IndexWriteUnits(oldSize, newSize, sameKey)
	if ix.Global {
		m.Consumed.AddGSI(ix.Name, units)
	} else {
		m.Consumed.AddLSI(ix.Name, units)
	}
	return nil
}
