package backup

import (
	"bytes"
	"context"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Support for moving a table to another cell (package migrate, P6). The
// move reuses the journal: TapTx turns it on (new images only, Ext.Moves)
// and holds it, so that the maintenance job neither clears it (no PITR,
// no capture) nor drops it when the table leaves the cell's catalog (the
// hold is a capture start key: capturing reports it); ReadJournal and
// ApplyChangesTx replay it into the copy in the target cell.

func moveHold(id string) string { return "move-" + id }

// TapTx turns the journal of t on for move id: t (a copy the caller saves
// in tr, catalog.MutateTx) gets id in Ext.Moves, and the hold key records
// the versionstamp of tr's commit. Every change committed after it is in
// the journal (writes read the descriptor with a conflict).
func (s *Service) TapTx(tr fdb.Transaction, t *catalog.Table, id string) error {
	e, err := readExt(t)
	if err != nil {
		return err
	}
	if !slices.Contains(e.Moves, id) {
		e.Moves = append(e.Moves, id)
	}
	if err := setExt(t, e); err != nil {
		return err
	}
	setVersionstamp(tr, s.l.captureKey(t.ID, moveHold(id)))
	// Pin the PITR history too: no compaction during the move, and no
	// drop while the table is out of the catalog (fenced; an abort puts
	// it back with its history).
	st, err := s.readPITR(tr, t.ID)
	if err != nil || st == nil {
		return err
	}
	if st.Pins == nil {
		st.Pins = map[string]keys.Versionstamp{}
	}
	st.Pins[moveHold(id)] = keys.Versionstamp{}
	return s.writePITR(tr, st)
}

// UntapTx ends move id: its hold is removed, and id leaves t's Ext.Moves
// when t is not nil (the caller saves it). The maintenance job then clears
// the journal if nothing else needs it.
func (s *Service) UntapTx(tr fdb.Transaction, t *catalog.Table, tableID, id string) error {
	tr.Clear(s.l.captureKey(tableID, moveHold(id)))
	st, err := s.readPITR(tr, tableID)
	if err != nil {
		return err
	}
	if _, pinned := st.pinned(moveHold(id)); pinned {
		delete(st.Pins, moveHold(id))
		if err := s.writePITR(tr, st); err != nil {
			return err
		}
	}
	if t == nil {
		return nil
	}
	e, err := readExt(t)
	if err != nil {
		return err
	}
	e.Moves = slices.DeleteFunc(e.Moves, func(m string) bool { return m == id })
	return setExt(t, e)
}

// TapStart returns the versionstamp of the commit that turned the journal
// on for move id (ok false before it, or once untapped).
func (s *Service) TapStart(tr fdb.ReadTransaction, tableID, id string) (keys.Versionstamp, bool, error) {
	return readVersionstamp(tr, s.l.captureKey(tableID, moveHold(id)))
}

// Change is one journal record read back for a move: the item's key and
// its new image (nil for a deletion).
type Change struct {
	VS       keys.Versionstamp
	Key, New types.Item
}

// JournalKey is the first key of journal shard shard of table tableID at
// or after vs: the start of a replay from vs.
func (s *Service) JournalKey(tableID string, shard int, vs keys.Versionstamp) []byte {
	return vsKey(s.l.logShard(tableID, shard), vs)
}

// ReadJournal reads up to limit whole records (and about maxBytes) of one
// journal shard from key begin (JournalKey, or a previous next) to the
// record at versionstamp end (excluded), oldest first. next is where to
// resume; more reports whether records remain before end.
func (s *Service) ReadJournal(tr fdb.ReadTransaction, tableID string, shard int, begin []byte, end keys.Versionstamp, limit, maxBytes int) (out []Change, next []byte, more bool, err error) {
	sh := s.l.logShard(tableID, shard)
	ents, more, err := readLog(tr, sh, fdb.Key(begin), vsKey(sh, end), false, limit, maxBytes)
	if err != nil {
		return nil, nil, false, err
	}
	out = make([]Change, len(ents))
	for i, e := range ents {
		out[i] = Change{VS: e.VS, Key: e.Rec.Key, New: e.Rec.New}
	}
	next = begin
	if len(ents) > 0 {
		next = ents[len(ents)-1].End
	}
	return out, next, more, nil
}

// ApplyChangesTx applies changes (oldest first) to table t in tx: per key
// only the newest counts (full images), written through engine.Apply so
// that the mutation hooks maintain t's indexes, TTL entries and counters.
// Replaying the same changes again leaves the same result.
func (s *Service) ApplyChangesTx(ctx context.Context, tx *engine.Tx, t *catalog.Table, changes []Change) error {
	ents := make([]logEntry, len(changes))
	for i, c := range changes {
		ents[i] = logEntry{VS: c.VS, Rec: &record{Key: c.Key, New: c.New}}
	}
	last, err := lastPerKey(t.KeySchema, ents, false)
	if err != nil {
		return err
	}
	keyList := make([]types.Item, len(last))
	for i, e := range last {
		keyList[i] = e.Rec.Key
	}
	olds, err := engine.ReadItems(tx.Tr, t, keyList)
	if err != nil {
		return err
	}
	for i, e := range last {
		if err := s.applyWithOld(ctx, tx, t, e.Rec.Key, e.Rec.New, olds[i]); err != nil {
			return err
		}
	}
	return nil
}

// PutItemsTx writes items into table t in tx through engine.Apply (fresh:
// the keys are known to be absent, nothing is read first).
func (s *Service) PutItemsTx(ctx context.Context, tx *engine.Tx, t *catalog.Table, items []types.Item, fresh bool) error {
	for _, it := range items {
		if err := s.applyToTable(ctx, tx, t, it, it, fresh); err != nil {
			return err
		}
	}
	return nil
}

// MoveState is what a move needs to know of a table's backups.
type MoveState struct {
	// PITR is set when point-in-time recovery is enabled, with its
	// recovery period.
	PITR bool
	Days int32
	// Busy says why the table cannot move now ("" when it can): an
	// on-demand backup being taken, a point-in-time restore or an export
	// reading its history, a compaction.
	Busy string
}

// MoveStateTx reads the backup state of t for a move (id: the move, whose
// own hold does not count).
func (s *Service) MoveStateTx(tr fdb.ReadTransaction, t *catalog.Table, id string) (MoveState, error) {
	var ms MoveState
	e, err := readExt(t)
	if err != nil {
		return ms, err
	}
	if len(e.Captures) > 0 {
		ms.Busy = "an on-demand backup of the table is being created"
		return ms, nil
	}
	b, en := s.l.sub.Sub("s", t.ID).FDBRangeKeys()
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: b, End: en}, fdb.RangeOptions{}).GetSliceWithError()
	if err != nil {
		return ms, err
	}
	for _, kv := range kvs {
		if !bytes.Equal(kv.Key, s.l.captureKey(t.ID, moveHold(id))) {
			ms.Busy = "an on-demand backup of the table is being created"
			return ms, nil
		}
	}
	st, err := s.readPITR(tr, t.ID)
	if err != nil {
		return ms, err
	}
	if st != nil && st.Enabled {
		ms.PITR, ms.Days = true, st.Days
		others := len(st.Pins)
		if _, own := st.pinned(moveHold(id)); own {
			others--
		}
		switch {
		case others > 0 || len(st.Waiting) > 0:
			ms.Busy = "a point-in-time restore or an export is reading the table's history"
		case st.Compacting:
			ms.Busy = "the point-in-time recovery history is being compacted"
		}
	}
	return ms, nil
}

// EnablePITRTx enables point-in-time recovery on t (already saved in tr)
// with a recovery period of days, as UpdateContinuousBackups does: the
// journal starts with tr's commit and the base copy job is queued. The
// history of t in another cell does not follow it: the restorable window
// opens when this cell's base copy ends.
func (s *Service) EnablePITRTx(tr fdb.Transaction, t *catalog.Table, days int32) error {
	st, err := s.readPITR(tr, t.ID)
	if err != nil {
		return err
	}
	_, err = s.enableTx(tr, t, st, &days)
	return err
}

// ForgetTableTx removes the PITR state, base and journal this cell keeps
// for table id (a table that left the cell, or a remnant of an earlier
// stay), unless a restore or an export still reads them or a backup of
// it is being taken; it reports whether everything is gone.
func (s *Service) ForgetTableTx(tr fdb.Transaction, tableID string) (bool, error) {
	st, err := s.readPITR(tr, tableID)
	if err != nil {
		return false, err
	}
	if st != nil {
		if len(st.Pins) > 0 || st.Compacting {
			return false, nil
		}
		s.store.DropTx(tr, st.Base)
		tr.Clear(s.l.pitrKey(tableID))
		tr.Clear(s.l.baseEndKey(tableID))
		pb, pe := s.l.pinLeases(tableID).FDBRangeKeys()
		tr.ClearRange(fdb.KeyRange{Begin: pb, End: pe})
	}
	busy, err := s.capturing(tr, tableID)
	if err != nil || busy {
		return false, err
	}
	b, e := s.l.logTable(tableID).FDBRangeKeys()
	tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	return true, nil
}

// pinned reports whether pin holds the history of st (nil st: no).
func (st *PITR) pinned(pin string) (keys.Versionstamp, bool) {
	if st == nil {
		return keys.Versionstamp{}, false
	}
	v, ok := st.Pins[pin]
	return v, ok
}
