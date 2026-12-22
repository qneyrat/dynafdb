package backup

import (
	"context"
	"encoding/json"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// maintainCursor is the progress of a maintenance run: phase "f" walks the
// backups being created and phase "r" the restores in progress (their
// failure path, failure.go), phase "p" the PITR states, phase "l" the
// tables that have a journal.
type maintainCursor struct {
	Phase string `json:"phase"`
	After string `json:"after,omitempty"`
}

const maintainBatch = 8

// maintainStep handles a few tables per step:
//
//   - backups, restores and compactions whose job failed, was aborted or
//     deleted: ended (failure.go);
//   - PITR state of a dropped table, or disabled: base, journal and state
//     removed once no restore reads them;
//   - enabled, base ready, no restore reading it, no on-demand backup
//     being taken, and the base older than the recovery window by more
//     than CompactEvery: a compaction starts, to the cut of the window's
//     start;
//   - a journal without PITR and without capture (an on-demand backup that
//     ended): cleared.
func (s *Service) maintainStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	c := maintainCursor{Phase: "f"}
	if task.State != nil {
		if err := json.Unmarshal(task.State, &c); err != nil {
			return jobs.Step{}, err
		}
	}
	var next string
	var err error
	switch c.Phase {
	case "f":
		next, err = s.maintainBackups(tr, c.After)
	case "r":
		next, err = s.maintainRestores(tr, c.After)
	case "p":
		next, err = s.maintainPITR(tr, c.After)
	case "l":
		next, err = s.maintainJournals(tr, c.After)
	}
	if err != nil {
		return jobs.Step{}, err
	}
	if next == "" {
		following := map[string]string{"f": "r", "r": "p", "p": "l"}[c.Phase]
		if following == "" {
			return jobs.Step{Done: true}, nil
		}
		c = maintainCursor{Phase: following}
	} else {
		c.After = next
	}
	st, err := json.Marshal(c)
	return jobs.Step{State: st}, err
}

// ids lists up to maintainBatch table IDs that have keys under tag, after
// the given one ("" when none remain).
func (s *Service) ids(tr fdb.ReadTransaction, tag, after string) ([]string, error) {
	sub := s.l.sub.Sub(tag)
	b, e := sub.FDBRangeKeys()
	begin := b.FDBKey()
	if after != "" {
		_, ae := sub.Sub(after).FDBRangeKeys()
		begin = ae.FDBKey()
	}
	var out []string
	for len(out) < maintainBatch {
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: e}, fdb.RangeOptions{Limit: 1}).GetSliceWithError()
		if err != nil || len(kvs) == 0 {
			return out, err
		}
		t, err := sub.Unpack(kvs[0].Key)
		if err != nil || len(t) == 0 {
			return out, errCorrupt
		}
		id, _ := t[0].(string)
		out = append(out, id)
		_, ne := sub.Sub(id).FDBRangeKeys()
		begin = ne.FDBKey()
	}
	return out, nil
}

func (s *Service) maintainPITR(tr fdb.Transaction, after string) (string, error) {
	ids, err := s.ids(tr.Snapshot(), "p", after)
	if err != nil || len(ids) == 0 {
		return "", err
	}
	for _, id := range ids {
		st, err := s.readPITR(tr, id)
		if err != nil {
			return "", err
		}
		if st == nil {
			continue
		}
		if ended, err := s.maybeFailCompaction(tr, st); err != nil {
			return "", err
		} else if ended {
			continue
		}
		t, err := s.cat.Lookup(tr, st.TableName)
		if err != nil {
			return "", err
		}
		alive := t != nil && t.ID == st.TableID && t.Status != catalog.StatusDeleting
		if !alive || !st.Enabled {
			if len(st.Pins) == 0 && !st.Compacting {
				if err := s.dropPITR(tr, id, st); err != nil {
					return "", err
				}
			}
			continue
		}
		if err := s.maybeCompact(tr, t, st); err != nil {
			return "", err
		}
	}
	if len(ids) < maintainBatch {
		return "", nil
	}
	return ids[len(ids)-1], nil
}

// maybeCompact starts a compaction when the base lags the window start by
// more than CompactEvery and nothing reads it: no restore pinned, and no
// on-demand backup (or move) being taken, whose undo reads the journal
// records the compaction would clear. A capture started later is safe:
// the compaction's cut is before its start (capturing reads the capture
// start keys with a conflict).
func (s *Service) maybeCompact(tr fdb.Transaction, t *catalog.Table, st *PITR) error {
	if !st.BaseReady || st.Compacting || len(st.Pins) > 0 {
		return nil
	}
	if busy, err := s.capturing(tr, t.ID); err != nil || busy {
		return err
	}
	start := s.cfg.Now().Add(-time.Duration(st.Days) * s.cfg.Day)
	if start.UnixMilli()-st.BaseMs <= s.cfg.CompactEvery.Milliseconds() {
		return nil
	}
	rv, err := tr.GetReadVersion().Get()
	if err != nil {
		return err
	}
	cut := versionVS(rv)
	tMs := start.UnixMilli()
	lowMs := tMs - 2*s.cfg.CutMargin.Milliseconds()
	for shard := range LogShards {
		v, ok, err := firstAfter(tr.Snapshot(), s.l.logShard(t.ID, shard), lowMs, tMs, cut)
		if err != nil {
			return err
		}
		if ok && vsLess(v, cut) {
			cut = v
		}
	}
	be, ok, err := readVersionstamp(tr, s.l.baseEndKey(t.ID))
	if err != nil || !ok || !vsLess(be, cut) {
		return err // nothing to fold beyond the base's end
	}
	id, err := s.enqueueID(tr, KindCompact, compactParams{TableID: t.ID, Base: st.Base, Cut: cut}, shardRanges())
	if err != nil {
		return err
	}
	st.Compacting, st.CompactVS, st.CompactMs, st.CompactJob = true, cut, tMs, id
	return s.writePITR(tr, st)
}

func (s *Service) maintainJournals(tr fdb.Transaction, after string) (string, error) {
	ids, err := s.ids(tr.Snapshot(), "l", after)
	if err != nil || len(ids) == 0 {
		return "", err
	}
	for _, id := range ids {
		v, err := tr.Get(s.l.pitrKey(id)).Get()
		if err != nil {
			return "", err
		}
		if v != nil {
			continue // PITR state (enabled, or cleaned up in phase "p")
		}
		busy, err := s.capturing(tr, id)
		if err != nil {
			return "", err
		}
		if busy {
			continue // an on-demand backup of the table is being taken
		}
		b, e := s.l.logTable(id).FDBRangeKeys()
		tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	}
	if len(ids) < maintainBatch {
		return "", nil
	}
	return ids[len(ids)-1], nil
}
