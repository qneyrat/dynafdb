package backup

import (
	"context"
	"encoding/json"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// maintainCursor is the progress of a maintenance run: phase "f" walks the
// backups being created and phase "r" the restores in progress (their
// failure path, failure.go), phase "p" the PITR states, phase "l" the
// tables that have a journal.
type maintainCursor struct {
	Phase string `json:"phase"`
	After string `json:"after,omitempty"`
	// Mark is markStart's search in progress (phase "p"), one journal
	// shard per step.
	Mark *markCursor `json:"mark,omitempty"`
}

// markCursor is the progress of markStart's search for one table: the
// next shard to search and the smallest versionstamp found so far (at
// first the read version of the step that began the search).
type markCursor struct {
	TableID   string            `json:"table"`
	EnabledMs int64             `json:"enabled"`
	Shard     int               `json:"shard"`
	Start     keys.Versionstamp `json:"start"`
}

const maintainBatch = 8

// maintainStep handles a few tables per step:
//
//   - backups, restores and compactions whose job failed, was aborted or
//     deleted: ended; a PITR base copy in that state: started again
//     (failure.go);
//   - MaterializeAt pins whose lease expired: removed (read.go);
//   - PITR state of a dropped table, or disabled: base, journal and state
//     removed once no restore reads them;
//   - enabled by a version that did not record PITR.LogStart, no restore
//     reading it and no compaction: LogStart is set (markStart, one
//     journal shard per step, then a step that writes it);
//   - enabled, base ready, no restore reading it, no on-demand backup
//     being taken, and the base older than the recovery window by more
//     than CompactEvery: a compaction starts, to the cut of the window's
//     start;
//   - a journal without PITR and without capture (an on-demand backup that
//     ended): cleared.
//
// One pass at a time: the schedule is Single (jobs.Schedule), and the
// first step records the job at ('m'); a maintenance job that starts while
// another one's pass is unfinished (its job pending, e.g. retrying a
// failing step; enqueued by hand, or by a runner of a version without
// Single) ends at once without doing anything, so that passes do not pile
// up behind a stuck one. The last step clears the record; a job that
// failed, was aborted or deleted leaves it, and the next one takes over.
func (s *Service) maintainStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	c := maintainCursor{Phase: "f"}
	if task.State != nil {
		if err := json.Unmarshal(task.State, &c); err != nil {
			return jobs.Step{}, err
		}
	} else if other, err := s.otherPass(tr, task.Job.ID); err != nil || other {
		return jobs.Step{Done: err == nil}, err
	}
	var next string
	var err error
	switch c.Phase {
	case "f":
		next, err = s.maintainBackups(tr, c.After)
	case "r":
		next, err = s.maintainRestores(tr, c.After)
	case "p":
		if c.Mark != nil {
			done, err := s.markShard(tr, c.Mark)
			if err != nil {
				return jobs.Step{}, err
			}
			if done {
				c.Mark = nil // c.After is the table: the pass goes on after it
			}
			st, err := json.Marshal(c)
			return jobs.Step{State: st}, err
		}
		next, c.Mark, err = s.maintainPITR(tr, c.After)
	case "l":
		next, err = s.maintainJournals(tr, c.After)
	}
	if err != nil {
		return jobs.Step{}, err
	}
	if next == "" {
		following := map[string]string{"f": "r", "r": "p", "p": "l"}[c.Phase]
		if following == "" {
			return jobs.Step{Done: true}, s.endPass(tr, task.Job.ID)
		}
		c = maintainCursor{Phase: following}
	} else {
		c.After = next
	}
	st, err := json.Marshal(c)
	return jobs.Step{State: st}, err
}

// jobReader reads a job in a transaction (*jobs.Queue). catalog.Jobs is
// only a catalog.JobEnqueuer: a queue without JobTx cannot tell whether
// the holder of the pass record still runs.
type jobReader interface {
	JobTx(fdb.ReadTransaction, string) (*jobs.Job, error)
}

// The queue every wiring uses must stay a jobReader (a build error, not a
// silent loss of the guard).
var _ jobReader = (*jobs.Queue)(nil)

// otherPass reports whether a maintenance job other than id holds the
// pass record and may still run (pending); otherwise id takes the record.
// The record is read with a conflict: of two jobs starting together, one
// retries and sees the other. With a catalog.Jobs that is not a jobReader
// (every wiring uses *jobs.Queue, which is) every job takes the record:
// passes are not deduplicated, as before.
func (s *Service) otherPass(tr fdb.Transaction, id string) (bool, error) {
	cur, err := tr.Get(s.l.maintainKey()).Get()
	if err != nil {
		return false, err
	}
	if cur != nil && string(cur) != id {
		if q, ok := s.cat.Jobs.(jobReader); ok {
			j, err := q.JobTx(tr, string(cur))
			if err != nil {
				return false, err
			}
			if j != nil && !j.Finished() {
				return true, nil
			}
		}
	}
	tr.Set(s.l.maintainKey(), []byte(id))
	return false, nil
}

// endPass clears the pass record of job id (the last step of its pass).
func (s *Service) endPass(tr fdb.Transaction, id string) error {
	cur, err := tr.Get(s.l.maintainKey()).Get()
	if err != nil {
		return err
	}
	if string(cur) == id {
		tr.Clear(s.l.maintainKey())
	}
	return nil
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

// maintainPITR handles the PITR states after the given table; it returns
// the last one handled ("" when none remain), and the search markStart
// begins, if any: the pass stops at that table until the search is done.
func (s *Service) maintainPITR(tr fdb.Transaction, after string) (string, *markCursor, error) {
	ids, err := s.ids(tr.Snapshot(), "p", after)
	if err != nil || len(ids) == 0 {
		return "", nil, err
	}
	for _, id := range ids {
		st, err := s.readPITR(tr, id)
		if err != nil {
			return "", nil, err
		}
		if st == nil {
			continue
		}
		if err := s.expireReadPins(tr, st); err != nil {
			return "", nil, err
		}
		if ended, err := s.maybeFailCompaction(tr, st); err != nil {
			return "", nil, err
		} else if ended {
			continue
		}
		t, err := s.cat.Lookup(tr, st.TableName)
		if err != nil {
			return "", nil, err
		}
		alive := t != nil && t.ID == st.TableID && t.Status != catalog.StatusDeleting
		if !alive || !st.Enabled {
			if len(st.Pins) == 0 && !st.Compacting {
				if err := s.dropPITR(tr, id, st); err != nil {
					return "", nil, err
				}
			}
			continue
		}
		if err := s.maybeRestartBase(tr, t, st); err != nil {
			return "", nil, err
		}
		if m, err := s.markStart(tr, t.ID, st); err != nil || m != nil {
			return id, m, err // the search runs in the next steps
		}
		if err := s.maybeCompact(tr, t, st); err != nil {
			return "", nil, err
		}
	}
	if len(ids) < maintainBatch {
		return "", nil, nil
	}
	return ids[len(ids)-1], nil, nil
}

// markStart sets PITR.LogStart of a state enabled by a version that did
// not record it (zero: its replays read the whole journal), so that its
// replays stop applying the journal records left before the enable (an
// on-demand backup's capture, a move, an earlier PITR period), which may
// predate changes made while the journal was off. The enable's read
// version is unknown; its request time EnabledMs is: every write
// committed after the enable was created after EnabledMs - CutMargin
// (Config.CutMargin bounds how far record times are out of commit order),
// so the start is the cut of that time (cut.go): the smallest
// versionstamp of a record created at or after it, over all shards, or
// the read version of the transaction that began the search when there is
// none. Only records
// created before it are skipped; stale records created within CutMargin
// of the enable are still replayed (as before), and a state that already
// compacted had the stale records before its first cut applied to its
// base. Not while a restore or a read holds the journal (pins: their
// replay keeps the start it began with) or a compaction runs.
//
// markStart only begins the search and returns its cursor (nil when the
// state needs none): each search of a shard scans about 2 * CutMargin of
// the table's records in it, so the shards are searched one per step
// (markShard), as cutAt searches them one per transaction, and a busy
// table does not make the maintenance step outrun the transaction limits
// at every attempt (the job would end FAILED, and every later pass stop
// at the same table).
func (s *Service) markStart(tr fdb.Transaction, tableID string, st *PITR) (*markCursor, error) {
	if !needsStart(st) {
		return nil, nil
	}
	rv, err := tr.GetReadVersion().Get()
	if err != nil {
		return nil, err
	}
	return &markCursor{TableID: tableID, EnabledMs: st.EnabledMs, Start: versionVS(rv)}, nil
}

// needsStart reports whether markStart sets the state's LogStart.
func needsStart(st *PITR) bool {
	return st.Enabled && st.LogStart == (keys.Versionstamp{}) && len(st.Pins) == 0 && !st.Compacting && st.EnabledMs != 0
}

// markShard searches the next shard of m. After the last one it sets
// LogStart, if the state still needs it and was not enabled again since
// the search began (otherwise the next pass searches again), and reports
// the search done. Capping the start at the first step's read version is
// safe: whatever commits after it committed after the enable, so was
// created after the bound.
func (s *Service) markShard(tr fdb.Transaction, m *markCursor) (bool, error) {
	tMs := m.EnabledMs - s.cfg.CutMargin.Milliseconds() - 1 // created after tMs: at or after the bound
	lowMs := tMs - 2*s.cfg.CutMargin.Milliseconds()
	v, ok, err := firstAfter(tr.Snapshot(), s.l.logShard(m.TableID, m.Shard), lowMs, tMs, m.Start)
	if err != nil {
		return false, err
	}
	if ok && vsLess(v, m.Start) {
		m.Start = v
	}
	m.Shard++
	if s.afterMarkShard != nil {
		s.afterMarkShard(m.Shard - 1)
	}
	if m.Shard < LogShards {
		return false, nil
	}
	st, err := s.readPITR(tr, m.TableID)
	if err != nil || st == nil || st.TableID != m.TableID || st.EnabledMs != m.EnabledMs || !needsStart(st) {
		return err == nil, err
	}
	st.LogStart = m.Start
	return true, s.writePITR(tr, st)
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
