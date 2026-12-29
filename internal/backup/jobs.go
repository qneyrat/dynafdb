package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Job kinds of the backup package.
const (
	// KindBackupCopy copies a table into a backup's image, one task per
	// segment of the item space (params: copyParams).
	KindBackupCopy = "backup.copy"
	// KindBackupUndo walks the journal written during the copy backwards and
	// puts back the old images, one task per journal shard: the image becomes
	// the table at the CreateBackup commit (params: copyParams).
	KindBackupUndo = "backup.undo"
	// KindBaseCopy copies a table into its PITR base image (params:
	// copyParams).
	KindBaseCopy = "backup.pitr-base"
	// KindRestore copies an image (a backup, or a PITR base) into a table
	// being restored, one task per segment (params: restoreParams).
	KindRestore = "backup.restore"
	// KindReplay replays the journal up to the cut onto a table being
	// restored to a point in time, one task per shard (params:
	// restoreParams).
	KindReplay = "backup.pitr-replay"
	// KindCompact folds the journal before a cut into the PITR base and
	// clears it, one task per shard (params: compactParams).
	KindCompact = "backup.pitr-compact"
	// KindMaintain is the periodic job: compactions, journal purge, PITR
	// state of disabled or dropped tables.
	KindMaintain = "backup.maintain"
)

type copyParams struct {
	Backup  string `json:"backup,omitempty"` // KindBackupCopy, KindBackupUndo
	Table   string `json:"table"`
	TableID string `json:"tableId"`
	Base    string `json:"base,omitempty"` // KindBaseCopy
}

type restoreParams struct {
	Target   string `json:"target"`
	TargetID string `json:"targetId"`
	// Image is copied into the target with key schema KS.
	Image string          `json:"image"`
	KS    types.KeySchema `json:"ks"`
	// Backup is set for RestoreTableFromBackup.
	Backup string `json:"backup,omitempty"`
	// Point in time: the source table's journal is replayed up to Cut
	// (exclusive), then the pin is removed.
	SourceID string             `json:"sourceId,omitempty"`
	Cut      *keys.Versionstamp `json:"cut,omitempty"`
	Pin      string             `json:"pin,omitempty"`
	// LogStart is the PITR state's: the replay starts there (absent in
	// jobs queued before it was recorded: the whole journal).
	LogStart *keys.Versionstamp `json:"logStart,omitempty"`
}

type compactParams struct {
	TableID string            `json:"tableId"`
	Base    string            `json:"base"`
	Cut     keys.Versionstamp `json:"cut"`
}

func decode[T any](j *jobs.Job) (T, error) {
	var p T
	if err := json.Unmarshal(j.Params, &p); err != nil {
		return p, fmt.Errorf("backup: job %s params: %w", j.ID, err)
	}
	return p, nil
}

// Register adds the job handlers and the maintenance schedule to reg.
func (s *Service) Register(reg *jobs.Registry) {
	reg.Register(KindBackupCopy, jobs.Handler{Step: s.backupCopyStep, OnComplete: s.backupCopyDone})
	reg.Register(KindBackupUndo, jobs.Handler{Step: s.backupUndoStep, OnComplete: s.backupUndoDone})
	reg.Register(KindBaseCopy, jobs.Handler{Step: s.baseCopyStep, OnComplete: s.baseCopyDone})
	reg.Register(KindRestore, jobs.Handler{Step: s.restoreStep, OnComplete: s.restoreDone})
	reg.Register(KindReplay, jobs.Handler{Step: s.replayStep, OnComplete: s.replayDone})
	reg.Register(KindCompact, jobs.Handler{Step: s.compactStep, OnComplete: s.compactDone})
	reg.Register(KindMaintain, jobs.Handler{Step: s.maintainStep})
	s.registerMaterialize(reg) // materialize.go (exports)
	// Single: no job while the last one is pending (maintainStep's pass
	// record covers runners of earlier versions, which enqueue anyway).
	reg.Schedule(jobs.Schedule{Kind: KindMaintain, Every: s.cfg.MaintainEvery, Single: true})
}

func (s *Service) enqueue(tr fdb.Transaction, kind string, params any, ranges [][2][]byte) error {
	_, err := s.enqueueID(tr, kind, params, ranges)
	return err
}

// enqueueID is enqueue returning the job's ID.
func (s *Service) enqueueID(tr fdb.Transaction, kind string, params any, ranges [][2][]byte) (string, error) {
	if s.cat.Jobs == nil {
		return "", fmt.Errorf("backup: no job queue (catalog.Jobs)")
	}
	return s.cat.Jobs.EnqueueTx(tr, kind, params, ranges)
}

// tableSegments are the copy ranges of a table's item space.
func (s *Service) tableSegments(prefix []byte) ([][2][]byte, error) {
	out := make([][2][]byte, s.cfg.Segments)
	for i := range out {
		b, e, err := keys.SegmentRange(prefix, i, s.cfg.Segments)
		if err != nil {
			return nil, err
		}
		out[i] = [2][]byte{b, e}
	}
	return out, nil
}

// shardRanges are one task per journal shard (the range is unused: the
// shard number is the task index).
func shardRanges() [][2][]byte {
	out := make([][2][]byte, LogShards)
	for i := range out {
		out[i] = [2][]byte{{byte(i)}, {byte(i)}}
	}
	return out
}

// sourceTable returns the table of p if it is still the same table (any
// status; a DELETING table keeps its data while a backup of it is being
// copied: DropGuard), else nil.
func (s *Service) sourceTable(tr fdb.ReadTransaction, name, id string) (*catalog.Table, error) {
	t, err := s.cat.Lookup(tr, name)
	if err != nil || t == nil || t.ID != id {
		return nil, err
	}
	return t, nil
}

// DropGuard keeps the data of a deleted table until its on-demand backups
// are copied (catalog.SetDropGuard); endCapture drops it then.
func (s *Service) DropGuard() catalog.DropGuard {
	return func(t *catalog.Table) bool {
		e, err := readExt(t)
		return err != nil || len(e.Captures) > 0
	}
}

// ---- On-demand backup: copy, then undo the changes made during the copy.

func (s *Service) backupCopyStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[copyParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	b, err := s.readBackup(tr, p.Backup)
	if err != nil {
		return jobs.Step{}, err
	}
	if b == nil || b.Status != StatusCreating {
		return jobs.Step{Done: true}, nil
	}
	t, err := s.sourceTable(tr, p.Table, p.TableID)
	if err != nil {
		return jobs.Step{}, err
	}
	if t == nil {
		// Dropped during the copy: its items are gone, the backup cannot be
		// completed. It ends DELETED (the undo phase then only ends the
		// capture) and its image is dropped.
		b.Status, b.Error = StatusDeleted, "source table deleted while the backup was being created"
		s.store.DropTx(tr, b.image())
		tr.Clear(s.l.orderKey(b.CreatedMs, b.ID))
		return jobs.Step{Done: true}, s.writeBackup(tr, b)
	}
	begin := task.Begin
	if task.Cursor != nil {
		begin = task.Cursor
	}
	img := b.image()
	next, err := s.copyRange(tr, t, begin, task.End, func(item types.Item, size int) error {
		return s.store.PutTx(tr, img, t.KeySchema, item, size, true)
	})
	if err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Cursor: next, Done: next == nil}, nil
}

// backupCopyDone ends the copy: this commit's versionstamp bounds the
// journal records to undo (every copy step read before it), and the undo
// job starts.
func (s *Service) backupCopyDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[copyParams](j)
	if err != nil {
		return err
	}
	b, err := s.readBackup(tr, p.Backup)
	if err != nil {
		return err
	}
	setVersionstamp(tr, s.l.captureEndKey(p.Backup))
	id, err := s.enqueueID(tr, KindBackupUndo, p, shardRanges())
	if err != nil || b == nil || b.Status != StatusCreating {
		return err
	}
	b.Job = id
	return s.writeBackup(tr, b)
}

// backupUndoStep puts back, newest first, the old image of every journal
// record of the shard committed after the capture started and before the
// copy ended. Per key, the last one applied is the oldest record's old
// image: the item as it was at the CreateBackup commit, whatever version
// the copy read it at. Records without an old image (PrepareLargeWrite)
// are skipped: the oldest record of a key after the start always has one.
func (s *Service) backupUndoStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[copyParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	b, err := s.readBackup(tr, p.Backup)
	if err != nil {
		return jobs.Step{}, err
	}
	if b == nil || b.Status != StatusCreating {
		return jobs.Step{Done: true}, nil
	}
	start, ok1, err := readVersionstamp(tr, s.l.captureKey(p.TableID, p.Backup))
	if err != nil {
		return jobs.Step{}, err
	}
	end, ok2, err := readVersionstamp(tr, s.l.captureEndKey(p.Backup))
	if err != nil {
		return jobs.Step{}, err
	}
	if !ok1 || !ok2 {
		return jobs.Step{}, fmt.Errorf("backup: capture bounds of %s missing", p.Backup)
	}
	shard := s.l.logShard(p.TableID, task.Index)
	lo := vsKey(shard, start)
	hi := vsKey(shard, end)
	if task.Cursor != nil {
		hi = task.Cursor
	}
	ents, more, err := readLog(tr.Snapshot(), shard, lo, hi, true, s.cfg.StepRecords, s.cfg.StepBytes)
	if err != nil {
		return jobs.Step{}, err
	}
	ks := b.Source.KeySchema
	last, err := lastPerKey(ks, ents, false) // newest first: the last is the oldest
	if err != nil {
		return jobs.Step{}, err
	}
	for _, e := range last {
		if !vsLess(start, e.VS) {
			continue // the capture's own commit (cannot hold records) or before
		}
		if !e.Rec.HasOld {
			// A write rerun after PrepareLargeWrite: an older record of the
			// key, after the start, holds the old image (in an older batch,
			// applied after this one).
			continue
		}
		if e.Rec.Old == nil {
			err = s.store.DeleteTx(tr, b.image(), ks, e.Rec.Key)
		} else {
			err = s.store.PutTx(tr, b.image(), ks, e.Rec.Old, types.ItemSize(e.Rec.Old), false)
		}
		if err != nil {
			return jobs.Step{}, err
		}
	}
	if !more {
		return jobs.Step{Done: true}, nil
	}
	return jobs.Step{Cursor: ents[len(ents)-1].Begin}, nil
}

// backupUndoDone makes the backup AVAILABLE and ends the capture.
func (s *Service) backupUndoDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[copyParams](j)
	if err != nil {
		return err
	}
	b, err := s.readBackup(tr, p.Backup)
	if err != nil || b == nil {
		return err
	}
	if b.Status == StatusCreating {
		items, size, err := s.store.StatsTx(tr, b.image())
		if err != nil {
			return err
		}
		b.Status, b.Items, b.Size, b.Job = StatusAvailable, items, size, ""
		if err := s.writeBackup(tr, b); err != nil {
			return err
		}
	}
	return s.endCapture(tr, p.Table, p.TableID, p.Backup)
}

// endCapture removes a capture from the table's Ext (when the table still
// exists) and its bounds.
func (s *Service) endCapture(tr fdb.Transaction, table, tableID, id string) error {
	tr.Clear(s.l.captureKey(tableID, id))
	tr.Clear(s.l.captureEndKey(id))
	cur, err := s.cat.ReadForUpdate(tr, table)
	if err != nil || cur == nil || cur.ID != tableID {
		return err
	}
	if e, err := readExt(cur); err == nil && cur.Status == catalog.StatusDeleting &&
		len(slices.DeleteFunc(slices.Clone(e.Captures), func(c string) bool { return c == id })) == 0 {
		// Deleted while its backup was copied: drop it now (the guard
		// lets it go once the descriptor has no capture).
		t := cur.Clone()
		delete(t.Ext, ExtName)
		if err := s.cat.Save(tr, t); err != nil {
			return err
		}
		return s.cat.DropTx(tr, table, tableID)
	}
	_, err = s.cat.MutateTx(tr, table, func(_ fdb.Transaction, t *catalog.Table) error {
		e, err := readExt(t)
		if err != nil {
			return err
		}
		e.Captures = slices.DeleteFunc(e.Captures, func(c string) bool { return c == id })
		return setExt(t, e)
	})
	return err
}

func setExt(t *catalog.Table, e Ext) error {
	if !e.logging() {
		delete(t.Ext, ExtName)
		return nil
	}
	return t.SetExt(ExtName, e)
}

// ---- PITR base.

func (s *Service) baseCopyStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[copyParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	st, err := s.readPITR(tr, p.TableID)
	if err != nil {
		return jobs.Step{}, err
	}
	if st == nil || !st.Enabled || st.Base != p.Base {
		return jobs.Step{Done: true}, nil
	}
	t, err := s.sourceTable(tr, p.Table, p.TableID)
	if err != nil || t == nil {
		return jobs.Step{Done: t == nil}, err
	}
	begin := task.Begin
	if task.Cursor != nil {
		begin = task.Cursor
	}
	next, err := s.copyRange(tr, t, begin, task.End, func(item types.Item, size int) error {
		return s.store.PutTx(tr, p.Base, t.KeySchema, item, size, true)
	})
	if err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Cursor: next, Done: next == nil}, nil
}

// baseCopyDone marks the base ready: restores may now ask for any time
// after this commit.
func (s *Service) baseCopyDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[copyParams](j)
	if err != nil {
		return err
	}
	st, err := s.readPITR(tr, p.TableID)
	if err != nil || st == nil || st.Base != p.Base {
		return err
	}
	st.BaseReady, st.BaseMs, st.BaseJob = true, s.nowMs(), ""
	st.BaseRestarts, st.BaseRetryMs, st.BaseError = 0, 0, ""
	setVersionstamp(tr, s.l.baseEndKey(p.TableID))
	return s.writePITR(tr, st)
}

// ---- Restores.

// target returns the table being restored when it is still that table and
// CREATING, else nil.
func (s *Service) target(tr fdb.ReadTransaction, p restoreParams) (*catalog.Table, error) {
	t, err := s.cat.Lookup(tr, p.Target)
	if err != nil || t == nil || t.ID != p.TargetID || t.Status != catalog.StatusCreating {
		return nil, err
	}
	return t, nil
}

func (s *Service) restoreStep(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[restoreParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	t, err := s.target(tr, p)
	if err != nil || t == nil {
		return jobs.Step{Done: t == nil}, err
	}
	begin := task.Begin
	if task.Cursor != nil {
		begin = task.Cursor
	}
	tx := s.restoreTx(tr)
	next, err := s.copyRange(tr, s.store.view(p.Image, p.KS), begin, task.End, func(item types.Item, _ int) error {
		return s.applyToTable(ctx, tx, t, item, item, true)
	})
	if err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Cursor: next, Done: next == nil}, nil
}

func (s *Service) restoreDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[restoreParams](j)
	if err != nil {
		return err
	}
	if p.Cut != nil {
		id, err := s.enqueueID(tr, KindReplay, p, shardRanges())
		if err != nil {
			return err
		}
		return s.trackRestore(tr, p, id)
	}
	return s.finishRestore(tr, p)
}

// replayStep applies, oldest first, the journal records of one shard of the
// source table committed before the cut onto the table being restored: per
// key the last applied is the newest before the cut.
func (s *Service) replayStep(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[restoreParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	t, err := s.target(tr, p)
	if err != nil || t == nil {
		return jobs.Step{Done: t == nil}, err
	}
	shard := s.l.logShard(p.SourceID, task.Index)
	lo, _ := shard.FDBRangeKeys()
	begin := lo.FDBKey()
	if p.LogStart != nil {
		begin = vsKey(shard, *p.LogStart)
	}
	if task.Cursor != nil {
		begin = task.Cursor
	}
	ents, more, err := readLog(tr.Snapshot(), shard, begin, vsKey(shard, *p.Cut), false, s.cfg.StepRecords, s.cfg.StepBytes)
	if err != nil {
		return jobs.Step{}, err
	}
	// Per key only the newest record of the batch counts (full images):
	// read those items in parallel, then write.
	last, err := lastPerKey(t.KeySchema, ents, false)
	if err != nil {
		return jobs.Step{}, err
	}
	keyList := make([]types.Item, len(last))
	for i, e := range last {
		keyList[i] = e.Rec.Key
	}
	olds, err := engine.ReadItems(tr, t, keyList)
	if err != nil {
		return jobs.Step{}, err
	}
	tx := s.restoreTx(tr)
	for i, e := range last {
		if err := s.applyWithOld(ctx, tx, t, e.Rec.Key, e.Rec.New, olds[i]); err != nil {
			return jobs.Step{}, err
		}
	}
	if !more {
		return jobs.Step{Done: true}, nil
	}
	return jobs.Step{Cursor: ents[len(ents)-1].End}, nil
}

// lastPerKey keeps, per item key, the last record of ents (the first when
// first is set), in their order of first appearance.
func lastPerKey(ks types.KeySchema, ents []logEntry, first bool) ([]logEntry, error) {
	idx := make(map[string]int, len(ents))
	var out []logEntry
	for _, e := range ents {
		k, err := keys.ItemPrefix(nil, ks, e.Rec.Key)
		if err != nil {
			return nil, err
		}
		if i, ok := idx[string(k)]; ok {
			if !first {
				out[i] = e
			}
			continue
		}
		idx[string(k)] = len(out)
		out = append(out, e)
	}
	return out, nil
}

func (s *Service) replayDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[restoreParams](j)
	if err != nil {
		return err
	}
	return s.finishRestore(tr, p)
}

// finishRestore makes the target ACTIVE and releases the backup or the
// PITR pin (and drops a temporary image).
func (s *Service) finishRestore(tr fdb.Transaction, p restoreParams) error {
	tr.Clear(s.l.restoreKey(p.TargetID))
	if p.Backup != "" {
		b, err := s.readBackup(tr, p.Backup)
		if err != nil {
			return err
		}
		if b != nil {
			b.Restoring = slices.DeleteFunc(b.Restoring, func(r TableRef) bool { return r.ID == p.TargetID })
			if err := s.writeBackup(tr, b); err != nil {
				return err
			}
		}
	}
	if p.Pin != "" {
		if err := s.unpin(tr, p.SourceID, p.Pin); err != nil {
			return err
		}
	}
	cur, err := s.cat.ReadForUpdate(tr, p.Target)
	if err != nil || cur == nil || cur.ID != p.TargetID || cur.Status != catalog.StatusCreating {
		return err
	}
	_, err = s.cat.MutateTx(tr, p.Target, func(_ fdb.Transaction, t *catalog.Table) error {
		t.Status = catalog.StatusActive
		delete(t.Ext, RestoreExtName)
		return nil
	})
	return err
}

func (s *Service) unpin(tr fdb.Transaction, tableID, pin string) error {
	st, err := s.readPITR(tr, tableID)
	if err != nil || st == nil {
		return err
	}
	if _, ok := st.Pins[pin]; !ok {
		return nil
	}
	delete(st.Pins, pin)
	tr.Clear(s.l.pinLeaseKey(tableID, pin))
	return s.writePITR(tr, st)
}

// ---- Compaction: fold the journal before a cut into the base.

func (s *Service) compactStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[compactParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	st, err := s.readPITR(tr, p.TableID)
	if err != nil {
		return jobs.Step{}, err
	}
	if st == nil || !st.Compacting || st.Base != p.Base || st.CompactVS != p.Cut {
		return jobs.Step{Done: true}, nil
	}
	shard := s.l.logShard(p.TableID, task.Index)
	lo, _ := shard.FDBRangeKeys()
	from := vsKey(shard, st.LogStart)
	ents, more, err := readLog(tr, shard, from, vsKey(shard, p.Cut), false, s.cfg.StepRecords, s.cfg.StepBytes)
	if err != nil {
		return jobs.Step{}, err
	}
	if len(ents) == 0 {
		// Nothing of this period before the cut: the records before
		// LogStart (an earlier period's) are cleared all the same.
		tr.ClearRange(fdb.KeyRange{Begin: lo.FDBKey(), End: from})
		return jobs.Step{Done: true}, nil
	}
	ks, err := s.baseKeySchema(tr, st)
	if err != nil {
		return jobs.Step{}, err
	}
	last, err := lastPerKey(ks, ents, false)
	if err != nil {
		return jobs.Step{}, err
	}
	for _, e := range last {
		if e.Rec.New == nil {
			err = s.store.DeleteTx(tr, p.Base, ks, e.Rec.Key)
		} else {
			err = s.store.PutTx(tr, p.Base, ks, e.Rec.New, types.ItemSize(e.Rec.New), false)
		}
		if err != nil {
			return jobs.Step{}, err
		}
	}
	// From the shard's start: the records before LogStart are of no use
	// either (no capture holds the journal during a compaction).
	tr.ClearRange(fdb.KeyRange{Begin: lo.FDBKey(), End: ents[len(ents)-1].End})
	return jobs.Step{Done: !more}, nil
}

// baseKeySchema is the key schema of the table owning a PITR state.
func (s *Service) baseKeySchema(tr fdb.ReadTransaction, st *PITR) (types.KeySchema, error) {
	t, err := s.cat.Lookup(tr, st.TableName)
	if err != nil {
		return types.KeySchema{}, err
	}
	if t == nil || t.ID != st.TableID {
		return types.KeySchema{}, fmt.Errorf("backup: table %s of PITR state gone", st.TableName)
	}
	return t.KeySchema, nil
}

func (s *Service) compactDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[compactParams](j)
	if err != nil {
		return err
	}
	st, err := s.readPITR(tr, p.TableID)
	if err != nil || st == nil || !st.Compacting || st.CompactVS != p.Cut {
		return err
	}
	return s.endCompaction(tr, st)
}

// endCompaction ends st's compaction (done, or its job failed: a partial
// compaction is consistent, see failure.go): the base holds every change
// before CompactVS once the remaining journal is replayed, which becomes
// the earliest point; the restores that waited start.
func (s *Service) endCompaction(tr fdb.Transaction, st *PITR) error {
	st.Compacting, st.BaseMs, st.CompactJob = false, st.CompactMs, ""
	tr.Set(s.l.baseEndKey(st.TableID), st.CompactVS[:])
	waiting := st.Waiting
	st.Waiting = nil
	if err := s.writePITR(tr, st); err != nil {
		return err
	}
	for _, raw := range waiting {
		var rp restoreParams
		if err := json.Unmarshal(raw, &rp); err != nil {
			return err
		}
		if err := s.startPITRRestore(tr, rp); err != nil {
			return err
		}
	}
	return nil
}

// startPITRRestore enqueues the copy of the base into the target (the
// replay follows).
func (s *Service) startPITRRestore(tr fdb.Transaction, p restoreParams) error {
	ranges, err := s.imageSegments(p.Image)
	if err != nil {
		return err
	}
	id, err := s.enqueueID(tr, KindRestore, p, ranges)
	if err != nil {
		return err
	}
	return s.trackRestore(tr, p, id)
}

func (s *Service) imageSegments(image string) ([][2][]byte, error) {
	out := make([][2][]byte, s.cfg.Segments)
	for i := range out {
		b, e, err := s.store.SegmentRange(image, i, s.cfg.Segments)
		if err != nil {
			return nil, err
		}
		out[i] = [2][]byte{b, e}
	}
	return out, nil
}
