package backup

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// Failure path of the backup and restore jobs. A job that ends FAILED
// (MaxFailures failed steps), ABORTED (dynafdbctl jobs abort) or that was
// deleted never completes: the maintenance job (phases "f" and "r", then
// the compactions in maintainPITR) finds the backups, restores and
// compactions whose current job is in that state and ends them, in the
// transaction that reads the job (a concurrent Retry or Abort conflicts).
//
//   - Backup (backup.copy or backup.undo): status DELETED with Error
//     "backup failed: ...", like a backup whose table was dropped during
//     the copy; its image and listing entry are dropped and its capture
//     ends (endCapture: the journal stops keeping old images, and a table
//     deleted meanwhile, held DELETING by DropGuard, is dropped). The next
//     maintenance pass clears the journal of a table without PITR.
//     DescribeBackup answers it DELETED, ListBackups no longer lists it,
//     RestoreTableFromBackup answers BackupNotFoundException.
//   - Restore (backup.restore or backup.pitr-replay): the target, CREATING,
//     is dropped (DescribeTable: ResourceNotFoundException; its name is
//     free), the backup is no longer in use, the PITR pin is released.
//   - Compaction (backup.pitr-compact): ended as if done (endCompaction).
//     A partial compaction is consistent: every journal record it folded
//     into the base is before CompactVS and was cleared shard by shard
//     after being applied, the others are still in the journal, and a
//     restore replays each shard from its start; restores that waited start.
//
// A job retried after its cleanup does nothing: its steps see the backup
// DELETED or the target gone and end; backupCopyDone then enqueues an undo
// that ends at once, and the OnComplete hooks only touch what still
// belongs to them. A PITR restore waiting for a compaction has no job yet
// (restoreState.Job empty) and is left alone. Backups and restores started
// before their job was recorded (Backup.Job, restoreState) have no failure
// path; neither has the PITR base copy (backup.pitr-base: PITR stays
// enabled without a restorable window until disabled, or the job retried).

// restoreState is a restore in progress, at ('r', target ID).
type restoreState struct {
	Params restoreParams `json:"params"`
	Job    string        `json:"job,omitempty"`
}

// trackRestore records the current job of a restore ("" while it waits for
// a compaction).
func (s *Service) trackRestore(tr fdb.Transaction, p restoreParams, job string) error {
	v, err := json.Marshal(restoreState{Params: p, Job: job})
	if err != nil {
		return err
	}
	tr.Set(s.l.restoreKey(p.TargetID), v)
	return nil
}

// failedJob returns why job will never complete ("" when it may: pending,
// running or done).
func (s *Service) failedJob(tr fdb.ReadTransaction, id string) (string, error) {
	q, ok := s.cat.Jobs.(interface {
		JobTx(fdb.ReadTransaction, string) (*jobs.Job, error)
	})
	if id == "" || !ok {
		return "", nil
	}
	j, err := q.JobTx(tr, id)
	switch {
	case err != nil:
		return "", err
	case j == nil:
		return fmt.Sprintf("job %s was deleted", id), nil
	case j.Status == jobs.StatusFailed || j.Status == jobs.StatusAborted:
		return fmt.Sprintf("job %s (%s) %s: %s", id, j.Kind, j.Status, j.Error), nil
	}
	return "", nil
}

// maintainBackups ends the backups being created whose job failed, a few
// tables (capture keys ('s', tableID, backupID)) per step.
func (s *Service) maintainBackups(tr fdb.Transaction, after string) (string, error) {
	ids, err := s.ids(tr.Snapshot(), "s", after)
	if err != nil || len(ids) == 0 {
		return "", err
	}
	for _, tableID := range ids {
		b, e := s.l.sub.Sub("s", tableID).FDBRangeKeys()
		kvs, err := tr.Snapshot().GetRange(fdb.KeyRange{Begin: b, End: e}, fdb.RangeOptions{}).GetSliceWithError()
		if err != nil {
			return "", err
		}
		for _, kv := range kvs {
			t, err := s.l.sub.Unpack(kv.Key)
			if err != nil || len(t) != 3 {
				return "", errCorrupt
			}
			id, _ := t[2].(string)
			bk, err := s.readBackup(tr, id) // nil for a move's hold (migrate.go)
			if err != nil {
				return "", err
			}
			if bk == nil || bk.Status != StatusCreating || bk.Job == "" {
				continue
			}
			why, err := s.failedJob(tr, bk.Job)
			if err != nil {
				return "", err
			}
			if why != "" {
				if err := s.failBackup(tr, bk, tableID, why); err != nil {
					return "", err
				}
			}
		}
	}
	if len(ids) < maintainBatch {
		return "", nil
	}
	return ids[len(ids)-1], nil
}

// failBackup marks a backup whose job failed DELETED and ends its capture.
func (s *Service) failBackup(tr fdb.Transaction, b *Backup, tableID, why string) error {
	b.Status, b.Error, b.Job = StatusDeleted, "backup failed: "+why, ""
	s.store.DropTx(tr, b.image())
	tr.Clear(s.l.orderKey(b.CreatedMs, b.ID))
	if err := s.writeBackup(tr, b); err != nil {
		return err
	}
	return s.endCapture(tr, b.Source.Name, tableID, b.ID)
}

// maintainRestores ends the restores whose job failed, a few per step.
func (s *Service) maintainRestores(tr fdb.Transaction, after string) (string, error) {
	ids, err := s.ids(tr.Snapshot(), "r", after)
	if err != nil || len(ids) == 0 {
		return "", err
	}
	for _, targetID := range ids {
		v, err := tr.Get(s.l.restoreKey(targetID)).Get()
		if err != nil {
			return "", err
		}
		if v == nil {
			continue
		}
		var rs restoreState
		if err := json.Unmarshal(v, &rs); err != nil {
			return "", fmt.Errorf("backup: restore state of %s: %w", targetID, err)
		}
		why, err := s.failedJob(tr, rs.Job) // "" while waiting for a compaction
		if err != nil {
			return "", err
		}
		if why != "" {
			if err := s.failRestore(tr, rs.Params, why); err != nil {
				return "", err
			}
		}
	}
	if len(ids) < maintainBatch {
		return "", nil
	}
	return ids[len(ids)-1], nil
}

// failRestore drops the target of a restore whose job failed and releases
// its backup or PITR pin.
func (s *Service) failRestore(tr fdb.Transaction, p restoreParams, why string) error {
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
	t := cur.Clone()
	t.Status = catalog.StatusDeleting // DropTx drops only a DELETING table
	if err := s.cat.Save(tr, t); err != nil {
		return err
	}
	return s.cat.DropTx(tr, p.Target, p.TargetID)
}

// maybeFailCompaction ends st's compaction when its job failed; true when
// it did.
func (s *Service) maybeFailCompaction(tr fdb.Transaction, st *PITR) (bool, error) {
	if !st.Compacting || st.CompactJob == "" {
		return false, nil
	}
	why, err := s.failedJob(tr, st.CompactJob)
	if err != nil || why == "" {
		return false, err
	}
	return true, s.endCompaction(tr, st)
}
