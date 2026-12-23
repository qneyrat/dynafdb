package backup

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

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
//   - PITR base copy (backup.pitr-base, PITR.BaseJob): a new copy starts
//     into a new base (maybeRestartBase), as for a new enable but keeping
//     PITR.LogStart: the journal holds every write since the enable,
//     so a fuzzy copy taken later is as good. The partial base is dropped;
//     the old job, if retried, no longer matches PITR.Base and ends. An
//     ABORTED copy restarts too: disabling PITR is how to stop it. The
//     first restart is at once; a copy that keeps failing restarts with a
//     doubling backoff, 1 min to 1 h (baseBackoff), counted and with the
//     last failure in the PITR state (BaseRestarts, BaseError), which the
//     restores' error reports; a copy that ends clears them.
//   - Compaction (backup.pitr-compact): ended as if done (endCompaction).
//     A partial compaction is consistent: every journal record it folded
//     into the base is before CompactVS and was cleared shard by shard
//     after being applied, the others are still in the journal, and a
//     restore replays each shard from PITR.LogStart; restores that waited
//     start.
//
// A job retried after its cleanup does nothing: its steps see the backup
// DELETED or the target gone and end; backupCopyDone then enqueues an undo
// that ends at once, and the OnComplete hooks only touch what still
// belongs to them. A PITR restore waiting for a compaction has no job yet
// (restoreState.Job empty) and is left alone. Backups, restores and PITR
// base copies started before their job was recorded (Backup.Job,
// restoreState, PITR.BaseJob), or whose PITR state a version without
// BaseJob rewrote, have no failure path: such a base copy leaves PITR
// enabled without a restorable window until disabled, or its job retried.
//
// Pins of MaterializeAt ("read-..."), set outside any job, have a lease
// instead ('pl', Config.ReadPinLease) that each step of the read renews;
// the maintenance pass removes a pin whose lease expired (expireReadPins),
// and a pin without a lease (an earlier version's) gets
// legacyReadPinGrace.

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

// Backoff of the restarts of a failing PITR base copy: the first restart
// is at once, each next one waits twice as long after the previous one,
// up to baseRestartMax. A copy that fails every time (a full copy of the
// table each attempt, a FAILED job left until the prune) is restarted at
// 0, 1, 3, 7, 15, 31 and 63 minutes, then once an hour.
const (
	baseRestartMin = time.Minute
	baseRestartMax = time.Hour
)

// baseBackoff is how long after its n-th restart (1-based) a copy is
// restarted again if it fails.
func baseBackoff(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	if n > 7 { // baseRestartMin << 6 > baseRestartMax
		return baseRestartMax
	}
	return min(baseRestartMax, baseRestartMin<<(n-1))
}

// maybeRestartBase starts a new copy of the PITR base of t when the job
// copying it failed, was aborted or deleted (st not ready, alive and
// enabled; read with a conflict, so a concurrent Retry, Abort or the copy's
// end makes this transaction retry). The failure is recorded at once
// (PITR.BaseError); the restart, which drops the partial base and copies
// into a new one, waits for the backoff (PITR.BaseRetryMs, baseBackoff),
// is counted (BaseRestarts) and logged. Until it, a retry of the failed
// job (dynafdbctl jobs retry) resumes the copy where it stopped.
func (s *Service) maybeRestartBase(tr fdb.Transaction, t *catalog.Table, st *PITR) error {
	if st.BaseReady || st.BaseJob == "" {
		return nil
	}
	why, err := s.failedJob(tr, st.BaseJob)
	if err != nil || why == "" {
		return err
	}
	now := s.nowMs()
	if now < st.BaseRetryMs {
		// The partial base stays: a Queue.Retry of the job meanwhile
		// resumes from its cursors into it, which must still hold what
		// they passed.
		if st.BaseError == why {
			return nil
		}
		st.BaseError = why
		return s.writePITR(tr, st)
	}
	rv, err := tr.GetReadVersion().Get()
	if err != nil {
		return err
	}
	s.store.DropTx(tr, st.Base)
	st.Base = newBaseName(t.ID, rv)
	segs, err := s.tableSegments(t.Prefix)
	if err != nil {
		return err
	}
	if st.BaseJob, err = s.enqueueID(tr, KindBaseCopy, copyParams{Table: t.Name, TableID: t.ID, Base: st.Base}, segs); err != nil {
		return err
	}
	st.BaseRestarts++
	st.BaseRetryMs = now + baseBackoff(st.BaseRestarts).Milliseconds()
	st.BaseError = why
	// Logged in the transaction: a retried one may log twice.
	s.cfg.Logger.Warn("backup: PITR base copy failed, restarted", "table", t.Name, "restarts", st.BaseRestarts,
		"next", time.UnixMilli(st.BaseRetryMs).UTC(), "job", st.BaseJob, "cause", why)
	return s.writePITR(tr, st)
}

// pitrNotReady is the error of a restore (or a read) of a table whose
// PITR base is not ready: pitrUnavailable, saying that the last copy
// failed when one did, with the restarts and the next attempt. Not why:
// the cause (BaseError: a job ID, an FDB or handler error) is internal,
// for the logs (restartBase) and dynafdbctl jobs show, not for any client
// allowed to restore.
func pitrNotReady(name string, st *PITR) error {
	if st == nil || !st.Enabled || st.BaseError == "" {
		return pitrUnavailable(name)
	}
	return ddbError("PointInTimeRecoveryUnavailableException", fmt.Sprintf(
		"Point in time recovery is not yet available for table '%s': its base copy failed, restarted %d times, next attempt after %s",
		name, st.BaseRestarts, time.UnixMilli(st.BaseRetryMs).UTC().Format(time.RFC3339)))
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
