package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// StatusAborted is the status of a job stopped by an operator (Queue.Abort):
// no runner takes its tasks any more, and it is pruned like a finished job.
const StatusAborted = "ABORTED"

// Finished reports whether a job will not run any more (DONE, FAILED or
// ABORTED).
func (j *Job) Finished() bool {
	return j.Status == StatusDone || j.Status == StatusFailed || j.Status == StatusAborted
}

// ErrNoJob is returned by the admin actions for an unknown job ID.
var ErrNoJob = errors.New("jobs: no such job")

// Tasks returns the tasks of a job in index order (nil, ErrNoJob when the
// job does not exist).
func (q *Queue) Tasks(ctx context.Context, id string) ([]*Task, error) {
	return fdbx.Read(ctx, q.db, func(tr fdb.ReadTransaction) ([]*Task, error) {
		j, err := q.readJob(tr, id)
		if err != nil {
			return nil, err
		}
		if j == nil {
			return nil, ErrNoJob
		}
		out := make([]*Task, 0, j.Tasks)
		for i := range j.Tasks {
			t, err := q.readTask(tr, j, i)
			if err != nil {
				return nil, err
			}
			if t != nil {
				out = append(out, t)
			}
		}
		return out, nil
	})
}

// Retry puts a FAILED or ABORTED job back in the queue, in one
// transaction: status PENDING (Error and Ended cleared), and for every
// task not done, failures and error reset, pending marker set again and
// lease cleared (a new epoch starts at 1). Progress is kept: a task resumes
// after its last committed step (Cursor, State). It returns the job as
// saved. Retry of a PENDING or DONE job is refused.
func (q *Queue) Retry(ctx context.Context, id string) (*Job, error) {
	return fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (*Job, error) {
		j, err := q.readJob(tr, id)
		if err != nil {
			return nil, err
		}
		if j == nil {
			return nil, ErrNoJob
		}
		if j.Status != StatusFailed && j.Status != StatusAborted {
			return nil, fmt.Errorf("jobs: job %s is %s, only a FAILED or ABORTED job can be retried", id, j.Status)
		}
		for i := range j.Tasks {
			t, err := q.readTask(tr, j, i)
			if err != nil {
				return nil, err
			}
			if t == nil || t.Done {
				continue
			}
			t.Failures, t.Error = 0, ""
			if err := q.putTask(tr, id, i, t); err != nil {
				return nil, err
			}
			tr.Set(q.pendingKey(id, i), nil)
			tr.Clear(q.leaseKey(id, i))
		}
		j.Status, j.Error, j.Ended = StatusPending, "", time.Time{}
		return j, q.putJob(tr, j)
	})
}

// Abort stops a PENDING or FAILED job: status ABORTED with reason as
// Error, pending markers and leases of all its tasks cleared, in one
// transaction. A runner in the middle of a step reads the job in that
// step's transaction, so the step conflicts with Abort, retries, sees the
// job is no longer PENDING and stops (ErrLeaseLost): nothing of it commits
// after Abort. Aborting an ABORTED job does nothing; a DONE job is
// refused.
//
// Abort only stops the job. What the job was doing stays as it is: an
// aborted index.backfill leaves its GSI CREATING (index.Abort removes it),
// an aborted ttl.backfill leaves TTL ENABLING (ttl.Service.Reset).
func (q *Queue) Abort(ctx context.Context, id, reason string) (*Job, error) {
	return fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (*Job, error) {
		j, err := q.readJob(tr, id)
		if err != nil {
			return nil, err
		}
		if j == nil {
			return nil, ErrNoJob
		}
		switch j.Status {
		case StatusAborted:
			return j, nil
		case StatusDone:
			return nil, fmt.Errorf("jobs: job %s is DONE", id)
		}
		for _, tag := range []string{"q", "l"} {
			b, e := q.dir.Sub(tag, id).FDBRangeKeys()
			tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
		}
		if reason == "" {
			reason = "aborted"
		}
		j.Status, j.Error, j.Ended = StatusAborted, reason, q.Now().UTC()
		return j, q.putJob(tr, j)
	})
}
