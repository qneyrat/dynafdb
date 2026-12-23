package jobs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// Job statuses.
const (
	StatusPending = "PENDING"
	StatusDone    = "DONE"
	StatusFailed  = "FAILED"
)

// Job is a unit of background work, cut into tasks (key ranges).
type Job struct {
	ID      string          `json:"id"`
	Kind    string          `json:"kind"`
	Params  json.RawMessage `json:"params,omitempty"`
	Created time.Time       `json:"created"`
	Tasks   int             `json:"tasks"`
	Done    int             `json:"done"`
	Status  string          `json:"status"`
	Error   string          `json:"error,omitempty"`
	Ended   time.Time       `json:"ended,omitzero"`
}

// Task is one range of a job. Begin and End are the range given at
// Enqueue (nil for a job without ranges). Cursor and State are the
// progress recorded by the handler after each step.
type Task struct {
	Job      *Job            `json:"-"`
	Index    int             `json:"-"`
	Begin    []byte          `json:"begin,omitempty"`
	End      []byte          `json:"end,omitempty"`
	Cursor   []byte          `json:"cursor,omitempty"`
	State    json.RawMessage `json:"state,omitempty"`
	Done     bool            `json:"done,omitempty"`
	Steps    int             `json:"steps"`
	Failures int             `json:"failures,omitempty"`
	Error    string          `json:"error,omitempty"`
}

// Step is the outcome of one step of a task.
type Step struct {
	// Cursor and State replace the task's progress.
	Cursor []byte
	State  json.RawMessage
	// Done ends the task.
	Done bool
}

// Handler runs the tasks of one job kind.
type Handler struct {
	// Step does a bounded amount of work in tr (well under 5 s) from
	// t.Cursor/t.State and returns the new progress. The framework commits
	// the work and the progress in the same transaction, after checking
	// that this worker still holds the task's lease: a step is applied at
	// most once, and a worker that lost its lease cannot commit. Step runs
	// again on transaction retries; it must have no effect outside tr.
	Step func(ctx context.Context, tr fdb.Transaction, t *Task) (Step, error)
	// OnComplete, optional, runs in the transaction that finishes the last
	// task of the job.
	OnComplete func(ctx context.Context, tr fdb.Transaction, j *Job) error
	// MaxFailures is the number of failed steps of a task in a row (no
	// committed step in between) after which the job fails (default 5).
	MaxFailures int
	// OnFail, optional, runs in the transaction that makes the job FAILED
	// (a task's MaxFailures-th failure in a row), with the error of that
	// last failure: the handler's, an FDB error, a *fdbx.RetryError. It
	// ends what the job was building (an export FAILED, a pin released).
	// When that transaction spends its retry budget (*fdbx.RetryError),
	// nothing is recorded and the hook runs again at the step's next
	// failure. When it fails otherwise (the hook's error, an FDB error not
	// retried), the job is made FAILED without the hook in a second
	// transaction, its Error telling why: an error that comes back every
	// time must not keep the job alive.
	// It does not run for Queue.Abort, Queue.Delete, or a job failed by a
	// worker without the hook (an older version).
	OnFail func(ctx context.Context, tr fdb.Transaction, j *Job, cause error) error
}

// Registry maps job kinds to handlers.
type Registry struct {
	mu        sync.RWMutex
	handlers  map[string]Handler
	schedules []Schedule
}

// Schedule makes the runners enqueue a job of Kind every Every, once for
// the whole cell whatever the number of workers (the next date is kept in
// FDB): marker GC, TTL sweeps, stream purge.
type Schedule struct {
	Kind  string
	Every time.Duration
	// Params returns the job parameters (nil: none).
	Params func() any
	// Ranges returns the task ranges (nil: one task).
	Ranges func() [][2][]byte
	// Single enqueues no job while the schedule's last one is not finished
	// (still PENDING: running, or retrying a failing step): the job is
	// enqueued when it is due and the previous one is DONE, FAILED,
	// ABORTED or deleted. A skipped date is not moved: the next job starts
	// as soon as the previous one ends. The last job's ID is kept at
	// ('sl', Kind); runners of a version without Single enqueue as before.
	Single bool
}

// Schedule registers a periodic job; its kind needs a handler too.
func (r *Registry) Schedule(s Schedule) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.schedules = append(r.schedules, s)
}

// Schedules returns the registered schedules.
func (r *Registry) Schedules() []Schedule { return r.scheduleList() }

func (r *Registry) scheduleList() []Schedule {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]Schedule(nil), r.schedules...)
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{handlers: map[string]Handler{}} }

// Register binds a job kind to its handler. It panics on a duplicate kind.
func (r *Registry) Register(kind string, h Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.handlers[kind]; dup {
		panic("jobs: kind " + kind + " registered twice")
	}
	if h.MaxFailures == 0 {
		h.MaxFailures = 5
	}
	r.handlers[kind] = h
}

// Lookup returns the handler of a kind.
func (r *Registry) Lookup(kind string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[kind]
	return h, ok
}

// Queue stores jobs in the cell's "jobs" directory:
//
//	('j', id)        job (JSON)
//	('t', id, i)     task i: range and progress (JSON)
//	('q', id, i)     pending task index, cleared when the task is done
//	('l', id, i)     lease of task i: owner, epoch, expiry (JSON)
//	('s', kind)      next date of a schedule (Unix ms, little-endian)
//	('sl', kind)     last job of a Single schedule (its ID)
type Queue struct {
	db  *fdbx.DB
	dir subspace.Subspace
	Now func() time.Time
}

// NewQueue opens the job queue of db's cell.
func NewQueue(ctx context.Context, db *fdbx.DB) (*Queue, error) {
	dir, err := db.Dir(ctx, "jobs")
	if err != nil {
		return nil, err
	}
	return &Queue{db: db, dir: dir, Now: time.Now}, nil
}

// DB returns the queue's database.
func (q *Queue) DB() *fdbx.DB { return q.db }

func (q *Queue) jobKey(id string) fdb.Key         { return q.dir.Pack(tuple.Tuple{"j", id}) }
func (q *Queue) taskKey(id string, i int) fdb.Key { return q.dir.Pack(tuple.Tuple{"t", id, int64(i)}) }
func (q *Queue) pendingKey(id string, i int) fdb.Key {
	return q.dir.Pack(tuple.Tuple{"q", id, int64(i)})
}
func (q *Queue) scheduleKey(kind string) fdb.Key   { return q.dir.Pack(tuple.Tuple{"s", kind}) }
func (q *Queue) scheduleLast(kind string) fdb.Key  { return q.dir.Pack(tuple.Tuple{"sl", kind}) }
func (q *Queue) leaseKey(id string, i int) fdb.Key { return q.dir.Pack(tuple.Tuple{"l", id, int64(i)}) }

// newID returns a time-ordered job ID (older jobs are picked first).
func newID(now time.Time) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%016x-%s", now.UnixNano(), hex.EncodeToString(b[:]))
}

// EnqueueTx creates a job in tr: one task per range, or a single task
// without range when ranges is empty. params is stored as JSON. It
// implements catalog.JobEnqueuer.
func (q *Queue) EnqueueTx(tr fdb.Transaction, kind string, params any, ranges [][2][]byte) (string, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return "", err
	}
	if len(ranges) == 0 {
		ranges = [][2][]byte{{nil, nil}}
	}
	now := q.Now()
	j := &Job{ID: newID(now), Kind: kind, Params: raw, Created: now.UTC(), Tasks: len(ranges), Status: StatusPending}
	if err := q.putJob(tr, j); err != nil {
		return "", err
	}
	for i, r := range ranges {
		t := &Task{Begin: r[0], End: r[1]}
		if err := q.putTask(tr, j.ID, i, t); err != nil {
			return "", err
		}
		tr.Set(q.pendingKey(j.ID, i), nil)
	}
	return j.ID, nil
}

// Enqueue is EnqueueTx in its own transaction.
func (q *Queue) Enqueue(ctx context.Context, kind string, params any, ranges [][2][]byte) (string, error) {
	return fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (string, error) {
		return q.EnqueueTx(tr, kind, params, ranges)
	})
}

func (q *Queue) putJob(tr fdb.Transaction, j *Job) error {
	b, err := json.Marshal(j)
	if err != nil {
		return err
	}
	tr.Set(q.jobKey(j.ID), b)
	return nil
}

func (q *Queue) putTask(tr fdb.Transaction, id string, i int, t *Task) error {
	b, err := json.Marshal(t)
	if err != nil {
		return err
	}
	tr.Set(q.taskKey(id, i), b)
	return nil
}

func (q *Queue) readJob(tr fdb.ReadTransaction, id string) (*Job, error) {
	v, err := tr.Get(q.jobKey(id)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var j Job
	return &j, json.Unmarshal(v, &j)
}

func (q *Queue) readTask(tr fdb.ReadTransaction, j *Job, i int) (*Task, error) {
	v, err := tr.Get(q.taskKey(j.ID, i)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	t := &Task{}
	if err := json.Unmarshal(v, t); err != nil {
		return nil, err
	}
	t.Job, t.Index = j, i
	return t, nil
}

// JobTx reads a job in tr (nil when unknown): a reader that acts on the
// job's status conflicts with a concurrent Retry or Abort.
func (q *Queue) JobTx(tr fdb.ReadTransaction, id string) (*Job, error) { return q.readJob(tr, id) }

// Get returns a job (nil when unknown).
func (q *Queue) Get(ctx context.Context, id string) (*Job, error) {
	return fdbx.Read(ctx, q.db, func(tr fdb.ReadTransaction) (*Job, error) { return q.readJob(tr, id) })
}

// Task returns a task of a job (nil when unknown).
func (q *Queue) Task(ctx context.Context, id string, i int) (*Task, error) {
	return fdbx.Read(ctx, q.db, func(tr fdb.ReadTransaction) (*Task, error) {
		j, err := q.readJob(tr, id)
		if err != nil || j == nil {
			return nil, err
		}
		return q.readTask(tr, j, i)
	})
}

// List returns every job, oldest first.
func (q *Queue) List(ctx context.Context) ([]*Job, error) {
	return fdbx.Read(ctx, q.db, func(tr fdb.ReadTransaction) ([]*Job, error) {
		b, e := q.dir.Sub("j").FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr.Snapshot(), b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		out := make([]*Job, 0, len(kvs))
		for _, kv := range kvs {
			var j Job
			if err := json.Unmarshal(kv.Value, &j); err != nil {
				return nil, err
			}
			out = append(out, &j)
		}
		return out, nil
	})
}

// Delete removes a job and all its tasks (finished jobs are kept until
// deleted, for inspection).
func (q *Queue) Delete(ctx context.Context, id string) error {
	_, err := fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Clear(q.jobKey(id))
		for _, tag := range []string{"t", "q", "l"} {
			b, e := q.dir.Sub(tag, id).FDBRangeKeys()
			tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
		}
		return struct{}{}, nil
	})
	return err
}

// Prune deletes the jobs that ended (DONE, FAILED or ABORTED) before cutoff and
// returns how many.
func (q *Queue) Prune(ctx context.Context, cutoff time.Time) (int, error) {
	list, err := q.List(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, j := range list {
		if j.Finished() && !j.Ended.IsZero() && j.Ended.Before(cutoff) {
			if err := q.Delete(ctx, j.ID); err != nil {
				return n, err
			}
			n++
		}
	}
	return n, nil
}

// due enqueues the job of a schedule when its date has come (and, for a
// Single schedule, its last job is finished); it reports the job ID (""
// when not due).
func (q *Queue) due(ctx context.Context, s Schedule) (string, error) {
	return fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (string, error) {
		now := q.Now()
		v, err := tr.Get(q.scheduleKey(s.Kind)).Get()
		if err != nil {
			return "", err
		}
		if next := fdbx.DecodeInt64(v); v != nil && now.UnixMilli() < next {
			return "", nil
		}
		if s.Single {
			last, err := tr.Get(q.scheduleLast(s.Kind)).Get()
			if err != nil {
				return "", err
			}
			if last != nil {
				// Read with a conflict: a job ending meanwhile makes this
				// transaction retry and see it finished.
				j, err := q.readJob(tr, string(last))
				if err != nil {
					return "", err
				}
				if j != nil && !j.Finished() {
					return "", nil
				}
			}
		}
		var b [8]byte
		next := now.Add(s.Every).UnixMilli()
		for i := 0; i < 8; i++ {
			b[i] = byte(next >> (8 * i))
		}
		tr.Set(q.scheduleKey(s.Kind), b[:])
		var params any
		if s.Params != nil {
			params = s.Params()
		}
		var ranges [][2][]byte
		if s.Ranges != nil {
			ranges = s.Ranges()
		}
		id, err := q.EnqueueTx(tr, s.Kind, params, ranges)
		if err == nil && s.Single {
			tr.Set(q.scheduleLast(s.Kind), []byte(id))
		}
		return id, err
	})
}

// Wait polls a job until it is DONE, FAILED or ABORTED.
func (q *Queue) Wait(ctx context.Context, id string, every time.Duration) (*Job, error) {
	for {
		j, err := q.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if j == nil {
			return nil, fmt.Errorf("jobs: no job %s", id)
		}
		if j.Finished() {
			return j, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(every):
		}
	}
}

// ErrLeaseLost is returned by a step whose worker no longer holds the
// task's lease (expired, or taken by another worker).
var ErrLeaseLost = errors.New("jobs: lease lost")
