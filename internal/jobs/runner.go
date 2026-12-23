package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// lease is the holder of a task.
type lease struct {
	Owner   string `json:"owner"`
	Epoch   int64  `json:"epoch"`
	Expires int64  `json:"expires"` // Unix milliseconds after which the lease is free
}

// Runner takes tasks of the registered kinds and runs them. Run one per
// worker process; any number of runners may share a queue.
type Runner struct {
	Queue    *Queue
	Registry *Registry
	// Owner identifies this worker (default hostname-pid-random).
	Owner string
	// Concurrency is the number of tasks run at once (default 4).
	Concurrency int
	// Lease is how long a task stays taken without progress (default 10 s);
	// every step renews it.
	Lease time.Duration
	// Poll is the pause between two scans of the queue when idle
	// (default 1 s).
	Poll time.Duration
	// Retention is how long finished jobs are kept (default 24 h).
	Retention time.Duration
	Logger    *slog.Logger
	// Observer, optional, is called after every step with its outcome
	// (metrics). It runs inline: it must be fast and safe for concurrent
	// use.
	Observer func(StepEvent)

	mu      sync.Mutex
	running map[string]bool
}

// StepEvent is the outcome of one step, for Runner.Observer.
type StepEvent struct {
	Kind     string // job kind ("" when the job could not be read)
	Job      string
	Task     int
	Duration time.Duration // the step's transaction loop, retries included
	Done     bool          // the task finished
	// Err is the step's error: ErrLeaseLost or the context's, or else a
	// failure counted on the task (the handler's error, a non-retryable
	// FDB error, a *fdbx.RetryError).
	Err error
}

// Active returns the number of tasks this runner is running.
func (r *Runner) Active() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.running)
}

func (r *Runner) defaults() {
	if r.Owner == "" {
		h, _ := os.Hostname()
		r.Owner = fmt.Sprintf("%s-%d-%s", h, os.Getpid(), newID(time.Now())[17:])
	}
	if r.Concurrency <= 0 {
		r.Concurrency = 4
	}
	if r.Lease <= 0 {
		r.Lease = 10 * time.Second
	}
	if r.Poll <= 0 {
		r.Poll = time.Second
	}
	if r.Retention <= 0 {
		r.Retention = 24 * time.Hour
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}
	if r.running == nil {
		r.running = map[string]bool{}
	}
}

// Run takes and runs tasks until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) error {
	r.defaults()
	sem := make(chan struct{}, r.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()
	var lastPrune time.Time
	for {
		r.housekeeping(ctx, &lastPrune)
		cands, err := r.candidates(ctx)
		if err != nil && ctx.Err() == nil {
			r.Logger.Warn("jobs: scan", "err", err)
		}
		started := 0
		for _, c := range cands {
			key := fmt.Sprintf("%s/%d", c.id, c.idx)
			r.mu.Lock()
			busy := r.running[key]
			r.mu.Unlock()
			if busy {
				continue
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			epoch, ok, err := r.claim(ctx, c.id, c.idx)
			if err != nil || !ok {
				<-sem
				continue
			}
			started++
			r.mu.Lock()
			r.running[key] = true
			r.mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				defer func() {
					r.mu.Lock()
					delete(r.running, key)
					r.mu.Unlock()
				}()
				if err := r.work(ctx, c.id, c.idx, epoch); err != nil && ctx.Err() == nil && !errors.Is(err, ErrLeaseLost) {
					r.Logger.Warn("jobs: task", "job", c.id, "task", c.idx, "err", err)
				}
			}()
		}
		if started > 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.Poll):
		}
	}
}

// housekeeping enqueues the scheduled jobs that are due and, every
// minute, deletes finished jobs older than Retention.
func (r *Runner) housekeeping(ctx context.Context, lastPrune *time.Time) {
	for _, s := range r.Registry.scheduleList() {
		if _, err := r.Queue.due(ctx, s); err != nil && ctx.Err() == nil {
			r.Logger.Warn("jobs: schedule", "kind", s.Kind, "err", err)
		}
	}
	if time.Since(*lastPrune) < time.Minute {
		return
	}
	*lastPrune = time.Now()
	if _, err := r.Queue.Prune(ctx, r.Queue.Now().Add(-r.Retention)); err != nil && ctx.Err() == nil {
		r.Logger.Warn("jobs: prune", "err", err)
	}
}

// RunOnce takes every task it can and runs each to the end (or until its
// lease is lost), sequentially. It returns the number of tasks finished.
// Tests and command line tools use it.
func (r *Runner) RunOnce(ctx context.Context) (int, error) {
	r.defaults()
	for _, s := range r.Registry.scheduleList() {
		if _, err := r.Queue.due(ctx, s); err != nil {
			return 0, err
		}
	}
	cands, err := r.candidates(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, c := range cands {
		epoch, ok, err := r.claim(ctx, c.id, c.idx)
		if err != nil {
			return n, err
		}
		if !ok {
			continue
		}
		if err := r.work(ctx, c.id, c.idx, epoch); err != nil {
			if errors.Is(err, ErrLeaseLost) {
				continue
			}
			return n, err
		}
		n++
	}
	return n, nil
}

type candidate struct {
	id  string
	idx int
}

// candidates lists pending tasks of registered kinds (snapshot read).
func (r *Runner) candidates(ctx context.Context) ([]candidate, error) {
	q := r.Queue
	return fdbx.Read(ctx, q.db, func(tr fdb.ReadTransaction) ([]candidate, error) {
		b, e := q.dir.Sub("q").FDBRangeKeys()
		kvs, err := tr.Snapshot().GetRange(fdb.KeyRange{Begin: b, End: e}, fdb.RangeOptions{Limit: 1000}).GetSliceWithError()
		if err != nil {
			return nil, err
		}
		var out []candidate
		kinds := map[string]string{}
		for _, kv := range kvs {
			tu, err := q.dir.Unpack(kv.Key)
			if err != nil || len(tu) != 3 {
				continue
			}
			id, _ := tu[1].(string)
			idx, _ := tu[2].(int64)
			kind, seen := kinds[id]
			if !seen {
				j, err := q.readJob(tr.Snapshot(), id)
				if err != nil {
					return nil, err
				}
				if j != nil && j.Status == StatusPending {
					kind = j.Kind
				}
				kinds[id] = kind
			}
			if _, ok := r.Registry.Lookup(kind); ok {
				out = append(out, candidate{id, int(idx)})
			}
		}
		return out, nil
	})
}

func readLease(tr fdb.ReadTransaction, k fdb.Key) (*lease, error) {
	v, err := tr.Get(k).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var l lease
	return &l, json.Unmarshal(v, &l)
}

// now is the lease clock: wall time in Unix milliseconds. FDB versions are
// not a usable clock (an idle cluster advances them slower than 1e6/s), so
// leases assume worker clocks agree within a small fraction of Lease.
func (r *Runner) now() int64 { return r.Queue.Now().UnixMilli() }

func (r *Runner) expiry() int64 { return r.now() + r.Lease.Milliseconds() }

// claim takes the lease of a task when it is free or expired. It returns
// the epoch of the new lease.
func (r *Runner) claim(ctx context.Context, id string, idx int) (int64, bool, error) {
	q := r.Queue
	type res struct {
		epoch int64
		ok    bool
	}
	out, err := fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (res, error) {
		pending, err := tr.Get(q.pendingKey(id, idx)).Get()
		if err != nil || pending == nil {
			return res{}, err
		}
		now := r.now()
		l, err := readLease(tr, q.leaseKey(id, idx))
		if err != nil {
			return res{}, err
		}
		var epoch int64 = 1
		if l != nil {
			if l.Owner != r.Owner && now <= l.Expires {
				return res{}, nil // held by a live worker
			}
			epoch = l.Epoch + 1
		}
		nl, _ := json.Marshal(lease{Owner: r.Owner, Epoch: epoch, Expires: r.expiry()})
		tr.Set(q.leaseKey(id, idx), nl)
		return res{epoch, true}, nil
	})
	return out.epoch, out.ok, err
}

// work runs the steps of a task until it is done or the lease is lost.
func (r *Runner) work(ctx context.Context, id string, idx int, epoch int64) error {
	for {
		done, err := r.step(ctx, id, idx, epoch)
		if err != nil || done {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// step runs one step: lease check, handler, progress and lease renewal in
// one transaction.
func (r *Runner) step(ctx context.Context, id string, idx int, epoch int64) (done bool, err error) {
	q := r.Queue
	var stepErr error
	var kind string
	if r.Observer != nil {
		start := time.Now()
		defer func() {
			r.Observer(StepEvent{Kind: kind, Job: id, Task: idx, Duration: time.Since(start), Done: done, Err: err})
		}()
	}
	done, err = fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (bool, error) {
		stepErr = nil
		now := r.now()
		l, err := readLease(tr, q.leaseKey(id, idx))
		if err != nil {
			return false, err
		}
		if l == nil || l.Owner != r.Owner || l.Epoch != epoch || now > l.Expires {
			return false, ErrLeaseLost
		}
		j, err := q.readJob(tr, id)
		if err != nil {
			return false, err
		}
		if j == nil || j.Status != StatusPending {
			return false, ErrLeaseLost
		}
		kind = j.Kind
		t, err := q.readTask(tr, j, idx)
		if err != nil {
			return false, err
		}
		if t == nil || t.Done {
			tr.Clear(q.pendingKey(id, idx))
			tr.Clear(q.leaseKey(id, idx))
			return true, nil
		}
		h, ok := r.Registry.Lookup(j.Kind)
		if !ok {
			return false, ErrLeaseLost
		}
		st, err := h.Step(ctx, tr, t)
		if err != nil {
			var fe fdb.Error
			if errors.As(err, &fe) {
				return false, err // retried by the loop
			}
			stepErr = err
			return false, err
		}
		t.Cursor, t.State, t.Steps = st.Cursor, st.State, t.Steps+1
		// A committed step ends a run of failures: MaxFailures counts
		// the failed steps since the last progress, so a long task is
		// not failed by unrelated failures spread over its life.
		t.Failures, t.Error = 0, ""
		if st.Done {
			t.Done = true
			tr.Clear(q.pendingKey(id, idx))
			tr.Clear(q.leaseKey(id, idx))
			j.Done++
			if j.Done >= j.Tasks {
				j.Status, j.Ended = StatusDone, q.Now().UTC()
				if h.OnComplete != nil {
					if err := h.OnComplete(ctx, tr, j); err != nil {
						stepErr = err
						return false, err
					}
				}
			}
			if err := q.putJob(tr, j); err != nil {
				return false, err
			}
		} else {
			nl, _ := json.Marshal(lease{Owner: r.Owner, Epoch: epoch, Expires: r.expiry()})
			tr.Set(q.leaseKey(id, idx), nl)
		}
		return st.Done, q.putTask(tr, id, idx, t)
	})
	if stepErr != nil {
		err = stepErr
	}
	if failure(ctx, err) {
		r.recordFailure(ctx, id, idx, epoch, err)
	}
	return done, err
}

// failure reports whether the final error of a step's transaction loop
// counts as a failure of the task. Retryable FDB errors were retried
// inside the loop; what comes out of it is final: the handler's or
// OnComplete's error, an FDB error the loop does not retry
// (transaction_too_large, ...), a spent retry budget (*fdbx.RetryError:
// the step kept conflicting or timing out), a corrupt task. Only a lost
// lease (another worker holds the task, or the job was aborted) and a
// worker stopping (its lease simply expires) are not.
func failure(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && !errors.Is(err, ErrLeaseLost)
}

// recordFailure counts a failed step on the task, releases the lease and
// fails the job after MaxFailures failures in a row (a committed step
// resets the count), running Handler.OnFail in that transaction. When the
// transaction that ran the hook spent its retry budget (*fdbx.RetryError:
// conflicts, timeouts), nothing is recorded: the step fails again and the
// hook runs again. When it failed otherwise (the hook's error, an FDB
// error that is not retried, at commit too), the job is failed without
// the hook in a second transaction: that error would come back every
// time.
func (r *Runner) recordFailure(ctx context.Context, id string, idx int, epoch int64, cause error) {
	failed, ran, err := r.countFailure(ctx, id, idx, epoch, cause, true)
	var re *fdbx.RetryError
	switch {
	case err == nil || !ran || ctx.Err() != nil:
	case errors.As(err, &re):
		r.Logger.Warn("jobs: on-fail hook, retried at the next failure", "job", id, "task", idx, "err", err)
		return
	default:
		r.Logger.Error("jobs: on-fail hook", "job", id, "task", idx, "err", err)
		failed, _, err = r.countFailure(ctx, id, idx, epoch, fmt.Errorf("%w (on-fail hook: %v)", cause, err), false)
	}
	if err != nil {
		r.Logger.Warn("jobs: record failure", "job", id, "task", idx, "err", err)
	} else if failed {
		r.Logger.Warn("jobs: job failed", "job", id, "task", idx, "err", cause)
	}
}

// countFailure is one attempt of recordFailure; it reports whether the job
// became FAILED and whether Handler.OnFail ran (when hook is set) in the
// transaction's last attempt.
func (r *Runner) countFailure(ctx context.Context, id string, idx int, epoch int64, cause error, hook bool) (failed, ran bool, err error) {
	q := r.Queue
	failed, err = fdbx.Run(ctx, q.db, func(tr fdb.Transaction) (bool, error) {
		ran = false
		l, err := readLease(tr, q.leaseKey(id, idx))
		if err != nil || l == nil || l.Owner != r.Owner || l.Epoch != epoch {
			return false, err
		}
		j, err := q.readJob(tr, id)
		if err != nil || j == nil || j.Status != StatusPending {
			return false, err
		}
		t, err := q.readTask(tr, j, idx)
		if err != nil || t == nil {
			return false, err
		}
		t.Failures++
		t.Error = cause.Error()
		tr.Clear(q.leaseKey(id, idx))
		h, _ := r.Registry.Lookup(j.Kind)
		failed := t.Failures >= h.MaxFailures
		if failed {
			j.Status, j.Error, j.Ended = StatusFailed, fmt.Sprintf("task %d: %s", idx, cause), q.Now().UTC()
			tr.Clear(q.pendingKey(id, idx))
			if hook && h.OnFail != nil {
				ran = true
				if err := h.OnFail(ctx, tr, j, cause); err != nil {
					return false, err
				}
			}
			if err := q.putJob(tr, j); err != nil {
				return false, err
			}
		}
		return failed, q.putTask(tr, id, idx, t)
	})
	return failed, ran, err
}
