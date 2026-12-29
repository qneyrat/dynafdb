package jobs

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// TestOnFail: Handler.OnFail runs once, in the transaction that makes the
// job FAILED (its writes commit with the FAILED status), with the last
// failure's error, whatever the failure: a handler error, a non-retryable
// FDB error raised at commit, a spent retry budget. Failures before the
// last do not run it. A hook that fails does not keep the job alive: the
// job is FAILED without the hook's writes, its Error naming the hook.
func TestOnFail(t *testing.T) {
	big := make([]byte, 90_000)
	cases := []struct {
		name string
		step func(f *fixture, tr fdb.Transaction) error
		is   func(error) bool
	}{
		{"handler", func(*fixture, fdb.Transaction) error { return errors.New("boom") },
			func(err error) bool { return err != nil && err.Error() == "boom" }},
		{"commit-too-large", func(f *fixture, tr fdb.Transaction) error {
			for i := 0; i < 120; i++ {
				tr.Set(f.db.Root.Pack(tuple.Tuple{"big", i}), big)
			}
			return nil
		}, func(err error) bool { return fdbx.IsCode(err, fdbx.CodeTransactionTooLarge) }},
		{"retry-budget", func(*fixture, fdb.Transaction) error { return fdb.Error{Code: fdbx.CodeNotCommitted} },
			func(err error) bool {
				var re *fdbx.RetryError
				return errors.As(err, &re)
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t)
			f.db.SetRetryBudget(300 * time.Millisecond)
			var mu sync.Mutex
			var causes []error
			mark := f.db.Root.Pack(tuple.Tuple{"failed-hook"})
			reg := NewRegistry()
			reg.Register("bad", Handler{MaxFailures: 3,
				Step: func(_ context.Context, tr fdb.Transaction, _ *Task) (Step, error) {
					if err := tc.step(f, tr); err != nil {
						return Step{}, err
					}
					return Step{Done: true}, nil
				},
				OnFail: func(_ context.Context, tr fdb.Transaction, j *Job, cause error) error {
					mu.Lock()
					causes = append(causes, cause)
					mu.Unlock()
					tr.Set(mark, []byte(j.ID))
					return nil
				}})
			id, err := f.q.Enqueue(ctx, "bad", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
			for i := 1; i <= 3; i++ {
				_, _ = r.RunOnce(ctx)
				mu.Lock()
				n := len(causes)
				mu.Unlock()
				if want := map[bool]int{true: 1, false: 0}[i == 3]; n != want {
					t.Fatalf("run %d: hook ran %d times, want %d", i, n, want)
				}
			}
			if !tc.is(causes[0]) {
				t.Fatalf("cause %v", causes[0])
			}
			j, err := f.q.Get(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if j.Status != StatusFailed {
				t.Fatalf("job %+v, want FAILED", j)
			}
			v, err := fdbx.Read(ctx, f.db, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(mark).Get() })
			if err != nil || string(v) != id {
				t.Fatalf("hook write %q %v, want the job ID", v, err)
			}
			// Nothing more runs: neither the step nor the hook.
			if n, err := r.RunOnce(ctx); n != 0 || err != nil {
				t.Fatalf("failed job picked again: %d %v", n, err)
			}
			if len(causes) != 1 {
				t.Fatalf("hook ran %d times", len(causes))
			}
		})
	}
	t.Run("hook-fails", func(t *testing.T) {
		ctx := context.Background()
		f := newFixture(t)
		mark := f.db.Root.Pack(tuple.Tuple{"failed-hook"})
		calls := 0
		reg := NewRegistry()
		reg.Register("bad", Handler{MaxFailures: 1,
			Step: func(context.Context, fdb.Transaction, *Task) (Step, error) { return Step{}, errors.New("boom") },
			OnFail: func(_ context.Context, tr fdb.Transaction, _ *Job, _ error) error {
				calls++
				tr.Set(mark, []byte("x"))
				return errors.New("hook broken")
			}})
		id, err := f.q.Enqueue(ctx, "bad", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
		_, _ = r.RunOnce(ctx)
		j, err := f.q.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if j.Status != StatusFailed || !strings.Contains(j.Error, "boom") || !strings.Contains(j.Error, "hook broken") {
			t.Fatalf("job %+v, want FAILED naming the step and the hook", j)
		}
		if v, _ := fdbx.Read(ctx, f.db, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(mark).Get() }); v != nil {
			t.Fatal("the failed hook's writes committed")
		}
		if n, _ := r.RunOnce(ctx); n != 0 || calls != 1 {
			t.Fatalf("after the hook failed: %d tasks run, hook called %d times", n, calls)
		}
	})
	// The hook's transaction spends its retry budget (the cluster is busy:
	// likely when the step itself failed on a spent budget). Failing the
	// job without the hook would leave its work behind for good: nothing
	// is recorded, and the next failure of the step runs the hook again.
	t.Run("hook-retry-budget", func(t *testing.T) {
		ctx := context.Background()
		f := newFixture(t)
		f.db.SetRetryBudget(300 * time.Millisecond)
		mark := f.db.Root.Pack(tuple.Tuple{"failed-hook"})
		busy := true
		reg := NewRegistry()
		reg.Register("bad", Handler{MaxFailures: 1,
			Step: func(context.Context, fdb.Transaction, *Task) (Step, error) { return Step{}, errors.New("boom") },
			OnFail: func(_ context.Context, tr fdb.Transaction, _ *Job, _ error) error {
				tr.Set(mark, []byte("x"))
				if busy {
					return fdb.Error{Code: fdbx.CodeNotCommitted}
				}
				return nil
			}})
		id, err := f.q.Enqueue(ctx, "bad", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
		_, _ = r.RunOnce(ctx)
		j, _ := f.q.Get(ctx, id)
		task, _ := f.q.Task(ctx, id, 0)
		v, _ := fdbx.Read(ctx, f.db, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(mark).Get() })
		if j.Status != StatusPending || task.Failures != 0 || v != nil {
			t.Fatalf("hook out of budget: job %+v, task %+v, hook write %q: want nothing recorded", j, task, v)
		}
		busy = false
		_, _ = r.RunOnce(ctx)
		j, _ = f.q.Get(ctx, id)
		v, _ = fdbx.Read(ctx, f.db, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(mark).Get() })
		if j.Status != StatusFailed || v == nil {
			t.Fatalf("next failure: job %+v, hook write %q: want FAILED with the hook's write", j, v)
		}
	})
}

// TestScheduleSingle: a Single schedule enqueues no job while its last one
// is PENDING (here a step that keeps failing below MaxFailures), however
// many periods pass; once that job ends (FAILED here, or DONE) the next is
// enqueued at once. A schedule without Single enqueues every period.
func TestScheduleSingle(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	f.q.Now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	var fail bool
	reg := NewRegistry()
	reg.Register("one", Handler{MaxFailures: 3, Step: func(context.Context, fdb.Transaction, *Task) (Step, error) {
		if fail {
			return Step{}, errors.New("stuck")
		}
		return Step{Done: true}, nil
	}})
	reg.Register("many", Handler{Step: func(context.Context, fdb.Transaction, *Task) (Step, error) {
		return Step{Done: true}, nil
	}})
	reg.Schedule(Schedule{Kind: "one", Every: time.Minute, Single: true})
	reg.Schedule(Schedule{Kind: "many", Every: time.Minute})
	r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
	count := func(kind string) (all, pending int) {
		list, err := f.q.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range list {
			if j.Kind == kind {
				all++
				if j.Status == StatusPending {
					pending++
				}
			}
		}
		return
	}
	// One period per run; each run counts one failure on the "one" job (a
	// run stops at the first failing task).
	fail = true
	for i := 1; i <= 3; i++ {
		_, _ = r.RunOnce(ctx)
		all, pending := count("one")
		if all != 1 || pending != map[bool]int{true: 0, false: 1}[i == 3] {
			t.Fatalf("period %d: %d jobs of the Single schedule, %d pending, want 1", i, all, pending)
		}
		advance(time.Minute)
	}
	if all, _ := count("many"); all != 3 {
		t.Fatalf("many: %d jobs, want 3 (one per period)", all)
	}
	// Its date has passed: the next is enqueued at once, and runs.
	fail = false
	if n, err := r.RunOnce(ctx); err != nil || n == 0 {
		t.Fatalf("run: %d %v", n, err)
	}
	if all, pending := count("one"); all != 2 || pending != 0 {
		t.Fatalf("one: %d jobs, %d pending, want 2, none pending", all, pending)
	}
	// Not due yet: nothing more.
	_, _ = r.RunOnce(ctx)
	if all, _ := count("one"); all != 2 {
		t.Fatalf("one: %d jobs before the period, want 2", all)
	}
	// A deleted last job does not block either.
	advance(time.Minute)
	_, _ = r.RunOnce(ctx)
	list, _ := f.q.List(ctx)
	for _, j := range list {
		if err := f.q.Delete(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	advance(time.Minute)
	_, _ = r.RunOnce(ctx)
	if all, _ := count("one"); all != 1 {
		t.Fatalf("one: %d jobs after the last was deleted, want 1", all)
	}
}
