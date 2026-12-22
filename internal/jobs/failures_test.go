package jobs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// TestFDBErrorsFailJob: a step that ends with an FDB error the loop does
// not retry, or that spends its retry budget, counts a failure like a
// handler error (D21): after MaxFailures the job is FAILED instead of
// being retried forever. Transient retryable errors are not failures.
func TestFDBErrorsFailJob(t *testing.T) {
	big := make([]byte, 90_000)
	cases := []struct {
		name string
		step func(f *fixture, tr fdb.Transaction) error
		code int
	}{
		// Returned by the handler, refused by OnError.
		{"handler-non-retryable", func(*fixture, fdb.Transaction) error {
			return fdb.Error{Code: fdbx.CodeTransactionTooLarge}
		}, fdbx.CodeTransactionTooLarge},
		// Raised by the commit, never seen by the handler.
		{"commit-too-large", func(f *fixture, tr fdb.Transaction) error {
			for i := 0; i < 120; i++ {
				tr.Set(f.db.Root.Pack(tuple.Tuple{"big", i}), big)
			}
			return nil
		}, fdbx.CodeTransactionTooLarge},
		// Retryable, but every attempt: the retry budget runs out.
		{"retry-budget", func(*fixture, fdb.Transaction) error {
			return fdb.Error{Code: fdbx.CodeNotCommitted}
		}, fdbx.CodeNotCommitted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t)
			f.db.SetRetryBudget(300 * time.Millisecond)
			reg := NewRegistry()
			reg.Register("fdb-bad", Handler{MaxFailures: 2, Step: func(_ context.Context, tr fdb.Transaction, _ *Task) (Step, error) {
				if err := tc.step(f, tr); err != nil {
					return Step{}, err
				}
				return Step{Done: true}, nil
			}})
			id, err := f.q.Enqueue(ctx, "fdb-bad", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
			for i := 1; i <= 2; i++ {
				_, err := r.RunOnce(ctx)
				if !fdbx.IsCode(err, tc.code) {
					t.Fatalf("run %d: %v, want FDB error %d", i, err, tc.code)
				}
				var re *fdbx.RetryError
				if tc.code == fdbx.CodeNotCommitted && !errors.As(err, &re) {
					t.Fatalf("run %d: %v, want a RetryError", i, err)
				}
				task, err := f.q.Task(ctx, id, 0)
				if err != nil {
					t.Fatal(err)
				}
				if task.Failures != i || task.Error == "" {
					t.Fatalf("run %d: task %+v, want %d failures", i, task, i)
				}
			}
			j, err := f.q.Get(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if j.Status != StatusFailed || j.Error == "" {
				t.Fatalf("job %+v, want FAILED", j)
			}
			if n, err := r.RunOnce(ctx); n != 0 || err != nil {
				t.Fatalf("failed job picked again: %d %v", n, err)
			}
		})
	}
	t.Run("transient", func(t *testing.T) {
		ctx := context.Background()
		f := newFixture(t)
		reg := NewRegistry()
		var calls atomic.Int64
		reg.Register("flaky", Handler{MaxFailures: 1, Step: func(context.Context, fdb.Transaction, *Task) (Step, error) {
			if calls.Add(1) <= 3 {
				return Step{}, fdb.Error{Code: fdbx.CodeNotCommitted}
			}
			return Step{Done: true}, nil
		}})
		id, err := f.q.Enqueue(ctx, "flaky", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
		if n, err := r.RunOnce(ctx); n != 1 || err != nil {
			t.Fatalf("run: %d %v", n, err)
		}
		j, _ := f.q.Get(ctx, id)
		task, _ := f.q.Task(ctx, id, 0)
		if j.Status != StatusDone || task.Failures != 0 {
			t.Fatalf("job %+v task %+v", j, task)
		}
	})
}

// TestFailuresConsecutive: MaxFailures counts failed steps since the last
// committed one, not over the task's life. A long task that makes
// progress between unrelated failures (a spent retry budget on a
// contended table, a flaky dependency) is not FAILED by their sum; a
// task stuck on the same step still is (TestFailingJob,
// TestFDBErrorsFailJob).
func TestFailuresConsecutive(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{"handler", errors.New("flaky")},
		{"retry-budget", fdb.Error{Code: fdbx.CodeNotCommitted}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t)
			f.db.SetRetryBudget(300 * time.Millisecond)
			reg := NewRegistry()
			// Each run commits one step, then the next step fails.
			var fail atomic.Bool
			const steps = 4
			reg.Register("long", Handler{MaxFailures: 2, Step: func(_ context.Context, _ fdb.Transaction, task *Task) (Step, error) {
				if fail.Load() {
					return Step{}, tc.err
				}
				fail.Store(true)
				return Step{Done: task.Steps+1 >= steps}, nil
			}})
			id, err := f.q.Enqueue(ctx, "long", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
			for i := 1; i <= steps; i++ {
				fail.Store(false)
				n, err := r.RunOnce(ctx)
				task, terr := f.q.Task(ctx, id, 0)
				if terr != nil {
					t.Fatal(terr)
				}
				j, jerr := f.q.Get(ctx, id)
				if jerr != nil {
					t.Fatal(jerr)
				}
				if i < steps {
					if err == nil || task.Steps != i || task.Failures != 1 || j.Status != StatusPending {
						t.Fatalf("run %d: %d %v, task %+v, job %+v: want 1 failure since the last step, job PENDING", i, n, err, task, j)
					}
					continue
				}
				if n != 1 || err != nil || !task.Done || task.Failures != 0 || j.Status != StatusDone {
					t.Fatalf("run %d: %d %v, task %+v, job %+v: want DONE", i, n, err, task, j)
				}
			}
		})
	}
}
