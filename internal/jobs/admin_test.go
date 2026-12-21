package jobs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// A FAILED job is retried: the failing task resumes after its last
// committed step, the other tasks keep their progress, nothing is applied
// twice, and the job ends DONE.
func TestRetryFailedJob(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	reg := NewRegistry()
	var broken atomic.Bool
	broken.Store(true)
	boom := errors.New("boom")
	h := f.handler(func(_ string, tk *Task) error {
		// Task 1 fails after its first step until repaired.
		if tk.Index == 1 && tk.Steps >= 1 && broken.Load() {
			return boom
		}
		return nil
	})
	h.MaxFailures = 2
	reg.Register("copy", h)
	id, err := f.q.Enqueue(ctx, "copy", nil, ranges(12, 6))
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
	for range 3 {
		_, _ = r.RunOnce(ctx)
	}
	j, _ := f.q.Get(ctx, id)
	if j.Status != StatusFailed {
		t.Fatalf("job %+v, want FAILED", j)
	}
	if _, err := f.q.Retry(ctx, "nope"); !errors.Is(err, ErrNoJob) {
		t.Fatalf("retry unknown: %v", err)
	}
	broken.Store(false)
	j, err = f.q.Retry(ctx, id)
	if err != nil || j.Status != StatusPending || j.Error != "" || !j.Ended.IsZero() {
		t.Fatalf("retry: %+v %v", j, err)
	}
	if _, err := f.q.Retry(ctx, id); err == nil {
		t.Fatal("retry of a PENDING job accepted")
	}
	ts, err := f.q.Tasks(ctx, id)
	if err != nil || len(ts) != 2 || ts[1].Failures != 0 || ts[1].Error != "" || ts[1].Steps != 1 {
		t.Fatalf("tasks after retry: %+v %v", ts, err)
	}
	if _, err := r.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	j, _ = f.q.Get(ctx, id)
	if j.Status != StatusDone || j.Done != 2 {
		t.Fatalf("job after retry %+v", j)
	}
	for i, c := range f.counts(t, 12) {
		if c != 1 {
			t.Fatalf("out[%d] = %d", i, c)
		}
	}
	if _, err := f.q.Retry(ctx, id); err == nil {
		t.Fatal("retry of a DONE job accepted")
	}
}

// Abort stops a job a runner is working on: the runner's next step finds
// the job ABORTED and commits nothing, no runner takes it again, Wait
// returns, and Retry puts it back.
func TestAbortRunningJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newFixture(t)
	reg := NewRegistry()
	started := make(chan struct{})
	var once, fast atomic.Bool
	h := f.handler(func(string, *Task) error {
		if once.CompareAndSwap(false, true) {
			close(started)
		}
		if !fast.Load() {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	})
	reg.Register("copy", h)
	id, err := f.q.Enqueue(ctx, "copy", nil, ranges(2000, 1000))
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{Queue: f.q, Registry: reg, Owner: "w", Poll: 50 * time.Millisecond}
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	<-started
	time.Sleep(100 * time.Millisecond)
	j, err := f.q.Abort(ctx, id, "operator")
	if err != nil || j.Status != StatusAborted || j.Error != "operator" {
		t.Fatalf("abort: %+v %v", j, err)
	}
	stepsAtAbort := f.steps.Load()
	time.Sleep(300 * time.Millisecond)
	// At most the step in flight can have run its handler again (it
	// conflicts and stops); none commits.
	ts, err := f.q.Tasks(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, tk := range ts {
		total += tk.Steps
		if tk.Done {
			t.Fatalf("task %d done after abort", tk.Index)
		}
	}
	var sum int64
	for _, c := range f.counts(t, 2000) {
		if c > 1 {
			t.Fatal("double application")
		}
		sum += c
	}
	if sum != int64(2*total) {
		t.Fatalf("committed %d outputs for %d steps", sum, total)
	}
	if f.steps.Load() > stepsAtAbort+int64(r.Concurrency)+1 {
		t.Fatalf("steps kept running: %d then %d", stepsAtAbort, f.steps.Load())
	}
	wj, err := f.q.Wait(ctx, id, 10*time.Millisecond)
	if err != nil || wj.Status != StatusAborted {
		t.Fatalf("wait: %+v %v", wj, err)
	}
	if j, err := f.q.Abort(ctx, id, "again"); err != nil || j.Error != "operator" {
		t.Fatalf("second abort: %+v %v", j, err)
	}
	cancel()
	<-done

	// Retry resumes from the committed progress and finishes.
	fast.Store(true)
	if _, err := f.q.Retry(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	r2 := &Runner{Queue: f.q, Registry: reg, Owner: "w2"}
	if _, err := r2.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i, c := range f.counts(t, 2000) {
		if c != 1 {
			t.Fatalf("out[%d] = %d", i, c)
		}
	}
	if j, err := f.q.Abort(context.Background(), id, ""); err == nil {
		t.Fatalf("abort of a DONE job accepted: %+v", j)
	}
}

// Prune deletes aborted jobs like finished ones.
func TestPruneAborted(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	id, err := f.q.Enqueue(ctx, "copy", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.q.Abort(ctx, id, ""); err != nil {
		t.Fatal(err)
	}
	n, err := f.q.Prune(ctx, time.Now().Add(time.Hour))
	if err != nil || n != 1 {
		t.Fatalf("prune: %d %v", n, err)
	}
	if _, err := f.q.Tasks(ctx, id); !errors.Is(err, ErrNoJob) {
		t.Fatalf("tasks of pruned job: %v", err)
	}
}
