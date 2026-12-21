package jobs

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
)

// The test job "copy" walks the integers [Begin, End) of a task, two per
// step, and adds 1 to ('out', i) for each: any double application shows
// as a count of 2.

func u64(b []byte) uint64 {
	if len(b) == 0 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func b64(v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return b[:]
}

type fixture struct {
	db    *fdbx.DB
	q     *Queue
	steps atomic.Int64
}

func (f *fixture) outKey(i uint64) fdb.Key { return f.db.Root.Pack(tuple.Tuple{"out", int64(i)}) }

func (f *fixture) handler(stepHook func(owner string, t *Task) error) Handler {
	return Handler{
		Step: func(ctx context.Context, tr fdb.Transaction, t *Task) (Step, error) {
			if stepHook != nil {
				if err := stepHook("", t); err != nil {
					return Step{}, err
				}
			}
			cur := u64(t.Begin)
			if t.Cursor != nil {
				cur = u64(t.Cursor)
			}
			end := u64(t.End)
			for n := 0; n < 2 && cur < end; n++ {
				fdbx.AddInt64(tr, f.outKey(cur), 1)
				cur++
			}
			f.steps.Add(1)
			return Step{Cursor: b64(cur), Done: cur >= end}, nil
		},
		OnComplete: func(ctx context.Context, tr fdb.Transaction, j *Job) error {
			tr.Set(f.db.Root.Pack(tuple.Tuple{"complete", j.ID}), []byte("yes"))
			return nil
		},
	}
}

func newFixture(t *testing.T) *fixture {
	db := fdbtest.Open(t)
	q, err := NewQueue(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{db: db, q: q}
}

func (f *fixture) counts(t *testing.T, n uint64) []int64 {
	t.Helper()
	out, err := fdbx.Read(context.Background(), f.db, func(tr fdb.ReadTransaction) ([]int64, error) {
		res := make([]int64, n)
		for i := uint64(0); i < n; i++ {
			v, err := tr.Get(f.outKey(i)).Get()
			if err != nil {
				return nil, err
			}
			res[i] = fdbx.DecodeInt64(v)
		}
		return res, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func ranges(n, per uint64) [][2][]byte {
	var out [][2][]byte
	for b := uint64(0); b < n; b += per {
		out = append(out, [2][]byte{b64(b), b64(min(b+per, n))})
	}
	return out
}

func TestJobRunsToCompletion(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	reg := NewRegistry()
	reg.Register("copy", f.handler(nil))
	id, err := f.q.Enqueue(ctx, "copy", map[string]string{"x": "y"}, ranges(10, 4))
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{Queue: f.q, Registry: reg, Owner: "w1"}
	n, err := r.RunOnce(ctx)
	if err != nil || n != 3 {
		t.Fatalf("RunOnce: %d %v", n, err)
	}
	for i, c := range f.counts(t, 10) {
		if c != 1 {
			t.Fatalf("out[%d] = %d", i, c)
		}
	}
	j, err := f.q.Get(ctx, id)
	if err != nil || j.Status != StatusDone || j.Done != 3 || string(j.Params) != `{"x":"y"}` {
		t.Fatalf("job %+v %v", j, err)
	}
	v, _ := fdbx.Read(ctx, f.db, func(tr fdb.ReadTransaction) ([]byte, error) {
		return tr.Get(f.db.Root.Pack(tuple.Tuple{"complete", id})).Get()
	})
	if string(v) != "yes" {
		t.Fatal("OnComplete did not run")
	}
	// Nothing left to do.
	if n, _ := r.RunOnce(ctx); n != 0 {
		t.Fatalf("second run %d", n)
	}
	// Unregistered kinds are left alone.
	if _, err := f.q.Enqueue(ctx, "other", nil, nil); err != nil {
		t.Fatal(err)
	}
	if n, _ := r.RunOnce(ctx); n != 0 {
		t.Fatalf("other kind run %d", n)
	}
}

// A worker dies in the middle of a task (its context is cancelled, its
// lease stays); another worker takes the task over once the lease expired
// and resumes from the recorded progress: every unit is applied once.
func TestResumeAfterWorkerDeath(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	const total = 20
	id, err := f.q.Enqueue(ctx, "copy", nil, ranges(total, total))
	if err != nil {
		t.Fatal(err)
	}
	// Worker A: dies after 3 steps.
	ctxA, killA := context.WithCancel(ctx)
	var stepsA atomic.Int64
	regA := NewRegistry()
	regA.Register("copy", f.handler(func(string, *Task) error {
		if stepsA.Add(1) > 3 {
			killA()
			<-ctxA.Done()
			return ctxA.Err()
		}
		return nil
	}))
	a := &Runner{Queue: f.q, Registry: regA, Owner: "worker-a", Lease: 700 * time.Millisecond}
	_, _ = a.RunOnce(ctxA)

	task, err := f.q.Task(ctx, id, 0)
	if err != nil || task.Done || u64(task.Cursor) != 6 {
		t.Fatalf("after A: %+v %v", task, err)
	}
	// Worker B cannot take it while A's lease is valid.
	regB := NewRegistry()
	regB.Register("copy", f.handler(nil))
	b := &Runner{Queue: f.q, Registry: regB, Owner: "worker-b", Lease: 700 * time.Millisecond}
	if n, err := b.RunOnce(ctx); err != nil || n != 0 {
		t.Fatalf("B took a live lease: %d %v", n, err)
	}
	time.Sleep(900 * time.Millisecond)
	if n, err := b.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("B after expiry: %d %v", n, err)
	}
	for i, c := range f.counts(t, total) {
		if c != 1 {
			t.Fatalf("out[%d] = %d after takeover", i, c)
		}
	}
	j, _ := f.q.Get(ctx, id)
	if j.Status != StatusDone {
		t.Fatalf("job %+v", j)
	}
}

// A zombie worker (lease expired, task taken by another) cannot commit a
// step, nor can a worker whose lease expired without being taken.
func TestZombieCannotCommit(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	reg := NewRegistry()
	reg.Register("copy", f.handler(nil))
	id, err := f.q.Enqueue(ctx, "copy", nil, ranges(10, 10))
	if err != nil {
		t.Fatal(err)
	}
	a := &Runner{Queue: f.q, Registry: reg, Owner: "a", Lease: 300 * time.Millisecond}
	b := &Runner{Queue: f.q, Registry: reg, Owner: "b", Lease: 10 * time.Second}
	a.defaults()
	b.defaults()
	epochA, ok, err := a.claim(ctx, id, 0)
	if err != nil || !ok {
		t.Fatalf("claim a: %v %v", ok, err)
	}
	if _, err := a.step(ctx, id, 0, epochA); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	// Expired and not taken: A still cannot commit.
	if _, err := a.step(ctx, id, 0, epochA); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expired step: %v", err)
	}
	epochB, ok, err := b.claim(ctx, id, 0)
	if err != nil || !ok || epochB != epochA+1 {
		t.Fatalf("claim b: %d %v %v", epochB, ok, err)
	}
	// A reclaims nothing while B holds it.
	if _, ok, _ := a.claim(ctx, id, 0); ok {
		t.Fatal("a re-claimed a live lease")
	}
	if _, err := a.step(ctx, id, 0, epochA); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("zombie step: %v", err)
	}
	if err := b.work(ctx, id, 0, epochB); err != nil {
		t.Fatal(err)
	}
	for i, c := range f.counts(t, 10) {
		if c != 1 {
			t.Fatalf("out[%d] = %d", i, c)
		}
	}
}

func TestFailingJob(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	reg := NewRegistry()
	boom := errors.New("boom")
	reg.Register("bad", Handler{MaxFailures: 2, Step: func(context.Context, fdb.Transaction, *Task) (Step, error) { return Step{}, boom }})
	id, err := f.q.Enqueue(ctx, "bad", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{Queue: f.q, Registry: reg, Owner: "w"}
	for i := 0; i < 2; i++ {
		if _, err := r.RunOnce(ctx); !errors.Is(err, boom) {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	j, _ := f.q.Get(ctx, id)
	if j.Status != StatusFailed || j.Error == "" {
		t.Fatalf("job %+v", j)
	}
	if n, err := r.RunOnce(ctx); n != 0 || err != nil {
		t.Fatalf("failed job picked again: %d %v", n, err)
	}
}

// Run (the long-running loop) with several concurrent tasks and two workers.
func TestRunConcurrentWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newFixture(t)
	reg := NewRegistry()
	reg.Register("copy", f.handler(nil))
	const total = 64
	id, err := f.q.Enqueue(ctx, "copy", nil, ranges(total, 8))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"w1", "w2"} {
		r := &Runner{Queue: f.q, Registry: reg, Owner: name, Poll: 50 * time.Millisecond}
		go func() { _ = r.Run(ctx) }()
	}
	wctx, wcancel := context.WithTimeout(ctx, 20*time.Second)
	defer wcancel()
	j, err := f.q.Wait(wctx, id, 50*time.Millisecond)
	if err != nil || j.Status != StatusDone {
		t.Fatalf("wait: %+v %v", j, err)
	}
	for i, c := range f.counts(t, total) {
		if c != 1 {
			t.Fatalf("out[%d] = %d", i, c)
		}
	}
	list, err := f.q.List(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("list %v %v", list, err)
	}
	if err := f.q.Delete(ctx, id); err != nil {
		t.Fatal(err)
	}
	if j, _ := f.q.Get(ctx, id); j != nil {
		t.Fatal("deleted job still there")
	}
	_ = json.Marshal
	_ = fmt.Sprint
}

func TestScheduleAndPrune(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	reg := NewRegistry()
	var runs atomic.Int64
	reg.Register("tick", Handler{Step: func(context.Context, fdb.Transaction, *Task) (Step, error) {
		runs.Add(1)
		return Step{Done: true}, nil
	}})
	reg.Schedule(Schedule{Kind: "tick", Every: time.Hour})
	a := &Runner{Queue: f.q, Registry: reg, Owner: "a"}
	b := &Runner{Queue: f.q, Registry: reg, Owner: "b"}
	// Two workers, one hour period: a single job.
	if _, err := a.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := b.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 1 {
		t.Fatalf("%d runs", runs.Load())
	}
	list, _ := f.q.List(ctx)
	if len(list) != 1 || list[0].Status != StatusDone {
		t.Fatalf("jobs %+v", list)
	}
	if n, err := f.q.Prune(ctx, time.Now().Add(time.Minute)); err != nil || n != 1 {
		t.Fatalf("prune %d %v", n, err)
	}
	if list, _ := f.q.List(ctx); len(list) != 0 {
		t.Fatalf("after prune %+v", list)
	}
}
