package fdbx_test

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
)

// A commit that really happened but reported transaction_timed_out (the
// timeout fired while committing) is of unknown outcome: the loop goes on
// in a fresh transaction, which reads the marker back (D11).
func TestRunIdempotentTimeoutAfterCommit(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.TimeoutAfterCommitNext(1)
	before := d.Stats().Snapshot()
	n, err := fdbx.RunIdempotent(context.Background(), d, intMarker(d.Root.Pack(tuple.Tuple{"marker", "t1"})), increment(d))
	if err != nil {
		t.Fatal(err)
	}
	after := d.Stats().Snapshot()
	if n != 1 || readCounter(t, d) != 1 || f.Commits.Load() != 1 || f.MarkerHits.Load() != 1 || f.InjectedTimeouts.Load() != 1 {
		t.Fatalf("n=%d counter=%d commits=%d hits=%d", n, readCounter(t, d), f.Commits.Load(), f.MarkerHits.Load())
	}
	if after.Restarts-before.Restarts != 1 || after.Timeouts-before.Timeouts != 1 || after.MarkerHits-before.MarkerHits != 1 {
		t.Fatalf("stats %+v -> %+v", before, after)
	}
}

// After commit_unknown_result, a loop that has to start a fresh
// transaction still reads the marker there first.
func TestRunIdempotentUnknownThenFreshTransaction(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.UnknownNext(1)
	f.RestartNext(1)
	n, err := fdbx.RunIdempotent(context.Background(), d, intMarker(d.Root.Pack(tuple.Tuple{"marker", "u1"})), increment(d))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || readCounter(t, d) != 1 || f.Commits.Load() != 1 || f.MarkerHits.Load() != 1 || f.InjectedRestarts.Load() != 1 {
		t.Fatalf("n=%d counter=%d commits=%d hits=%d restarts=%d", n, readCounter(t, d), f.Commits.Load(), f.MarkerHits.Load(), f.InjectedRestarts.Load())
	}
}

// Without a marker the same sequence applies twice (what Run documents).
func TestRunTimeoutAfterCommitWithoutMarker(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.TimeoutAfterCommitNext(1)
	if _, err := fdbx.Run(context.Background(), d, increment(d)); err != nil {
		t.Fatal(err)
	}
	if readCounter(t, d) != 2 {
		t.Fatalf("counter %d", readCounter(t, d))
	}
}

// Conflicts across fresh transactions, then success.
func TestRunConflictsAcrossTransactions(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.ConflictNext(3)
	f.RestartNext(2)
	n, err := fdbx.Run(context.Background(), d, increment(d))
	if err != nil || n != 1 || f.InjectedConflicts.Load() != 3 || f.InjectedRestarts.Load() != 2 {
		t.Fatalf("n=%d err=%v conflicts=%d restarts=%d", n, err, f.InjectedConflicts.Load(), f.InjectedRestarts.Load())
	}
}

// When the budget is spent, the loop returns a *RetryError wrapping the
// last FDB error.
func TestRunRetryBudgetSpent(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	d.SetRetryBudget(300 * time.Millisecond)
	f.ConflictNext(1 << 20)
	start := time.Now()
	_, err := fdbx.Run(context.Background(), d, increment(d))
	el := time.Since(start)
	var re *fdbx.RetryError
	if !errors.As(err, &re) || !re.Conflict || !fdbx.IsCode(err, fdbx.CodeNotCommitted) || re.Attempts < 2 || re.MaybeCommitted {
		t.Fatalf("err=%v", err)
	}
	if el > 2*time.Second {
		t.Fatalf("gave up after %s with a 300 ms budget", el)
	}
	if readCounter(t, d) != 0 || d.Stats().Exhausted.Load() != 1 {
		t.Fatalf("counter %d exhausted %d", readCounter(t, d), d.Stats().Exhausted.Load())
	}
	f.ConflictNext(-(1 << 20))

	// A request deadline in the context wins over the DB budget.
	d.SetRetryBudget(time.Hour)
	f.ConflictNext(1 << 20)
	ctx := fdbx.WithRetryDeadline(context.Background(), time.Now().Add(200*time.Millisecond))
	start = time.Now()
	if _, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) (int, error) {
		return 0, fdb.Error{Code: fdbx.CodeNotCommitted}
	}); !errors.As(err, &re) {
		t.Fatalf("read: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("read gave up after %s", time.Since(start))
	}
}

// A spent budget after an attempt of unknown outcome says so
// (MaybeCommitted): BatchWriteItem then settles the group's marker.
func TestRunRetryBudgetSpentMaybeCommitted(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	d.SetRetryBudget(300 * time.Millisecond)
	for _, inject := range []func(int){f.UnknownNext, f.TimeoutAfterCommitNext} {
		inject(1)
		calls, inc := 0, increment(d)
		_, err := fdbx.Run(context.Background(), d, func(tr fdb.Transaction) (int, error) {
			if calls++; calls == 2 { // injected conflicts come before other faults
				f.ConflictNext(1 << 20)
			}
			return inc(tr)
		})
		var re *fdbx.RetryError
		if !errors.As(err, &re) || !re.MaybeCommitted {
			t.Fatalf("err=%v", err)
		}
		f.ConflictNext(-(1 << 20))
	}
}

// A context cancelled during the backoff ends the loop with its error.
func TestRunCancelledWhileRetrying(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.ConflictNext(1 << 20)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err := fdbx.Run(ctx, d, increment(d))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
}

func TestObserver(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	var mu sync.Mutex
	kinds := map[fdbx.EventKind]int{}
	d.SetObserver(fdbx.ObserverFunc(func(_ context.Context, ev fdbx.Event) {
		mu.Lock()
		kinds[ev.Kind]++
		mu.Unlock()
	}))
	defer d.SetObserver(nil)
	f.ConflictNext(1)
	if _, err := fdbx.Run(context.Background(), d, increment(d)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	// The injected conflict fails before the commit is sent: one real
	// commit, one retry, one end.
	if kinds[fdbx.EventCommit] != 1 || kinds[fdbx.EventRetry] != 1 || kinds[fdbx.EventDone] != 1 {
		t.Fatalf("events %v", kinds)
	}
}

// TestContention runs many writers on one key with the default budget:
// no error at all (the case that answered 500 when a transaction's 5 s
// timeout bounded every retry), an exact count, and the latency
// distribution in the log.
func TestContention(t *testing.T) {
	if testing.Short() {
		t.Skip("contention test")
	}
	d := fdbtest.Open(t)
	const writers, each = 96, 25
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		lats []time.Duration
		errs atomic.Int64
	)
	start := time.Now()
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				s := time.Now()
				_, err := fdbx.Run(context.Background(), d, increment(d))
				l := time.Since(s)
				if err != nil {
					errs.Add(1)
					t.Errorf("writer: %v", err)
					return
				}
				mu.Lock()
				lats = append(lats, l)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	total := time.Since(start)
	if errs.Load() != 0 {
		t.Fatalf("%d errors", errs.Load())
	}
	if got := readCounter(t, d); got != writers*each {
		t.Fatalf("counter %d, want %d", got, writers*each)
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	q := func(p float64) time.Duration { return lats[int(p*float64(len(lats)-1))] }
	s := d.Stats().Snapshot()
	t.Logf("%d writers x %d increments on one key: %s, %.0f/s; latency p50 %s p90 %s p99 %s max %s; conflicts %d, retries %d, restarts %d",
		writers, each, total.Round(time.Millisecond), float64(writers*each)/total.Seconds(),
		q(0.5).Round(time.Millisecond), q(0.9).Round(time.Millisecond), q(0.99).Round(time.Millisecond), lats[len(lats)-1].Round(time.Millisecond),
		s.Conflicts, s.Retries, s.Restarts)
}

// A spent budget tells whether an attempt may have committed: not after
// conflicts only, yes once a commit reported commit_unknown_result.
func TestRetryErrorMaybeCommitted(t *testing.T) {
	d := fdbtest.Open(t)
	for _, unknown := range []bool{false, true} {
		f := &fdbx.Faults{}
		d.SetFaults(f)
		if unknown {
			f.UnknownNext(1)
		}
		calls := 0
		fn := func(tr fdb.Transaction) (int, error) {
			calls++
			if calls == 2 {
				f.ConflictNext(1 << 30) // after the first (unknown) commit
			}
			tr.Set(d.Root.Pack(tuple.Tuple{"maybe", unknown}), []byte("x"))
			return 0, nil
		}
		if !unknown {
			f.ConflictNext(1 << 30)
		}
		ctx := fdbx.WithRetryDeadline(context.Background(), time.Now().Add(100*time.Millisecond))
		_, err := fdbx.Run(ctx, d, fn) // no marker: the unknown commit does not end the loop
		d.SetFaults(nil)
		var re *fdbx.RetryError
		if !errors.As(err, &re) {
			t.Fatalf("unknown=%v: %v", unknown, err)
		}
		if re.MaybeCommitted != unknown {
			t.Fatalf("unknown=%v: MaybeCommitted %v (%v)", unknown, re.MaybeCommitted, err)
		}
	}
}
