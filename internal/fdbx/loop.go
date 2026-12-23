package fdbx

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// DefaultRetryBudget is how long the transaction loops keep retrying a
// contended or timed out operation, across fresh transactions, when
// neither the DB (SetRetryBudget) nor the context (WithRetryDeadline) says
// otherwise. cmd/dynafdb sets it from -fdb-retry-budget.
var DefaultRetryBudget = 10 * time.Second

// Backoff between two fresh transactions of one loop (FDB's OnError backs
// off within a transaction but starts over in a new one): exponential from
// restartBackoffMin, capped at restartBackoffMax, with jitter (a random
// delay between half and all of it).
const (
	restartBackoffMin = 20 * time.Millisecond
	restartBackoffMax = 1 * time.Second
)

// MaxRetryDelayMillis caps FDB's backoff between two attempts of one
// transaction (OnError: exponential from 10 ms with jitter; FDB's default
// cap is 1 s). Measured with TestContention, many writers incrementing one
// key: 48 writers, p99 0.84 s and 725 increments/s with 250 ms against
// 1.4 s and 450/s with 1 s, for 1.6 times as many conflicts; 256 writers,
// p99 2.4 s against 4.7 s.
const MaxRetryDelayMillis = 250

// Run executes fn in a transaction and commits it, retrying on retryable
// FDB errors (conflicts, too old, ...). fn runs once per attempt and must
// rebuild all its state each time; it may use MustGet (FDB error panics are
// recovered). A non-FDB error returned by fn aborts without committing.
//
// A transaction lives at most TxTimeoutMillis; when it times out while
// retrying, Run starts a fresh one (after a jittered backoff) until the
// retry budget is spent (RetryDeadline), then returns a *RetryError.
//
// Run does not protect against commit_unknown_result: a retry after it may
// apply fn twice. Use it for idempotent work (blind sets, reads, control
// plane writes guarded by their own reads) and RunIdempotent otherwise.
func Run[T any](ctx context.Context, d *DB, fn func(tr fdb.Transaction) (T, error)) (T, error) {
	return run(ctx, d, nil, fn)
}

// RunIdempotent is Run with an idempotency marker (see Marker).
func RunIdempotent[T any](ctx context.Context, d *DB, m Marker[T], fn func(tr fdb.Transaction) (T, error)) (T, error) {
	return run(ctx, d, &m, fn)
}

// Read executes fn in a transaction that is never committed, retrying on
// retryable errors like Run. Use tr.Snapshot() inside fn for snapshot
// reads.
func Read[T any](ctx context.Context, d *DB, fn func(tr fdb.ReadTransaction) (T, error)) (T, error) {
	var zero T
	l := newLoop(ctx, d, true)
	for {
		tr, err := l.begin()
		if err != nil {
			return zero, l.done(err)
		}
		for {
			if err := ctx.Err(); err != nil {
				return zero, l.done(err)
			}
			l.attempts++
			ret, err := call(func() (T, error) { return fn(tr) })
			if err == nil {
				return ret, l.done(nil)
			}
			again, err := l.retry(tr, err)
			if err != nil {
				return zero, l.done(err)
			}
			if !again {
				break // fresh transaction
			}
		}
	}
}

func run[T any](ctx context.Context, d *DB, m *Marker[T], fn func(tr fdb.Transaction) (T, error)) (T, error) {
	var zero T
	l := newLoop(ctx, d, false)
	for {
		tr, err := l.begin()
		if err != nil {
			return zero, l.done(err)
		}
		for {
			if err := ctx.Err(); err != nil {
				return zero, l.done(err)
			}
			l.attempts++
			ret, fromMarker, committing, err := attempt(l, tr, m, l.maybe, fn)
			if err == nil {
				if fromMarker {
					l.d.stats.MarkerHits.Add(1)
					if f := l.d.faults.Load(); f != nil {
						f.MarkerHits.Add(1)
					}
				}
				return ret, l.done(nil)
			}
			// Any failure of the commit itself, but a conflict, leaves the
			// outcome unknown: commit_unknown_result, a timeout or a
			// cancellation while committing.
			if MaybeCommitted(err) || (committing && !IsCode(err, CodeNotCommitted)) {
				l.maybe = true
			}
			again, err := l.retry(tr, err)
			if err != nil {
				return zero, l.done(err)
			}
			if !again {
				break // fresh transaction; the marker is read again there
			}
		}
	}
}

// loop is the state of one Run, RunIdempotent or Read call.
type loop struct {
	ctx      context.Context
	d        *DB
	readOnly bool
	start    time.Time
	deadline time.Time // retry budget
	stop     func() bool

	attempts int // calls of fn
	txs      int // transactions created
	last     error
	conflict bool // the last retried error was a conflict
	maybe    bool // an attempt may have committed (Run, RunIdempotent)
}

func newLoop(ctx context.Context, d *DB, readOnly bool) *loop {
	now := time.Now()
	l := &loop{ctx: ctx, d: d, readOnly: readOnly, start: now, deadline: RetryDeadline(ctx, d, now)}
	d.stats.Transactions.Add(1)
	return l
}

// begin creates the next transaction of the loop (after a backoff when it
// is not the first) and binds the context's cancellation to it.
func (l *loop) begin() (fdb.Transaction, error) {
	if l.stop != nil {
		l.stop()
		l.stop = nil
	}
	if l.txs > 0 {
		l.d.stats.Restarts.Add(1)
		l.observe(Event{Kind: EventRestart, Attempts: l.attempts, Err: l.last})
		if err := l.sleep(restartDelay(l.txs)); err != nil {
			return fdb.Transaction{}, err
		}
	}
	l.txs++
	tr, err := newTx(l.d)
	if err != nil {
		return tr, err
	}
	l.stop = context.AfterFunc(l.ctx, tr.Cancel)
	return tr, nil
}

// restartDelay is the backoff before the n-th fresh transaction (n >= 1).
func restartDelay(n int) time.Duration {
	d := restartBackoffMin << min(n-1, 10)
	if d > restartBackoffMax || d <= 0 {
		d = restartBackoffMax
	}
	return d/2 + rand.N(d/2+1)
}

// sleep waits d, or less when the retry budget ends first; it fails when
// the context is done.
func (l *loop) sleep(d time.Duration) error {
	if rest := time.Until(l.deadline); rest < d {
		d = max(rest, 0)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-l.ctx.Done():
		return l.ctx.Err()
	case <-t.C:
		return nil
	}
}

// retry handles the error of an attempt. again: retry in the same
// transaction (OnError reset it and backed off); !again with a nil error:
// start a fresh transaction; a non-nil error ends the loop.
func (l *loop) retry(tr fdb.Transaction, err error) (again bool, _ error) {
	var fe fdb.Error
	if !errors.As(err, &fe) {
		return false, err // application error: abort
	}
	if cerr := l.ctx.Err(); cerr != nil {
		return false, cerr
	}
	l.count(fe.Code)
	l.last = err
	l.conflict = fe.Code == CodeNotCommitted
	if f := l.d.faults.Load(); f != nil && f.take(&f.restarts) {
		f.InjectedRestarts.Add(1)
		return l.restartOrGiveUp()
	}
	oerr := tr.OnError(fe).Get()
	if l.ctx.Err() != nil {
		return false, l.ctx.Err()
	}
	if oerr == nil {
		if time.Now().After(l.deadline) {
			return false, l.exhausted()
		}
		l.d.stats.Retries.Add(1)
		l.observe(Event{Kind: EventRetry, Code: fe.Code, Attempts: l.attempts, Err: err})
		return true, nil
	}
	// OnError refused. When the transaction outlived TxTimeoutMillis (its
	// timeout covers every retry since API 610), a fresh transaction may
	// still succeed; anything else (transaction_too_large, ...) is final.
	if IsCode(oerr, CodeTransactionTimedOut) || fe.Code == CodeTransactionTimedOut {
		return l.restartOrGiveUp()
	}
	return false, err
}

func (l *loop) restartOrGiveUp() (bool, error) {
	if !time.Now().Add(restartBackoffMin / 2).Before(l.deadline) {
		return false, l.exhausted()
	}
	return false, nil
}

func (l *loop) exhausted() error {
	l.d.stats.Exhausted.Add(1)
	return &RetryError{Err: l.last, Attempts: l.attempts, Transactions: l.txs, Elapsed: time.Since(l.start), Conflict: l.conflict,
		MaybeCommitted: l.maybe}
}

func (l *loop) count(code int) {
	switch code {
	case CodeNotCommitted:
		l.d.stats.Conflicts.Add(1)
	case CodeCommitUnknownResult, CodeClusterVersionChanged:
		l.d.stats.UnknownResults.Add(1)
	case CodeTransactionTimedOut:
		l.d.stats.Timeouts.Add(1)
	}
}

// done records the end of the loop and returns err.
func (l *loop) done(err error) error {
	if l.stop != nil {
		l.stop()
		l.stop = nil
	}
	l.d.stats.Attempts.Add(int64(l.attempts))
	if err != nil {
		l.d.stats.Failures.Add(1)
	}
	l.observe(Event{Kind: EventDone, ReadOnly: l.readOnly, Duration: time.Since(l.start), Attempts: l.attempts, Transactions: l.txs, Err: err})
	return err
}

func (l *loop) observe(ev Event) {
	if o := l.d.observer.Load(); o != nil {
		ev.ReadOnly = l.readOnly
		(*o).Observe(l.ctx, ev)
	}
}

func newTx(d *DB) (fdb.Transaction, error) {
	tr, err := d.FDB.CreateTransaction()
	if err != nil {
		return tr, fmt.Errorf("fdbx: create transaction: %w", err)
	}
	if err := setOptions(tr); err != nil {
		return tr, err
	}
	return tr, nil
}

// setOptions applies the per-transaction limits. From API 610 the timeout
// and the size limit survive OnError.
func setOptions(tr fdb.Transaction) error {
	if err := tr.Options().SetTimeout(TxTimeoutMillis); err != nil {
		return err
	}
	if err := tr.Options().SetMaxRetryDelay(MaxRetryDelayMillis); err != nil {
		return err
	}
	return tr.Options().SetSizeLimit(TxSizeLimit)
}

// Reset drops everything the current attempt did in tr (writes, reads,
// conflict ranges, options) and applies the loop's per-transaction options
// again, which FoundationDB's reset clears: fn of Run or RunIdempotent may
// call it to start its attempt over at a new read version, for example to
// commit a failure record without the writes made before the failure. The
// read conflict RunIdempotent adds on the marker key, and the marker read
// it made after an unknown result, are dropped too: fn must read the
// marker again (ReadMarker) before writing anything that relies on it.
func Reset(tr fdb.Transaction) error {
	tr.Reset()
	return setOptions(tr)
}

// call runs f and turns a panicked fdb.Error (MustGet) into an error.
func call[T any](f func() (T, error)) (ret T, err error) {
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(fdb.Error); ok {
				err = e
				return
			}
			panic(r)
		}
	}()
	return f()
}

// attempt runs one try of fn and commits it. committing tells whether the
// error (if any) came from the commit.
func attempt[T any](l *loop, tr fdb.Transaction, m *Marker[T], maybe bool, fn func(tr fdb.Transaction) (T, error)) (ret T, fromMarker, committing bool, err error) {
	var zero T
	if m != nil {
		if maybe {
			v, err := call(func() ([]byte, error) { return readMarker(tr, m.Key) })
			if err != nil {
				return zero, false, false, err
			}
			if v != nil {
				r, err := m.Decode(MarkerPayload(v))
				if err != nil {
					return zero, false, false, fmt.Errorf("fdbx: decode marker: %w", err)
				}
				return r, true, false, nil
			}
		}
		if err := tr.AddReadConflictKey(fdb.Key(m.Key)); err != nil {
			return zero, false, false, err
		}
	}
	ret, err = call(func() (T, error) { return fn(tr) })
	if err != nil {
		return zero, false, false, err
	}
	if m != nil {
		payload, err := m.Encode(ret)
		if err != nil {
			return zero, false, false, fmt.Errorf("fdbx: encode marker: %w", err)
		}
		writeMarker(tr, m.Key, MarkerValue(time.Now(), payload))
	}
	if err := l.commit(tr); err != nil {
		return zero, false, true, err
	}
	return ret, false, false, nil
}

func (l *loop) commit(tr fdb.Transaction) error {
	d := l.d
	f := d.faults.Load()
	if f != nil && f.take(&f.conflicts) {
		f.InjectedConflicts.Add(1)
		return fdb.Error{Code: CodeNotCommitted}
	}
	var size int64
	if d.observer.Load() != nil {
		// Local to the client library (no round trip); only computed for
		// an observer (EventCommit.Bytes).
		size, _ = tr.GetApproximateSize().Get()
	}
	start := time.Now()
	err := tr.Commit().Get()
	dur := time.Since(start)
	d.stats.CommitNanos.Add(int64(dur))
	if err == nil {
		d.stats.Commits.Add(1)
	} else {
		d.stats.CommitErrors.Add(1)
	}
	l.observe(Event{Kind: EventCommit, Duration: dur, Attempts: l.attempts, Bytes: size, Err: err})
	if err != nil {
		return err
	}
	if f != nil {
		f.Commits.Add(1)
		if f.take(&f.unknown) {
			f.InjectedUnknown.Add(1)
			return fdb.Error{Code: CodeCommitUnknownResult}
		}
		if f.take(&f.timeouts) {
			f.InjectedTimeouts.Add(1)
			return fdb.Error{Code: CodeTransactionTimedOut}
		}
	}
	return nil
}

// Faults injects failures into the commits of one DB (tests only): an
// injected conflict fails the commit with not_committed without sending
// it; an injected unknown result or timeout really commits, then reports
// commit_unknown_result or transaction_timed_out to the loop; an injected
// restart makes the loop treat the next retryable error as if the
// transaction had timed out (a fresh transaction follows).
type Faults struct {
	conflicts atomic.Int64
	unknown   atomic.Int64
	timeouts  atomic.Int64
	restarts  atomic.Int64

	// Counters, for assertions.
	Commits           atomic.Int64 // real successful commits
	InjectedConflicts atomic.Int64
	InjectedUnknown   atomic.Int64
	InjectedTimeouts  atomic.Int64
	InjectedRestarts  atomic.Int64
	MarkerHits        atomic.Int64 // results answered from an idempotency marker
}

// ConflictNext makes the next n commits fail with not_committed.
func (f *Faults) ConflictNext(n int) { f.conflicts.Add(int64(n)) }

// UnknownNext makes the next n successful commits report
// commit_unknown_result.
func (f *Faults) UnknownNext(n int) { f.unknown.Add(int64(n)) }

// TimeoutAfterCommitNext makes the next n successful commits report
// transaction_timed_out (1031), as when the transaction timeout fires
// while the commit is in flight: the outcome is unknown and the loop goes
// on in a fresh transaction.
func (f *Faults) TimeoutAfterCommitNext(n int) { f.timeouts.Add(int64(n)) }

// RestartNext makes the loop start a fresh transaction after the next n
// retryable errors, instead of OnError in the same one.
func (f *Faults) RestartNext(n int) { f.restarts.Add(int64(n)) }

func (f *Faults) take(c *atomic.Int64) bool {
	for {
		n := c.Load()
		if n <= 0 {
			return false
		}
		if c.CompareAndSwap(n, n-1) {
			return true
		}
	}
}
