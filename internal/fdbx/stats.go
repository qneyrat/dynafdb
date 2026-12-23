package fdbx

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

// RetryError is returned by Run, RunIdempotent and Read when the retry
// budget is spent: the operation kept failing with retryable errors
// (conflicts on a hot key, timeouts of an unreachable or saturated
// cluster). Nothing was committed by the last attempt; for RunIdempotent
// an earlier one may have been (the caller cannot tell, as after a
// timeout). It wraps the last FDB error, so IsCode still sees it.
type RetryError struct {
	Err          error         // last FDB error
	Attempts     int           // calls of fn
	Transactions int           // transactions created
	Elapsed      time.Duration // time spent in the loop
	// Conflict is true when the last error was a conflict (not_committed):
	// the operation lost to concurrent writers of the same keys.
	Conflict bool
	// MaybeCommitted is true when an attempt of the loop may have
	// committed: a commit failed otherwise than with not_committed
	// (commit_unknown_result, a timeout or cancellation while committing,
	// ...). When false, no attempt committed and none still can: every
	// commit was refused or never sent. Always false for Read.
	MaybeCommitted bool
}

func (e *RetryError) Error() string {
	return fmt.Sprintf("fdbx: retry budget spent after %d attempts in %d transactions (%s): %v",
		e.Attempts, e.Transactions, e.Elapsed.Round(time.Millisecond), e.Err)
}

func (e *RetryError) Unwrap() error { return e.Err }

type deadlineKey struct{}

// WithRetryDeadline bounds the retries of every transaction loop run with
// the returned context: after t they stop and return a *RetryError. The
// server sets it once per request, so that a request made of several
// transactions (BatchWriteItem groups, DeleteTable's two steps) shares one
// budget. It does not cancel anything: a running attempt finishes.
func WithRetryDeadline(ctx context.Context, t time.Time) context.Context {
	if cur, ok := ctx.Value(deadlineKey{}).(time.Time); ok && cur.Before(t) {
		return ctx
	}
	return context.WithValue(ctx, deadlineKey{}, t)
}

// RetryDeadline returns when a loop started at now stops retrying: the
// context's WithRetryDeadline, else now plus the DB's retry budget; never
// after the context's own deadline.
func RetryDeadline(ctx context.Context, d *DB, now time.Time) time.Time {
	t, ok := ctx.Value(deadlineKey{}).(time.Time)
	if !ok {
		t = now.Add(d.RetryBudget())
	}
	if cd, ok := ctx.Deadline(); ok && cd.Before(t) {
		t = cd
	}
	return t
}

// Stats counts what the transaction loops of a DB did, since it was
// opened. Every field is updated atomically: read them at any time (an
// exporter reads them on scrape, see Snapshot).
type Stats struct {
	Transactions   atomic.Int64 // Run, RunIdempotent and Read calls
	Attempts       atomic.Int64 // calls of fn, all loops (finished ones)
	Retries        atomic.Int64 // retries in the same transaction (OnError accepted)
	Restarts       atomic.Int64 // fresh transactions after one timed out
	Conflicts      atomic.Int64 // not_committed (1020) errors, injected ones included
	UnknownResults atomic.Int64 // commit_unknown_result (1021) and cluster_version_changed (1039)
	Timeouts       atomic.Int64 // transaction_timed_out (1031)
	MarkerHits     atomic.Int64 // RunIdempotent answers read back from a marker
	Exhausted      atomic.Int64 // loops that returned a *RetryError
	Failures       atomic.Int64 // loops that returned any error (application errors included)
	Commits        atomic.Int64 // successful commits
	CommitErrors   atomic.Int64 // failed commits
	CommitNanos    atomic.Int64 // total time spent in Commit, successful or not
}

// StatsSnapshot is a copy of Stats.
type StatsSnapshot struct {
	Transactions, Attempts, Retries, Restarts, Conflicts, UnknownResults, Timeouts int64
	MarkerHits, Exhausted, Failures, Commits, CommitErrors                         int64
	CommitTime                                                                     time.Duration
}

// Snapshot copies the counters.
func (s *Stats) Snapshot() StatsSnapshot {
	return StatsSnapshot{
		Transactions: s.Transactions.Load(), Attempts: s.Attempts.Load(), Retries: s.Retries.Load(),
		Restarts: s.Restarts.Load(), Conflicts: s.Conflicts.Load(), UnknownResults: s.UnknownResults.Load(),
		Timeouts: s.Timeouts.Load(), MarkerHits: s.MarkerHits.Load(), Exhausted: s.Exhausted.Load(),
		Failures: s.Failures.Load(), Commits: s.Commits.Load(), CommitErrors: s.CommitErrors.Load(),
		CommitTime: time.Duration(s.CommitNanos.Load()),
	}
}

// EventKind tells what an Event reports.
type EventKind uint8

const (
	// EventCommit: one commit call (Duration, Err nil on success).
	EventCommit EventKind = iota + 1
	// EventRetry: a retryable error (Code) before a retry in the same
	// transaction.
	EventRetry
	// EventRestart: a fresh transaction is about to start (Err is the last
	// error of the previous one).
	EventRestart
	// EventDone: the loop returns (Duration of the whole loop, Attempts,
	// Transactions, Err).
	EventDone
)

// Event is what an Observer receives.
type Event struct {
	Kind         EventKind
	ReadOnly     bool // a Read loop
	Code         int  // FDB error code (EventRetry)
	Duration     time.Duration
	Attempts     int
	Transactions int
	// Bytes is the approximate size of the transaction being committed
	// (EventCommit; FDB's get_approximate_size: mutations, read and write
	// conflict ranges).
	Bytes int64
	Err   error
}

// Observer receives the events of the transaction loops of a DB, inline:
// implementations must be fast and safe for concurrent use. ctx is the
// context the loop runs with (the request's: request ID, trace span).
type Observer interface {
	Observe(ctx context.Context, ev Event)
}

// ObserverFunc adapts a function to Observer.
type ObserverFunc func(ctx context.Context, ev Event)

// Observe implements Observer.
func (f ObserverFunc) Observe(ctx context.Context, ev Event) { f(ctx, ev) }
