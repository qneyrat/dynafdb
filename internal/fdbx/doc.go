// Package fdbx is dynafdb's thin layer over the FoundationDB Go bindings:
// opening the database, the root directory of a cell, the transaction
// loop, idempotency markers, versionstamps and fault injection.
//
// # Opening
//
// Open(ctx, Config{ClusterFile, Cell}) selects API version 740 (once per
// process, SelectAPIVersion), opens the cluster and creates or opens the
// directory ["dynafdb", Cell] (Cell defaults to "default"). DB.Root is that
// directory; DB.Dir("catalog") and DB.Dir("jobs") open subdirectories.
// Tests use fdbtest.Open(t), which roots the DB at ["dynafdb-test",
// <test>-<nanotime>] and removes it at the end: several agents share the
// development cluster, so tests never write outside their own root.
//
// # Transactions
//
// Run(ctx, db, fn) runs fn in a transaction and commits it. Every
// transaction has a 5 s timeout (TxTimeoutMillis) and a 10 MB size limit
// (TxSizeLimit). Retryable FDB errors (conflict, too old, ...) go through
// OnError (FDB's exponential backoff with jitter, capped at
// MaxRetryDelayMillis = 250 ms instead of FDB's 1 s) and fn runs again: fn
// must rebuild all of its state on each call and must not have effects
// outside the transaction. fn may use MustGet; a panicked fdb.Error is
// recovered as an error. A non-FDB error returned by fn aborts without
// committing (validation errors, ConditionalCheckFailedException...). The
// context cancels the transaction.
//
// Read(ctx, db, fn) is the same loop without commit, for read-only work
// (use tr.Snapshot() for snapshot reads, e.g. Scan pages).
//
// # Retry budget
//
// The 5 s timeout of a transaction covers all its retries (API 610 and
// later), so a hot key used to fail a request after about 5 s of
// conflicts. The loops now go on in a fresh transaction when OnError
// refuses because the transaction timed out (after a backoff of 20 ms
// doubling up to 1 s, with jitter), until the retry budget is spent:
// RetryDeadline is the context's WithRetryDeadline (the server sets one
// per request), else now + DB.RetryBudget() (SetRetryBudget, default
// DefaultRetryBudget = 10 s, flag -fdb-retry-budget), never after the
// context's deadline. Then the loop returns a *RetryError wrapping the
// last FDB error (Conflict tells a lost race); the server answers it 503
// ServiceUnavailable (server.RetryExhausted). Other errors refused by
// OnError (transaction_too_large...) end the loop at once.
//
// Measured on the dev container (3 FDB processes, 6 CPUs), no error in
// any run: TestContention (read-increment-write of one key) 96 writers x
// 25, p50 1 ms, p99 1.3 s, max 2.4 s; 256 writers x 40, p99 2.4 s with the
// 250 ms cap (4.7 s with FDB's 1 s cap, where 97 of the 10,240 increments
// needed a fresh transaction: each was an error before).
// server.TestHotKeyContention (UpdateItem ADD over HTTP, one item, a GSI
// and a stream): 32 clients x 20, p99 0.67 s; 128 clients x 20, p99
// 1.3 s, max 2.8 s, 700 updates/s.
//
// # commit_unknown_result (decision D11)
//
// FDB may answer commit_unknown_result (1021) or cluster_version_changed
// (1039): the commit may or may not have happened (MaybeCommitted). So
// does any other failure of the commit itself but a conflict (1020): a
// transaction_timed_out (1031) or a cancellation while committing. Run
// retries anyway, which is correct only for idempotent work.
// RunIdempotent(ctx, db, Marker{Key, Encode, Decode}, fn) is for the rest:
//
//   - Key is unique per request (a request ID chosen once, before the loop,
//     e.g. keys.MarkerKey(tablePrefix, requestID));
//   - every attempt adds a read conflict on Key and, when fn succeeds,
//     writes Key = MarkerValue(now, Encode(result)) in the same transaction;
//   - after a maybe-committed error, the next attempt first reads Key with a
//     normal read, also when it runs in a fresh transaction (after a
//     timeout). If it is there, the first attempt committed: Decode of
//     the stored payload is returned and fn does not run again. If not, fn
//     runs again; should the first attempt still commit later, one of the
//     two conflicts on Key, so the operation is applied at most once.
//
// The payload is the response to return (ReturnValues, ConsumedCapacity),
// not a re-read of the item: another writer may have changed it since.
// MarkerTime gives the stored time for the marker GC: the writer's clock,
// compared with the GC's (engine.MarkerTTL, txn.TokenTTL), so a marker is
// safe only while the processes' clocks differ by less than its TTL minus
// the longest retry loop.
//
// Reset(tr) lets fn start its attempt over in the same transaction (FDB's
// reset, then the loop's options again): everything the attempt did is
// dropped, the marker's read conflict included, so fn reads the marker
// again (ReadMarker) before relying on it. package txn uses it to commit a
// failure record without the writes applied before the failure.
//
// A transaction cancelled by the context while committing is also of
// unknown outcome; that case is reported as an error to the client, as
// DynamoDB does for a timed out request. So is a spent retry budget
// (*RetryError) after a maybe-committed attempt: RetryError.MaybeCommitted
// tells it apart from a budget spent on conflicts only (no attempt
// committed, none can).
//
// # Observation
//
// DB.Stats() holds atomic counters of every loop (transactions, attempts,
// retries, fresh transactions, conflicts, unknown results, timeouts,
// marker hits, spent budgets, failures, commits, commit errors, total
// commit time); Stats.Snapshot copies them for an exporter.
// DB.SetObserver(o) installs an Observer called inline with an Event per
// commit (Duration, Err), retry (Code), fresh transaction and loop end
// (Duration, Attempts, Transactions, Err), with the loop's context (the
// request's): enough for latency histograms and trace events.
//
// An EventCommit also carries Bytes, the transaction's approximate size
// (get_approximate_size, read only when an observer is set). There is one
// observer per DB: package obs installs one that feeds both metrics and
// traces.
//
//	db.SetObserver(fdbx.ObserverFunc(func(ctx context.Context, ev fdbx.Event) {
//		if ev.Kind == fdbx.EventCommit {
//			commitLatency.Observe(ev.Duration.Seconds())
//		}
//	}))
//
// # Metadata version
//
// MetadataVersionKey (\xff/metadataVersion) works on 7.4.8 as documented:
// it is changed only with BumpMetadataVersion (SetVersionstampedValue; a
// plain Set fails with 2000), reading it after bumping it in the same
// transaction fails with 1036, and a non-snapshot read of it conflicts with
// any concurrent bump anywhere in the cluster. MetadataVersion reads it
// with a snapshot read; the catalog uses it as a cheap "something may have
// changed" signal and adds a read conflict on the table's own descriptor.
//
// # Versionstamps
//
// A tuple versionstamp is 12 bytes: 10 set at commit plus a 2-byte user
// version (decision D8). keys.StreamKey builds a key with a placeholder and
// its offset; SetVersionstampedKey(tr, key, offset, value) writes it.
// IncompleteVersionstamp and CompleteVersionstamp build the 12 bytes.
//
// # Counters
//
// AddInt64 and DecodeInt64 implement conflict-free counters with the atomic
// add mutation (little-endian int64).
//
// # Fault injection
//
// DB.SetFaults(&Faults{}) (tests only) hooks the commits of that DB:
// ConflictNext(n) fails the next n commits with not_committed before
// sending them; UnknownNext(n) lets the next n commits really happen and
// then reports commit_unknown_result; TimeoutAfterCommitNext(n) does the
// same with transaction_timed_out (the loop goes on in a fresh
// transaction); RestartNext(n) makes the next n retryable errors start a
// fresh transaction instead of OnError. The counters (Commits,
// InjectedConflicts, InjectedUnknown, InjectedTimeouts, InjectedRestarts,
// MarkerHits) let tests assert what happened.
package fdbx
