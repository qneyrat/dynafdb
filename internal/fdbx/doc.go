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
// OnError (backoff) and fn runs again: fn must rebuild all of its state on
// each call and must not have effects outside the transaction. fn may use
// MustGet; a panicked fdb.Error is recovered as an error. A non-FDB error
// returned by fn aborts without committing (validation errors,
// ConditionalCheckFailedException...). The context cancels the transaction.
//
// Read(ctx, db, fn) is the same loop without commit, for read-only work
// (use tr.Snapshot() for snapshot reads, e.g. Scan pages).
//
// # commit_unknown_result (decision D11)
//
// FDB may answer commit_unknown_result (1021) or cluster_version_changed
// (1039): the commit may or may not have happened (MaybeCommitted). Run
// retries anyway, which is correct only for idempotent work.
// RunIdempotent(ctx, db, Marker{Key, Encode, Decode}, fn) is for the rest:
//
//   - Key is unique per request (a request ID chosen once, before the loop,
//     e.g. keys.MarkerKey(tablePrefix, requestID));
//   - every attempt adds a read conflict on Key and, when fn succeeds,
//     writes Key = MarkerValue(now, Encode(result)) in the same transaction;
//   - after a maybe-committed error, the next attempt first reads Key with a
//     normal read. If it is there, the first attempt committed: Decode of
//     the stored payload is returned and fn does not run again. If not, fn
//     runs again; should the first attempt still commit later, one of the
//     two conflicts on Key, so the operation is applied at most once.
//
// The payload is the response to return (ReturnValues, ConsumedCapacity),
// not a re-read of the item: another writer may have changed it since.
// MarkerTime gives the stored time for the marker GC.
//
// A transaction cancelled by the context or by its timeout while committing
// is also of unknown outcome; that case is reported as an error to the
// client, as DynamoDB does for a timed out request.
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
// then reports commit_unknown_result. The counters (Commits,
// InjectedConflicts, InjectedUnknown, MarkerHits) let tests assert what
// happened.
package fdbx
