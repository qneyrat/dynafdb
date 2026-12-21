// Package ttl implements DynamoDB's time to live (plan §4.8):
// UpdateTimeToLive and DescribeTimeToLive, the TTL index maintained in
// every item write, and the background jobs that index existing items and
// delete expired ones.
//
// # Wiring
//
//	svc, _ := ttl.New(ctx, eng, ttl.Config{SweepEvery: time.Minute})
//	eng.AddHook(svc.Hook())                       // after indexes, before streams
//	reg.Register(ttl.KindBackfill, svc.BackfillHandler())
//	reg.Register(ttl.KindSweep, svc.SweepHandler())
//	reg.Schedule(svc.SweepSchedule())
//
// server/ttl.go does this (server.Config.TTLSweepEvery, flag
// -ttl-sweep-every of cmd/dynafdb). UpdateTimeToLive enqueues its
// backfill through Catalog.Jobs.
//
// # State
//
// catalog.Table.TTL holds the attribute name and whether TTL is on (the
// hook reads only that, on the hot path). Table.Ext["ttl"] (State) holds
// the status (ENABLING or ENABLED) and a generation incremented on every
// enabling. DescribeTimeToLive answers DISABLED without AttributeName, or
// the status with it.
//
// # Index
//
// keys.TTLKey: ('x', bucket, expiry, pk, [sk]) -> empty, bucket =
// h32(pk) % 64. Only a Number attribute counts (Expiry: integer part of a
// non-negative number below 2^64; other types, negative numbers, numbers
// beyond 2^64 never expire). Hook clears the entry of the old expiry and
// sets the entry of the new one with blind writes, in the item's
// transaction, while TTL is enabled; a date more than MaxAge (five years)
// in the past gets no entry, as DynamoDB never deletes those items.
//
// # Enabling and disabling
//
// Enabling (one transaction, with an idempotency marker so that a replay
// after commit_unknown_result does not answer "TimeToLive is already
// enabled") turns TTL on and indexes the existing items with normal reads:
// up to Config.InlineItems items (1 MB), TTL is ENABLED at once, as
// DynamoDB Local answers; beyond, it is ENABLING and a KindBackfill job
// (16 segments of the item space, Config.BackfillBatch items per step,
// normal reads so a concurrent write makes the step retry) indexes the
// rest; the transaction that ends its last task sets ENABLED. Each step
// re-reads the descriptor and stops when the table, or the enabling
// (generation), changed. Writes are indexed by the hook from the enabling
// commit on, so nothing is missed in between.
//
// Disabling clears the whole TTL index with one ClearRange in the same
// transaction: the status goes straight to DISABLED (DISABLING is never
// observed). A change while ENABLING is refused with MsgInProgress (the
// real service's message for changes too close together, not verified;
// DynamoDB Local is always ENABLED at once).
//
// Validation follows DynamoDB Local's order and messages
// (testdata/oracle_ttl.json, 51 requests, replayed by oracle_test.go):
// TableName null ("Value null at 'tableName'..."), invalid name, missing
// table, TimeToLiveSpecification null, AttributeName or Enabled null; then
// for a disable: "already disabled", "different AttributeName"; for an
// enable: name length 1..255 UTF-8 bytes, then "different AttributeName"
// or "already enabled". Not reproduced: DynamoDB Local's coercion of
// mistyped members ("Enabled": "true", "AttributeName": 5).
//
// # Sweep
//
// KindSweep is scheduled every Config.SweepEvery (default one minute) with
// one task per bucket: the job framework spreads the 64 tasks over the
// workers (Runner.Concurrency each), so the number of buckets swept in
// parallel grows with the number of workers. A task walks the tables in
// name order, skipping those without TTL, and for its bucket:
//
//  1. reads the entries with expiry <= now (snapshot read), at most
//     Config.Batch per step;
//  2. reads the items again in the step's transaction (normal reads, all
//     issued at once) through engine.Check, so a concurrent write makes
//     the step retry;
//  3. deletes an item only if its TTL attribute still holds the entry's
//     expiry, in the past and less than MaxAge ago, with engine.Apply
//     under Origin{Op: "TTL", Service: true}: statistics, secondary
//     indexes, the TTL entry and the stream record are handled by the
//     hooks like any delete; an entry that does not match its item is
//     cleared instead.
//
// A step stops after Config.MaxBytes of deleted items (stream records
// carry the old image). Its work and its progress commit together (jobs
// package), so a step is applied once; replayed after
// commit_unknown_result it finds the items gone. A sweep job enqueued while
// an older one still runs a bucket takes it over: ('sweep', bucket) in the
// cell's "ttl" directory holds the owning job ID, read in every step, and
// the older task ends at its next step.
//
// Expired items stay readable (GetItem, Query, Scan) until the sweep
// deletes them, as in DynamoDB.
//
// Backlog(tr, table, now) returns the expiry of the oldest entry due (one
// limit-1 snapshot read per bucket, issued at once): now minus it is how
// far the sweep is behind (metric dynafdb_ttl_backlog_seconds).
//
// # Operator action (admin.go)
//
// Service.Reset unblocks a table stuck in ENABLING (backfill FAILED,
// aborted or lost) in one descriptor change: either the enabling starts
// over (generation incremented, new KindBackfill job in the same
// transaction, older backfills stop at their next step), or, with
// disable, TTL is turned off as UpdateTimeToLive would (TTL index
// cleared, DISABLED) while the generation is kept, so a stale backfill
// cannot mark a later enabling ENABLED. Unfinished older backfill jobs
// are marked ABORTED. dynafdbctl ttl reset [-disable].
//
// # Contract with the streams hook
//
// A TTL deletion is a Mutation with Kind engine.WriteDelete, Old set, New
// nil and Tx.Origin.Service true (Op "TTL"): its REMOVE record must carry
// userIdentity {"type": "Service", "principalId": "dynamodb.amazonaws.com"}.
//
// # Tests
//
// FDB tests (scripts/dgo test ./internal/ttl/): the oracle replay, the
// hook (types, updates, deletes, disable, re-enable on another attribute),
// backfill (ENABLING, change refused, writes during the backfill, stale
// backfill after disable/enable), sweep (only expired items, still visible
// before, stale entries, five-year rule, tables without TTL untouched,
// table dropped, service origin on the delete mutations, exact
// ItemCount), bucket takeover, injected commit_unknown_result, and two
// runners sharing one sweep job.
package ttl
