// Package migrate moves a table from one cell to another while it serves
// (P6, decision D19), behind a placement.Router: the copy runs while the
// source serves, the source is then fenced for a short window during
// which requests wait in the router, and the table reappears in the
// target with the same name, TableId, ARNs, stream and data. Nothing here
// runs without -cells: the single-cell mode is unchanged.
//
// # Wiring
//
//	m, _ := migrate.New(ctx, migrate.Config{Router: router, Cells: cells})
//	m.Register()     // job handlers in every cell's registry, before the runners
//	go m.Run(ctx)    // the supervisor (worker role)
//	m.Request(ctx, "orders", "b")  // or dynafdbctl tables migrate orders b
//
// cmd/dynafdb does this with -cells (flags_migrate.go); dynafdbctl tables
// migrate|status|abort only writes the move's record (Control).
//
// # Records and guards
//
// A move is a Record in the global directory's "migrate" directory (one
// per table name: the last move). It carries the requests (REQUESTED,
// AbortRequested), the plan (epochs, jobs, round bounds), the progress and
// the measures, and a lease: one supervisor at a time drives a move (any
// process serving the cells in the worker role; another takes over when
// the lease expires; the driving supervisor renews it every third of
// it). Correctness never depends on that lease: each cell
// checks its own guard in the transaction that changes it.
//
//   - Source: the descriptor carries Ext["migrate"] = {ID, To} from the
//     start; the fence requires it, an abort removes it, so a fence
//     committed late by a supervisor that lost its lease does nothing.
//   - Target: an Inbound record ('in', tableID) of the cell's "migrate"
//     directory: COPYING (copy and catch-up jobs write), DRAINING (only
//     the holder of its token writes), PUBLISHED (no way back), ABORTED.
//     Every write of the move into the target checks it in its own
//     transaction.
//
// # Steps
//
//  1. REQUESTED → COPYING. Checks (refusals below), then one source
//     transaction turns the table's journal on (package backup: TapTx,
//     new images only, Ext.Moves, a hold the maintenance job respects,
//     the PITR history pinned: no compaction, no drop while fenced)
//     and marks the descriptor; one target transaction allocates the
//     table's prefix (same table ID: tables/<id>) and stream records
//     directory, writes the Inbound record with the hidden descriptor
//     (the source's at the target prefix, without stream, journal and
//     placement state) and queues KindCopy in the target's queue.
//  2. KindCopy: one task per segment of the item space, a fuzzy copy
//     (snapshot reads of the source, each range at its own version), each
//     item written through engine.Apply (backup.PutItemsTx), so the
//     mutation hooks build the LSI, GSI and TTL entries and the item
//     counters. A step and its progress commit together in the target
//     with the task's lease: a dead worker's task resumes after its last
//     step (TestCrashResume).
//  3. CATCHUP: rounds of KindCatchup (one task per journal shard) replay
//     the journal from the previous round's end to the source's read
//     version at the round's start, oldest first, per key the newest
//     image (backup.ApplyChangesTx: idempotent). Records before the tap
//     are not needed: the copy read every range after it. A round that
//     replayed at most LagRecords records, or the MaxRounds-th, ends the
//     rounds. Stream records written so far are copied between rounds.
//  4. FENCING, in one supervisor step: the drain token is taken in the
//     Inbound; the directory entry goes MOVING (its read version is the
//     new epoch); one source transaction takes the descriptor out of
//     ('t', name) and bumps the catalog version (catalog.FenceTx: every
//     data plane transaction reads the descriptor with a read conflict,
//     so a write either committed before the fence, hence is in the
//     journal, or conflicts and then finds no table), tombstones the
//     binding (placement.Binder.TombstoneTx), and writes the Outbound
//     record with the descriptor and the fence's versionstamp. Then the
//     journal is drained up to the fence (16 shards at once), the
//     remaining stream records, the stream boundaries and the
//     ClientRequestToken records are copied, and one target transaction
//     publishes: binding under the new epoch, descriptor under its name
//     (catalog.PublishTx, the create guard stamping the epoch), stream
//     state moved (streams.MoveInTx), PITR enabled again, Inbound
//     PUBLISHED. FoundationDB 7.4.8 has no usable range lock (fdbcli has
//     only the database-wide lock; the C API options none): the fence is
//     this logical one.
//  5. PUBLISHED → DONE: the directory names the target with the new
//     epoch, the source's Outbound becomes MOVED and its journal hold is
//     released. KindCleanup (every CleanupEvery in each cell) removes the
//     source's prefix, counters, stream records, journal and PITR history
//     CleanupGrace after the move: until then a request that got
//     commit_unknown_result in the source still finds its idempotency
//     marker there (TestUnknownResultAcrossMove).
//
// During the window between the fence and the publish the table is in no
// cell's catalog: the router (placement) sees ResourceNotFoundException
// from the source, the entry MOVING, tries the target, and waits with
// backoff within the request's retry budget (routeOne, batches,
// transactions, stream reads), then replays the request in the target.
// Clients see a slower request, not an error (TestMoveUnderLoad: no error
// over thousands of writes; a supervisor dying inside the window extends
// it to the lease, and requests past the retry budget get 503).
//
// Only a request that ran nothing in the source is replayed: the engine
// answers ResourceNotFoundException only then. A BatchWriteItem larger
// than one transaction (several groups of engine/batch.go) that meets the
// fence keeps the groups committed in the source before it, counted as
// processed; the group that finds no table and those not run yet come
// back in UnprocessedItems, which the client resends to the target. A
// group whose outcome cannot be settled (an attempt may have committed)
// answers an error (a 503 or a 500), never ResourceNotFoundException.
// Nothing committed is applied again in the target
// (TestMoveBatchesUnderLoad: a batch held between its groups across the
// fence, several writers on shared keys).
//
// # What follows the table
//
//   - Items, through the engine: LSI, GSI and TTL entries rebuilt,
//     ItemCount and TableSizeBytes counted in the target.
//   - The descriptor as it was at the fence: key schema, indexes,
//     throughput or on-demand settings, TTL, tags, deletion protection,
//     table class, SSE setting, stream specification, creation time,
//     TableId (hence every ARN). Its Version keeps increasing.
//   - Streams (streams/migrate.go): every stored record and boundary is
//     copied (keys and sequence numbers unchanged), the generation open
//     at the fence is closed there with the fence's versionstamp, a child
//     generation (same shard count, shard j's parent is j) takes the new
//     records. The target's commit versions are unrelated to the source's:
//     each generation has an offset (Gen.SeqOffset) added to its
//     sequence numbers, chosen so that the child's start exceeds the
//     parent's end, and inherited by the children of a later split;
//     sequence numbers grow along the lineage across any number of moves
//     and splits (TestRoundTrip, streams'
//     TestReviewSplitAfterMoveKeepsLineageOrder; the exceptions, for
//     state written by an older binary, are in streams/doc.go).
//     Iterators issued by the source stay valid: the target accepts the
//     source's signing key.
//   - ClientRequestToken records younger than 10 minutes of transactions
//     that wrote to the table (txn/migrate.go), copied after the fence: a
//     repeated TransactWriteItems is answered as the first time, a token
//     reused for another request is IdempotentParameterMismatch
//     (TestMoveBasic).
//   - Point-in-time recovery: enabled again in the target with the same
//     period; its history restarts there (EarliestRestorableDateTime is
//     the end of the target's base copy). The source's history is dropped
//     with the cleanup. The journals' versionstamps are those of two
//     clusters: one cut cannot span both (decision D19).
//   - On-demand backups stay in the source cell, listed, described,
//     deleted and restored there (the router's fallbacks and the Fixed
//     policy of restores): an image does not depend on the table's prefix
//     (TestMoveBasic restores one after the move).
//
// Not carried: the throttling buckets (in each pod's memory) start afresh
// in the target with one second of credit; the stream split counters;
// the D11 markers of requests without token (only the retries of one
// request in its own cell read them).
//
// # Refusals
//
// A move is refused (FAILED, nothing changed) when the table is not
// ACTIVE (CREATING: a restore or an import in progress; UPDATING;
// DELETING), an index is CREATING, DELETING or backfilling, TTL is
// ENABLING or DISABLING, the table is a global table replica, its stream
// records predate records directories, an on-demand backup of it is
// being created, a point-in-time restore or an export reads its history
// (a pinned cut) or a compaction runs, another move of it is in
// progress, or it is already in the target cell. The fence checks again
// (and fails the move, rolled back) if any of these appeared, or if the
// keys, indexes or TTL attribute changed meanwhile. Messages: the Msg*
// constants (ours: DynamoDB has no cells).
//
// # Abort and failures
//
// Abort (Control.Abort, dynafdbctl tables abort) rolls back at any step
// before the target publishes: the Inbound goes ABORTED (stopping the
// jobs and any drainer), the source is unfenced in one transaction if it
// was (descriptor back under a new epoch, binding live again), its
// journal hold released and its mark removed, the directory BOUND to the
// source again, the target's copy removed. After the publish an abort is
// refused and the move ends DONE with that in Error. A refused or failed
// move (job failure, schema change, table deleted) takes the same path
// and ends FAILED. TestAbortAtEveryStep aborts at every hook point under
// load.
//
// A table moved back into a cell it left reclaims its remnant there at
// once when it is older than ReclaimAfter (twice the retry budget), and
// waits for it otherwise (the move stays REQUESTED until then).
//
// # Known gaps
//
//   - During the fence window ListTables leaves the table out, and a
//     BatchExecuteStatement statement on it is answered
//     ResourceNotFoundException (the router waits for single-table
//     requests, batches, transactions and stream reads only).
//   - MaxRounds fences whatever the lag: for a table written faster than
//     the rounds replay, the window grows with the last round's lag
//     (no ceiling, no refusal yet).
//   - A MOVING directory entry left by a supervisor that died after an
//     abort is harmless (the source serves; the router tries it first)
//     and is repaired by the next move of the table.
//   - The window grows with the journal written during the last round,
//     with the stream records written then and with the cell's tokens of
//     the last 10 minutes (all scanned, those of the table copied).
//   - Moving one table of a co-location group puts its multi-table
//     transactions across two cells: refused by D16.
//   - The copy runs at the speed of the target's runner (its concurrency):
//     with both cells on one cluster it slows the table's requests (below);
//     there is no rate limit yet. A one-process target cluster with
//     --memory 2GiB died of Out of memory receiving 1 GB at that speed.
//
// # Measures (22/12/2026, dev container, FDB 7.4.8)
//
//   - Fence window (fence to publish), 20 moves under 8 writers between
//     the shared cluster and a one-process cluster: p50 66 ms, p99 87 ms,
//     max 141 ms; the slowest client request of each move p50 94 ms, p99
//     105 ms; no client error (TestMeasureFence).
//   - 1 GB (262 144 items of 4 KB) between two roots of the shared
//     cluster: copy 48 MB/s, 22.6 s from request to DONE, fence 17 ms;
//     requests on the table (200/s) p50 4.2 ms before, 38.7 ms during the
//     copy (p99 103 and 171 ms). 1 GB from a one-process cluster to the
//     shared one: 44.6 MB/s, 25.2 s, fence 255 ms, p50 4.0 ms before and
//     during the copy. 256 MB between two one-process clusters: 119 MB/s,
//     2.3 s (TestMeasure1GB).
package migrate
