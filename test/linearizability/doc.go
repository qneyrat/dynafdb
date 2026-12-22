// Package linearizability checks that dynafdb's item operations are
// linearizable (plan §7, exit criterion of P2: no violation on 10 000
// histories with injected faults).
//
// checker.go is a generic Wing & Gong search with Lowe's memoization, as
// in Porcupine (no dependency): Check(ops, init) for any comparable state,
// operations given as transitions with their call and return times; an
// operation whose outcome is unknown returns at Unknown (it may take
// effect at any point after its call, or never). model.go is the model of
// a history: K = 3 items, each a number V and a GSI group G, and the
// transitions of GetItem (strongly consistent), TransactGetItems of the
// three items, Query of a GSI partition (projection ALL: the GSI is
// maintained in the item's transaction, decision D6, so it is read here as
// strongly consistent), PutItem, a conditional UpdateItem (V = old),
// UpdateItem ADD (not idempotent), TransactWriteItems of two Puts with a
// ConditionCheck on the third item, and TransactWriteItems moving an
// amount between two items (ADD with a condition on the source, half the
// time with a ClientRequestToken), and BatchWriteItem of one to three
// items. A BatchWriteItem is not atomic: each of its requests is its own
// transition (BatchPut). A request processed by a successful call took
// effect within the call; a request returned in UnprocessedItems must not
// have taken effect (it gets no transition, so a read of its value, which
// no other operation writes, is a violation); every request of a call
// that failed may or may not have taken effect. Every Put, CAS, TxPut and
// batch put writes values of its own (a block of K per operation; ADD and
// moves write derived values), so a value read names the request that
// wrote it. One call in eight puts
// six fillers of 350 KB (outside the model, deleted after the history)
// after its first item, so that its items are written by two group
// transactions (the engine's groups hold 2 MiB of items;
// TestBatchFillersSpanGroups checks it). TestCheckerControls (pure, runs
// on the host) feeds the checker the anomalies it must reject: stale and
// backward reads, a double CAS, a torn transaction, a transaction applied
// despite its condition, a stale GSI read, an ADD applied twice, a move
// that loses its amount, an unprocessed batch request that was applied, a
// processed one that was lost.
//
// TestLinearizableHistories (FoundationDB, in the dev container) runs
// LIN_HISTORIES (default 300) histories, LIN_PARALLEL (16) at a time, each
// of LIN_CLIENTS (3) clients × LIN_OPS (6) operations released together on
// three fresh items of one table with a GSI, through the engine and
// package txn as the server uses them (engine with index.Hook). Faults are
// injected through fdbx.Faults on 13 % of the operations (LIN_FAULTS
// restricts them: unknown, conflict, timeout, restart, budget): a real
// commit reported as commit_unknown_result, a conflict, a real commit
// reported as transaction_timed_out, a fresh transaction instead of
// OnError, and on 5 % of the writes a spent retry budget, which turns an
// injected fault into an unknown outcome seen by the client
// (*fdbx.RetryError); one BatchWriteItem in four also gets both, a real
// commit reported as commit_unknown_result and a spent budget (the
// parallel histories share the faults: it hits that call's group only
// some of the time). A condition that fails is an observation (the item
// did not match); a TransactionConflict cancellation is a write that did
// not happen and leaves the history. Every history is checked; the first
// one that is not linearizable is dumped with its seed (LIN_SEED replays
// the random choices, not the interleaving). TestCheckerCatchesTornWrites
// is the negative control on real data: the two Puts of the transaction
// are written one after the other, and the checker must find violations.
//
//	container exec -i -w /src -e LIN_HISTORIES=10000 -e GOCACHE=/cache/go-build \
//	  -e GOMODCACHE=/cache/go-mod dynafdb-dev go test -race -run 'TestLinearizable|TestChecker' ./test/linearizability/
//
// What it found: an unconditional PutItem or DeleteItem (and the groups of
// BatchWriteItem) ran without an idempotency marker, so after
// commit_unknown_result its replay could land after another client's
// write and undo it (an acknowledged write lost; 2 histories out of 55 at
// the first run). Since decision D20 every write has a marker. With
// BatchWriteItem in the mix, a group that committed, then saw
// commit_unknown_result with its retry budget spent, was returned in
// UnprocessedItems (review finding C6): against that engine (the
// batch.go of commit 88fe40c put back with go test -overlay) the test
// fails within the first 20 histories (5 runs: 4 to 20; 61 to 147 without
// the targeted BatchWriteItem faults), a value written by an
// "unprocessed" request being read (measured during the review). With the
// fix (a group that may have committed is settled by its marker, else the
// whole call fails; internal/engine/batch.go), with -race: 10 000
// histories, 0 violations, 16 242 BatchWriteItem calls (2 087 over two
// groups, 4 082 with the targeted faults, 166 failed, 3 477 requests
// unprocessed), 89 s.
//
// TestMarkerCost (LIN_MEASURE=1) measures blind PutItem throughput,
// ReturnValues NONE against ALL_OLD (a marker holding the old item).
package linearizability
