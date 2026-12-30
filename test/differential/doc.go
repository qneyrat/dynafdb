// Package differential sends the same random sequences of DynamoDB
// operations to DynamoDB Local (the oracle) and to dynafdb, and compares
// the normalized answers (plan §7, "Différentiel").
//
// # Running
//
// The tests run in the dev container (they start dynafdb in-process on a
// private FoundationDB root, with a worker for GSI backfills and the TTL
// sweep) and reach DynamoDB Local on the host at http://192.168.64.1:8001
// (DYNAFDB_ORACLE overrides it). The tests that need it skip, with the
// reason, when it does not answer; DYNAFDB_REQUIRE_ORACLE=1 makes them
// fail instead (for a run whose point is the comparison).
// scripts/dgo does not forward environment variables, so pass them with
// container exec -e, for example:
//
//	container exec -i -w /src -e DIFF_OPS=20000 -e DIFF_REPORT=/src/tmp/diff.json \
//	    -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod -e GOFLAGS=-buildvcs=false \
//	    dynafdb-dev go test -run TestDifferential -v -timeout 60m ./test/differential/
//
// Variables: DIFF_OPS (default 600), DIFF_SEED (base seed, default 1),
// DIFF_EPISODE (ops per episode, 100), DIFF_PAR (episodes at once, 4),
// DIFF_MIN (divergence classes to minimize, 12), DIFF_BUDGET (replays per
// minimization, 40), DIFF_MIN_SECONDS (time for minimization, 300),
// DIFF_REPORT (JSON report file), DIFF_SHARDS (stream shards on our side,
// 1), DIFF_LOAD_SECONDS (TestLoadGSI, 6).
// TestDumpEpisode (DIFF_DUMP, DIFF_DUMP_SEED) writes the ops of one
// episode, to replay a report by hand.
//
// # Generator (gen.go)
//
// An episode (seed = DIFF_SEED + i) creates two tables with random key
// schemas (S, N, B; with or without sort key), LSIs and GSIs of every
// projection type, provisioned or on-demand, with or without a stream,
// sometimes TTL, then runs random operations over a tiny key space so
// that items collide: PutItem, UpdateItem (SET, REMOVE, ADD, DELETE,
// list_append, if_not_exists, nested paths, key attributes), DeleteItem,
// GetItem, all with conditions, ReturnValues, ReturnValuesOnConditionCheck
// Failure and ReturnConsumedCapacity; Query (table, LSI, GSI; every key
// condition; filters, projections, Select, ScanIndexForward, Limit,
// ConsistentRead) and Scan (parallel segments) paginated to the end;
// BatchWriteItem and BatchGetItem (until no unprocessed keys);
// TransactWriteItems (Put, Update, Delete, ConditionCheck, tokens replayed
// or reused with another request) and TransactGetItems; UpdateTable
// (stream on and off, online GSI creation and deletion, waited for);
// UpdateTimeToLive, DescribeTimeToLive, an expired item waited for until
// the TTL deletes it; DeleteTable and re-creation; requests DynamoDB
// rejects (syntax, placeholders, reserved words, enums, missing tables);
// the stream of each table read from TRIM_HORIZON. Index key attributes
// are sometimes missing, empty or of the wrong type, items are sometimes
// large (several chunks) or over 400 KB.
//
// The generator keeps a model of the schemas only; it never reads an
// answer. Ops that depend on answers are composite (op.go): each side
// follows its own cursors. Ops are JSON templates whose table names and
// tokens are placeholders, so a replay runs on fresh tables.
//
// # Comparison (normalize.go, known.go)
//
// Answers are normalized: volatile fields (dates, ARNs, IDs, sequence
// numbers, iterators) removed, numbers compared as numbers, sets and lists
// without meaningful order sorted (SS/NS/BS, AttributeDefinitions,
// ConsumedCapacity per table, index lists), Scan and BatchGetItem results
// compared as multisets, index Query results with ties on the index key
// unordered, stream records compared per item key (the only order
// DynamoDB guarantees), Scan capacity as a total. Errors compare the
// status class, the short __type and the message.
//
// Every remaining difference is either explained by a rule of known.go
// (each names the deliberate difference or DynamoDB Local artefact, and
// the package documenting it) or reported as unexplained: the test fails.
// When DynamoDB Local fails on its own (500, a table or an index it lost:
// it is shared with other agents), the episode is aborted and counted.
//
// # Minimization (minimize.go)
//
// For each unexplained class (signature: operation, path with list
// indexes generalized, error types), ddmin replays subsequences of the
// episode (CreateTable kept) on fresh tables until a small sequence still
// shows it, within DIFF_BUDGET replays.
//
// # Load test (load_test.go)
//
// TestLoadGSI runs 16 clients for DIFF_LOAD_SECONDS on one table with an
// LSI, two GSIs, a stream and TTL (Put, Update, Delete, BatchWrite,
// TransactWrite on 36 keys, some items already expired, some in two
// chunks), creates a third GSI during the load, then checks at the key
// level that every LSI, GSI and TTL entry is exactly what the items call
// for (no missing, no dangling entry), that the last stream record of each
// key is the item's final state, that ItemCount is exact, that deleting
// every item leaves no index or TTL entry, that DeleteTable leaves no key
// under the table prefix, and that the goroutine count returns to its
// baseline.
//
// # DynamoDB Local behaviours found with this harness (2026-12-21)
//
//   - It never deletes expired items of a table that has a secondary
//     index (LSI or GSI); the generator only expires items in tables
//     without index.
//   - Once TTL has been enabled on another attribute, it may still delete
//     items by the first one (seed 70088, after a few minutes of run); the
//     episode is aborted.
//   - Under load it sometimes loses a table or an index, answers 500, or
//     leaves an index CREATING or DELETING for more than a minute.
//   - It shows the stream of a deleted table on a recreated table of the
//     same name.
//   - TransactWriteItems capacity: with several actions on a table, Local
//     often charges equal amounts, or new items, once (not by value alone:
//     two replaced items are both charged); a Delete of a missing item
//     costs 1 unit. We charge 2 units per item, and the indexes once, as the
//     real service does; Local doubles the units of the indexes too.
//   - TransactWriteItems with two actions on one item: a failing
//     ConditionCheck cancels the request (with the Put's item as the old
//     item) instead of the documented ValidationException.
package differential
