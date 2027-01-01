// Package engine executes DynamoDB item operations on FoundationDB: the
// write path (plan §4.3) and the read path (§4.4) of single items, and the
// building blocks Query, Scan, batches and transactions reuse.
//
// # Storage
//
// An item is stored under keys.ItemKey(T, ks, key, chunk): its encoding
// (types.EncodeItem) is cut into keys.ChunkSize pieces, so items up to
// 400 KB fit (an FDB value holds 100 000 bytes). ReadItem reads one item
// with a single range read of keys.ItemRange (never PrefixRange: see
// package keys). Writing an item clears its whole range then sets its
// chunks, so a shrinking item leaves nothing behind. ReadItems issues the
// reads of several items before waiting for any (BatchGetItem, GSI
// pointers).
//
// ScanItems reads a raw key range of the item space (from
// keys.PartitionRange, keys.SortKeyRange, keys.SegmentRange...) forward or
// backward, reassembles chunked items, and stops on an item count, a byte
// budget (DynamoDB's 1 MB page, counted before filters) or the callback,
// never inside an item; ScanResult gives the range to resume from. It is
// the table half of Query and Scan. ScanIndex is the index half: same
// options and result, over the entries of an LSI or a GSI (decoded with
// keys.DecodeLSIKey, keys.DecodeGSIKey), with the base items fetched in the
// same transaction by parallel reads (decision D6: entries are pointers;
// the caller applies the projection).
//
// # Write path in three phases
//
// Every item write goes through the same functions, so TransactWriteItems
// can run up to 100 of them in one FDB transaction:
//
//  1. Prepare (PreparePut, PrepareUpdate, PrepareDelete): pure
//     validation against a table descriptor, in DynamoDB's order
//     (ReturnValues, ReturnValuesOnConditionCheckFailure, item or key,
//     size, legacy/expression mixing, placeholders, expressions, unused
//     placeholders, nested key paths). It returns a *WriteOp and no FDB
//     access happens. A ConditionCheck is a WriteOp of kind WriteCheck
//     with a Cond.
//  2. Check(ctx, tx, op): in the transaction, re-read the table
//     descriptor (a table deleted and recreated under the same name is
//     refused), read the current item with a normal read (conflict on
//     concurrent writers), evaluate the condition and compute the new item
//     (UpdateExpression applied). A false condition is not an error:
//     Checked.Failed is set and the old item is in Checked.Old, so a
//     transaction can build its CancellationReasons.
//  3. Apply(ctx, tx, checked): write or clear the chunks, charge the
//     table's write units (capacity.ReplaceUnits / WriteUnits), call the
//     mutation hooks, compute the ReturnValues attributes. The returned
//     capacity.Consumed is not reported yet: a transaction doubles it
//     (Scale) and adds up several items (capacity.Tally).
//
// Write(ctx, origin, op) chains Check and Apply in its own transaction;
// PutItem, UpdateItem and DeleteItem are Prepare + Write + response.
// A transaction does instead:
//
//	ops := prepare every action (validation errors first, no reads)
//	fdbx.Run(ctx, e.DB, func(tr fdb.Transaction) (R, error) {
//		tx := engine.NewTx(tr, origin, now)      // one per attempt
//		checked := for each op: e.Check(ctx, tx, op)
//		if any checked.Failed: return the cancellation reasons (no commit)
//		for each: e.Apply(ctx, tx, checked)
//	})
//
// with its own idempotency (ClientRequestToken, keys.TokenKey).
//
// # Idempotency (decision D11)
//
// Write always uses fdbx.RunIdempotent, also for the writes that
// WriteOp.Idempotent calls idempotent (an unconditional Put or Delete
// returning nothing): replayed after commit_unknown_result, such a write
// can land after another client's write and undo it (decision D20, found
// by test/linearizability). BatchWriteItem's groups (runGroup) have one
// marker each, kept by the cell (catalog.CellMarkerKey): a group writes
// several tables, and the deletion of one clears what its space holds
// (TestBatchMarkerOutlivesTable). The marker of a single write is
// keys.MarkerKey(T, markerID), markerID = MarkerID(now): "t", the Unix
// milliseconds in 16 hexadecimal digits, "-", a UUID, chosen once per
// Write before the retry loop; it stores the response
// (ConsumedCapacity as JSON, Attributes in the item codec) after
// fdbx.MarkerValue's 8-byte timestamp, in several FDB values when the
// response carries a large item. After commit_unknown_result the
// stored response is returned and the write is not applied twice.
// MarkerGCHandler (job KindMarkerGC, scheduled every MarkerGCEvery by the
// items feature) clears, for the cell then table after table, the time-ordered markers older
// than MarkerTTL (10 min) with one ClearRange, then scans the others
// (UUID IDs of the control plane and TTL, which sort before) a batch per
// step and clears those whose stored time is older.
//
// Marker ages are wall-clock times: the writer's clock (MarkerID, the
// value's timestamp) against the GC's. A marker is only needed while the
// loop that wrote it may still retry: the retry budget
// (fdbx.DefaultRetryBudget, 10 s, -fdb-retry-budget) plus one
// transaction (5 s). So the GC is safe as long as the clocks of any two
// processes of the cell differ by less than MarkerTTL minus that, about
// 9 min 45 s (NTP keeps them within milliseconds); a GC clock further
// ahead, or a retry budget near 10 min, can clear a marker its loop still
// reads after commit_unknown_result, and the write may then be applied
// twice. Markers carry no versionstamp, and the time-ordered IDs are what
// lets one ClearRange drop the expired ones.
//
// # Extension point: mutation hooks
//
// A MutationHook (Engine.AddHook, in feature order: the built-in stats
// hook, then indexes, TTL, streams) is called by Apply, in the write
// transaction, for every item write that changes something (not for a
// DeleteItem of a missing item), with a *Mutation:
//
//	Tx        the attempt: Tx.Tr (fdb.Transaction), Tx.Origin (operation,
//	          request ID, principal, Service for TTL deletions), Tx.Now,
//	          Tx.NextRecordIndex() (the 2-byte versionstamp user version,
//	          unique across all items of the transaction: past
//	          MaxRecords, 65536, Apply fails with ErrTooManyRecords
//	          instead of wrapping), Tx.Scratch()
//	Table     the descriptor read in this transaction (indexes, stream, TTL)
//	Kind      WritePut, WriteUpdate or WriteDelete
//	Key       primary key
//	Old, New  item before and after (nil when absent), with their sizes
//	Consumed  where index units are charged (AddGSI, AddLSI)
//
// Hooks run once per attempt and must have no effect outside Tx.Tr. An
// error aborts the write; a *protocol.Error is sent to the client as is.
// Old and New may be equal (no-op put or update, or an idempotent put or
// delete replayed after commit_unknown_result, which may then also report
// a different ConsumedCapacity): compare them before emitting a stream
// record.
// A hook may also implement ItemValidator to reject the new item before
// any read (PutItem, then again in Check against the descriptor read in
// the transaction when it changed since, e.g. a GSI created meanwhile)
// or right after the update is applied (UpdateItem): secondary index key
// types and sizes (types.IndexKeyTypeError, types.MsgIndexKey*), and
// Prefetcher to start reads of its own in parallel with Check's read of
// the item (prefetch.go; package mrec: the replication stamp), and
// LargeWriteHook to lighten a write that failed with transaction_too_large
// before it runs again (Engine.PrepareLargeWrite, called by package txn;
// package backup: the old images of an on-demand backup).
//
// # Read path
//
// GetItem reads with a snapshot read in a read-only transaction:
// ConsistentRead only changes the capacity charged (FDB always reads the
// latest committed version). PrepareProjection handles
// ProjectionExpression and AttributesToGet for every read operation.
//
// # Query, Scan and batches (query.go, scan.go, batch.go)
//
// Query and Scan validate in DynamoDB Local's order (two different
// pipelines, pinned by testdata/oracle_read.json, which also replays every
// pair of errors), then read one page in a read-only snapshot transaction
// (a new transaction per page, no consistency across pages, as in
// DynamoDB): ScanItems on the table, ScanIndex on an LSI or GSI. A page
// stops after Limit items or once the items read reach PageBytes (1 MB,
// counted before the filter on the index entry sizes for an index; the
// item that crosses it is returned). LastEvaluatedKey is the key of the
// last item read (table key, plus the index key on an index); a page cut
// by 1 MB has one only when a key follows in the range; a page cut by
// Limit has one, except on a table Query when no later key can satisfy the
// key condition: a table without sort key, or a last sort key equal to the
// far inclusive bound in the scan direction (=; <= and the BETWEEN upper
// bound forward; >= and the BETWEEN lower bound in reverse). A start key
// at that bound is refused on the table (checkStartPosition). Rule measured on
// Amazon DynamoDB by the ExtendDB suite
// (tests/python/test_query_start_key_range.py), and DynamoDB Local follows it
// except for =. An index page also stops after 8 MB of base items read
// (indexFetchBytes: KEYS_ONLY entries may point to far more data than one
// transaction should read), with a LastEvaluatedKey. ExclusiveStartKey is checked against the key schema (and, for
// Query, the key condition; for a parallel Scan, the segment) and narrows
// the range. Read capacity is ReadUnits of the summed sizes, rounded once
// (nothing read: 0 for a Scan, one minimum read for a Query): the table, or the index for an index read
// (projected entry sizes), plus per-item fetches charged to the table when
// an LSI read returns attributes it does not project. KeyOp is converted
// to keys.SortOp by an explicit switch (sortOp). Parallel Scan segments
// are keys.SpaceSegmentRange of the hashed space: they do not hold the
// same items as DynamoDB's segments, only the union is comparable.
//
// Key attributes in the expressions of a write (keypaths.go, bindUpdate), in
// the service's order, all before the item is read: the Key, an update of a
// key attribute, a value of another type than an index key's ("Type mismatch
// for Index Key ..."), the nested paths of the condition, then of the
// update. DynamoDB Local evaluates the condition before it refuses an update
// of a key attribute.
// TransactWriteItems turns these errors into cancellation reasons itself.
//
// An UpdateItem that only removes, on an item that does not exist, writes
// nothing (WriteOp.Check): the service creates no item and answers no
// attributes, DynamoDB Local creates one with the key alone.
//
// A GSI with a multi-attribute key (catalog.Index.Multi, multikey.go):
// the key condition is checked by expr.CheckMultiKeyLeaves (legacy
// KeyConditions by the same rules), then values (checkKeyValues): an empty
// value (HASH then RANGE attributes), then the HASH values added up over 2048
// bytes, then the RANGE values over 1024 bytes (a BETWEEN counting its larger
// bound). The range
// read is keys.GSIMultiPrefix of the HASH values and leading RANGE
// equalities, narrowed by the last RANGE condition. LastEvaluatedKey and
// ExclusiveStartKey hold the table key and every index key attribute; a
// parallel Scan checks a start key's segment on the hash of every HASH
// value. testdata/gen_mgsi_oracle.py records 428 requests on DynamoDB Local
// (TestMultiKeyOracle). Differences: DynamoDB Local only size-checks the
// last RANGE condition, we add them up as the real service does (ExtendDB
// suite, tests/python/test_query_key_size.py); entries with equal index
// keys come in table key order (Local: opaque).
//
// Single-attribute key conditions, KeyConditionExpression and KeyConditions
// alike, are checked by expr.CheckKeyLeaves in the service's order; bindQuery
// has the order of everything that comes after.
//
// Index reads are served here only (lookupIndex, checkFilterProjected,
// checkProjected, checkSelect, ScanIndex); package index maintains the
// entries. A missing or DELETING index is "The table does not have the
// specified index"; a CREATING GSI is "Cannot read from backfilling global
// secondary index" (unverified wording: DynamoDB Local answers 500).
// The attributes a GSI does not project are listed in DynamoDB Local's
// order, modelled in checkProjected from probes.
//
// BatchGetItem validates every table and key before reading, reads every
// key in one snapshot transaction (parallel reads) and stops before 16 MB
// of whole items (BatchGetBytes, projection or not, as DynamoDB Local):
// the other keys go to UnprocessedKeys with their table's parameters.
// BatchWriteItem validates every request (PreparePut, PrepareDelete,
// duplicates) before writing, then applies them with Check and Apply in
// transactions of at most 2 MB of items (hooks add stream images and index
// entries); a transaction too large is split in two. Each transaction has
// its idempotency marker (decision D20, above). UnprocessedItems only ever
// holds requests known not to be applied: a transaction that failed after
// reaching its commit (commit_unknown_result or a timeout while
// committing, then a spent retry budget) is first settled (runGroup,
// settleGroup: one transaction reads its marker, and when it is absent
// writes the marker key so that no attempt still in flight can commit; a
// read-only check would let such a commit land after it,
// TestGroupCommittedFencesLateCommit); a spent budget
// whose fdbx.RetryError says no attempt may have committed (only
// conflicts) needs no settling. Found committed, it counts as processed
// (its stored ConsumedCapacity) and never goes to UnprocessedItems, whose
// resend by the client would undo the writes made since; not settled
// (that transaction failed too, within what is left of the request's
// retry budget, at least one attempt), the request fails with an error
// wrapping the settling transaction's (a spent budget: 503, else 500), as
// a single-item write would. A transaction known not to have committed
// that fails while another committed leaves its requests in
// UnprocessedItems; when none committed the error is returned, except
// contention (a spent fdbx retry budget, conflicts, timeouts, a read
// version too old): those requests are unprocessed too, never a 500. A
// client error of a group once another transaction committed (the table
// went away at a move's fence or DeleteTable; a Put refused by Check
// because a GSI created since PreparePut gives one of its attributes
// another key type, ItemValidator) leaves the failed transaction's
// requests and those not run yet in UnprocessedItems rather than
// answering the error: it would say nothing was written, and on
// ResourceNotFoundException the cells router replays the whole request in
// the table's new cell (the committed puts would land again over writes
// made since). Resent, the refused requests get the error, with nothing
// committed before them (TestBatchWriteClientErrorAfterCommit).
//
// Throttling (admit.go): when the context carries a capacity.Gate (the
// server's throttling), both batch operations ask it, after validation and
// before running anything, how many of each table's requests may run
// (estimated units: WriteUnits of each item or key, 0.5 or 1 per key
// read); the others go to UnprocessedItems or UnprocessedKeys, and the
// first refusal is returned when no table admits anything.
//
// # PartiQL (partiql.go)
//
// Package partiql/exec builds conditions and updates as trees: ReadRange
// reads one page of a key read or a scan (table or index, Limit, 1 MB,
// resume key, LSI reach-back with Fetch) through readSpec; PointReads reads
// keys in one snapshot; CheckTrees runs on a WriteOp whose trees were not
// parsed the checks PrepareUpdate makes after parsing (statement size,
// update of a key attribute, index key types, nested key paths); CheckFilterProjected, CheckStartKey and
// CheckReadKeyPaths export the index filter, ExclusiveStartKey and nested
// key path checks of reads.
//
// # Legacy parameters
//
// Expected with ConditionalOperator, AttributeUpdates and AttributesToGet
// are translated into expression trees (legacy.go), checked against
// DynamoDB Local's messages. Differences: an AttributeUpdates entry
// without Action is a PUT (the documented default; DynamoDB Local ignores
// it), and ADD on a list appends through list_append.
//
// # Rules from the external suites (test/conformance)
//
// Measured on Amazon DynamoDB by the ExtendDB suite and checked on DynamoDB
// Local (TestConf* in conformance_test.go):
//
//   - UpdateItem has a statement limit besides the finished item
//     (expr.Update.StatementSize, legacyStatementSize): MsgUpdateItemTooLarge
//     after the expressions, with the table (bindUpdate). An Expected map larger
//     than an item is MsgItemTooLarge (expectedSize).
//   - Query key conditions: an empty S or B key value, then a partition key
//     value over 2048 bytes or a sort key value over 1024 (a BETWEEN counts its
//     larger bound), after the key schema checks (checkKeyValues).
//   - Query and Scan: ExpressionAttributeValues over 2 MiB as an item, then
//     a FilterExpression over 1 MiB with its placeholders resolved
//     (expr.Env.ValuesSize, ResolvedSize).
//   - Nested paths into secondary index keys are refused too: keypaths.go.
//   - Legacy conditions: the first value's type is checked against the
//     operator, then every value must have that type; CONTAINS and
//     NOT_CONTAINS take BOOL and NULL; a legacy IN has no value limit; an
//     empty Expected or filter is none; ConditionalOperator is named in the
//     mixing message.
//   - Batches: the enums, the table names, the numbers of tables and of
//     requests per table (checkBatch), the attribute values, then every body
//     (BatchGetItem: names without an expression, projections mixed across
//     tables, duplicates, projections), the total number of requests, the
//     tables, and the keys against them.
//   - Every check that does not need the table comes before its lookup, in
//     the service's order; an attribute value that does not decode is
//     reported at its place among them (PrecheckItem, PrecheckQuery,
//     PrecheckScan). request.go has the order, the "1 validation error
//     detected: " prefix of the three writes, and the older checks that a
//     body without readable values goes through.
//
// # Tests
//
// testdata/gen_oracle.py records 119 item requests on DynamoDB Local
// (validation order and messages, ReturnValues, capacity, condition
// failures with ALL_OLD, legacy parameters); oracle_test.go replays them
// in order through the engine. engine_test.go covers chunking (400 KB
// items, shrinking, deletion), idempotency under injected
// commit_unknown_result, concurrent ADDs, hooks and ScanItems.
//
// # Limits and forms found by the external suites (test/conformance)
//
//   - Expression sizes of PutItem, UpdateItem and DeleteItem (exprsize.go,
//     also used by package txn): ExpressionAttributeValues at most 2 MiB
//     sized as an item, each expression at most 1 MiB with its
//     placeholders resolved.
//   - TableForRequest accepts a table ARN (catalog.ResolveTableName), and
//     so do BatchGetItem and BatchWriteItem as RequestItems keys
//     (answered under the bare name, as Local does).
//   - Query: a FilterExpression beside KeyConditions is parsed before the
//     KeyConditions values are validated (parseRead).
//
// # Differences with DynamoDB Local
//
//   - DynamoDB Local returns ConsumedCapacity for a DeleteItem of a
//     missing item even when it was not requested; we do not.
//   - Query and Scan: a page stopped by Limit on the last item of the
//     range has a LastEvaluatedKey (the next page is empty), except at the
//     far bound of a table Query (above). With "sk = :v" and Limit 1,
//     DynamoDB Local returns one; Amazon DynamoDB does not, nor do we.
//   - DynamoDB Local charges a Scan on an index on whole item sizes and a
//     fetch for any ProjectionExpression on an LSI that does not project
//     ALL; we charge the projected entries, and fetch only for attributes
//     the LSI does not project.
//   - DynamoDB Local answers 500 to KeyConditions with NE, CONTAINS or
//     NOT_CONTAINS on the sort key and to an invalid ConditionalOperator
//     with two or more QueryFilter conditions; we answer
//     ValidationExceptions.
//   - An ExclusiveStartKey is refused for its place against the key condition
//     with the service's messages and rules (checkStartPosition), and one that
//     does not fit the key schema with a single message (startKey).
//   - A Query that reads nothing consumes one minimum read (0.5, or 1 when
//     consistent); DynamoDB Local charges 0.
//   - The order of the checks before and after the table lookup, their
//     prefix, the message of a missing table and that of an invalid number
//     are the service's (request.go). The recordings of DynamoDB Local keep
//     its answers; ours, with the reason, are in testdata/service
//     (package servicetest).
//
// # Several cells (package placement)
//
// WithValidateOnly (placement.go) makes BatchWriteItem and BatchGetItem
// return an empty output once the request is validated: a batch split
// between cells is validated in every cell before any share runs.
package engine
