// Package txn implements TransactWriteItems and TransactGetItems (plan §2
// palier 2, §4.7) on top of the engine's write path.
//
// # TransactWriteItems
//
// Up to 100 actions (Put, Update, Delete, ConditionCheck) on one or more
// tables, applied in a single FoundationDB transaction:
//
//  1. Static validation (testdata/oracle_txn.json,
//     internal/server/conf_misc_test.go):
//     the list (null, empty, more than 100), ClientRequestToken (1
//     to 36 characters) and the two Return members, then entry by entry: one action, its
//     expressions (names that are too long, an Item nested too deep, then
//     attribute values, placeholder maps, ExpressionAttributeValues of at
//     most 2 MiB, syntax, each expression of at most 1 MiB with its
//     placeholders resolved, unused placeholders; the placeholders of an
//     entry without an expression are ignored), the other values of its Item
//     or Key and the 400 KB size of a Put. Then, each on every entry before
//     the next: the TableName, the other required members (Item, Key,
//     ConditionCheck's ConditionExpression, an Update's UpdateExpression
//     when values are given), ReturnValuesOnConditionCheckFailure, the table,
//     the 4 MB payload (MaxPayload: item of a Put or key of the others, plus
//     expressions, substituted names and values), the key pass, the engine's
//     Prepare* (a ConditionCheck is a PrepareDelete turned into
//     engine.WriteCheck) and the "multiple operations on one item" check
//     (table ID and encoded key, so N 1 and 1.0 are the same item). A
//     ClientRequestToken bound to another request
//     (IdempotentParameterMismatchException, checkToken) wins over the
//     faults found after the expressions, except the payload.
//     The key pass (checkKeys, engine.TransactKeyFault) stops at the first
//     fault: a key that does not fit the key schema or is too large, an
//     update of a key attribute, a nested path into a key, an index key of
//     another type are ValidationError reasons, an empty key value fails
//     the request. The order is the service's (ExtendDB suite,
//     tests/test_transact_validation_order.py,
//     test_transact_write_phase_order.py).
//  2. fdbx.RunIdempotent: every action is checked (engine.Check reads
//     the item, evaluates the condition, computes the update), then, if
//     nothing failed, applied (engine.Apply: chunks, capacity, mutation
//     hooks for indexes, TTL and streams, all with the same engine.Tx so
//     stream records of one transaction get distinct record indexes).
//     The units of the table are doubled per item, not those of the
//     indexes (capacity.Consumed.ScaleTable), and summed per table; the
//     answer names them (engine.TransactionCapacity: WriteCapacityUnits, or
//     ReadCapacityUnits for the replay of a token); the entries are listed oldest table first
//     (creation time), as Amazon DynamoDB does for both operations
//     (ExtendDB suite, tests/test_transact_capacity_order.py).
//
// Cancellation: nothing is applied and TransactionCanceledException lists
// one reason per action, in order. The fault of the key pass is alone, a
// ValidationError with None elsewhere: no condition is evaluated. Otherwise
// every action is checked: ConditionalCheckFailed ("The conditional request
// failed", with a final period for a ConditionCheck, plus Item when
// ReturnValuesOnConditionCheckFailure is ALL_OLD and the item exists),
// ValidationError with its message for an Update that cannot apply to its
// item (operand types, missing attribute, invalid path, overflow, nesting,
// 400 KB, an index key computed with another type), or None. An empty index
// key fails the whole request with a ValidationException, whatever the other
// actions; in an Update, only once its own condition holds.
//
// Conflicts: FoundationDB conflicts and other retryable errors are retried
// by the fdbx loop, at most MaxAttempts (DefaultMaxAttempts) times; the
// next attempt cancels the request with a TransactionConflict reason
// ("Transaction is ongoing for the item") for every action, as we cannot
// tell which item conflicted.
//
// # Idempotency (decision D11)
//
// Every TransactWriteItems has a marker, written in its transaction: the
// token record when ClientRequestToken is given, an anonymous marker
// (keys.MarkerKey with a fresh UUID) otherwise. The marker value is the
// outcome (JSON): the loop ID, the request hash, the request time and the
// consumed capacity per table, so after commit_unknown_result the next
// attempt finds the marker and answers without applying twice.
//
// A failure decided by attempt 2 or later (condition false, conflict
// limit, ...) is committed as the request's record too, with the error:
// an earlier attempt that would commit late after commit_unknown_result
// then conflicts on the marker key, so the failure answer stays true.
// When the error comes after some actions were applied (a mutation hook's
// client error), the attempt resets its
// transaction first (fdbx.Reset) and reads the marker again: the failure
// record is committed alone, never with half of the request's writes; a
// record of an earlier attempt of the same loop found then is the answer.
// On attempt 1 nothing is committed: the error is returned.
//
// A transaction too large for FoundationDB (past fdbx.TxSizeLimit, 10 MB)
// although its payload fits in 4 MB (stream records with old and new
// images, the journal records of a backup in progress, the whole items
// small Updates rewrite) never commits. A first attempt whose commit is
// refused (transaction_too_large) applied nothing. A later attempt (an
// earlier one may have committed after commit_unknown_result) checks its
// approximate size (get_approximate_size) once every action is applied:
// past the limit, it commits the failure alone as the request's record,
// in a reset transaction, so that no earlier attempt can commit after it.
// Either way the loop runs once more, with a new loop ID, if
// engine.PrepareLargeWrite says a hook lightened it (package backup
// journals the old images of an on-demand backup beforehand, in
// transactions of their own); otherwise, or when the rerun is too large
// too, the request answers ValidationException MsgPayloadTooLarge with the
// transaction's approximate size. A later attempt under the approximate
// limit whose commit is still refused as too large answers an internal
// error, and is not rerun.
//
// # ClientRequestToken
//
// Tokens live in the cell-wide directory "txn" (Dir), not under a table:
// a transaction spans tables. Key keys.TokenKey(<txn prefix>, token);
// anonymous markers are keys.MarkerKey(<txn prefix>, id). A request
// first reads its token record:
//
//   - absent, older than TokenTTL (10 minutes, request time), or holding
//     a committed failure: the request runs and its success binds the
//     token. A cancelled or invalid request does not bind it (DynamoDB
//     Local: the same token then runs again).
//   - same request: nothing is applied; the answer is the
//     ConsumedCapacity of reading the items as they are now
//     (Transactional(ReadUnits(size, true)) per item, a missing item 1),
//     as DynamoDB Local answers, and the item collections of the first
//     answer (those of the tables that existed then).
//   - other request: IdempotentParameterMismatchException.
//
// Requests are compared by what they do (meaning.go; ExtendDB suite,
// tests/test_transact_token_return_fields.py): the members in order, their
// table, key or item, condition and update as parsed, whether a failed
// condition returns the item, ReturnConsumedCapacity and
// ReturnItemCollectionMetrics (absent is NONE). The text of the expressions,
// their placeholders, the order of attributes, of set members and of update
// actions, and the form of a number do not count. The order of the operands
// does, and so does the nesting of AND and OR: a chain nests from the right
// in an expression (a AND b AND c is a AND (b AND c), not (a AND b) AND c),
// from the left in a statement, whose condition is compared as written
// (Prepared.Where, Prepared.Written). An INSERT is a Put with
// attribute_not_exists(pk), an EXISTS a ConditionCheck: a token can be
// shared by both operations.
//
// The token record holds the SHA-256 of that meaning, and the hash of the
// request as written (RequestHash), the only one that the versions before it
// knew: a record without a meaning is compared by that hash, so a request
// sent again across an upgrade, in either direction, still replays. Two
// concurrent requests with the same token conflict on the token key: one
// commits, the other retries and replays it.
//
// The periodic job KindTokenGC (GCHandler, every TokenGCEvery) clears the
// tokens and markers committed more than TokenTTL ago. Both the expiry of
// a token and the GC compare wall-clock times of different processes (the
// writer's request time and marker timestamp, the reader's or GC's
// clock): they assume the clocks of a cell's processes differ by far less
// than TokenTTL minus the longest retry loop (fdbx retry budget plus one
// transaction), as engine's marker GC does.
//
// # PartiQL ExecuteTransaction (partiql.go)
//
// RunPrepared runs write members prepared by package partiql/exec
// (engine.WriteOp, or a ValidationError reason known in advance, with its
// table for a token replay) through
// the same runWrite loop, token and marker records and cancellation
// reasons; an INSERT's failed condition is a DuplicateItem reason ("Duplicate
// primary key exists in table").
//
// # TransactGetItems
//
// Up to 100 Get on one or more tables, read in one read-only transaction
// (one read version: a consistent snapshot of every item), with
// ProjectionExpression. Validation: the list, then Get by Get (null Get,
// null TableName "Requested resource not found", null Key "Get Condition for
// key not in key list", projection), every table, the key pass, duplicates.
// Capacity: Transactional(ReadUnits(size,
// true)) per item on its whole size, a missing item 1, summed per table.
// The projected items may not exceed 4 MB, counted as the service does
// (readsize.go), for ExecuteTransaction too.
//
// # Tables and values of both operations
//
// TableName may be a table ARN, as for the single-item operations
// (DynamoDB Local answers ResourceNotFoundException).
//
// TransactWriteItems validates the attribute values entry by entry, as
// DynamoDB Local does (faults.go, MemberFaults): an entry's
// ExpressionAttributeValues before its expressions are parsed, its Item or
// Key after them; the values of an entry without expressions are not
// validated. A request with any other invalid value never runs, even when no
// entry is found at fault (onlyUnread).
//
// # Differences with DynamoDB Local (the quirk entries of
// testdata/oracle_txn.json)
//
//   - Invalid ReturnValuesOnConditionCheckFailure in an action: Local
//     accepts it; we answer the coral enum message with the member path
//     (wording not verified on the real service).
//   - Local looks up the table of an entry after it checked the entries
//     before, evaluates the conditions of the other entries when a key has the
//     wrong type, and fails the whole request when an Update cannot apply.
//   - TransactGetItems key errors: Local answers TransactionCanceledException
//     with the key message and no CancellationReasons; we answer a
//     well-formed list with a ValidationError reason. An empty key value is a
//     plain ValidationException on both.
//   - ItemCollectionMetrics: Local never returns it. With SIZE, we list
//     the item collections written (engine.Collections); a replay leaves an
//     empty list out.
//   - Capacity: Local counts equal per-item amounts once per table and an
//     unknown ReturnConsumedCapacity as an empty list (TransactWriteItems)
//     or as INDEXES (TransactGetItems); we do not (see package capacity),
//     and refuse the unknown value.
//   - A ClientRequestToken: Local compares the TransactItems as written and
//     ignores the Return members.
//   - IdempotentParameterMismatchException: Local's message is empty; we
//     send the real service's text.
//
// Real DynamoDB names the conflicting items in TransactionConflict reasons.
//
// # Moving a table between cells (package migrate)
//
// migrate.go: TokensOf reads the ClientRequestToken records younger than
// TokenTTL whose outcome names a table, PutTokensTx writes them in
// another cell (a live record of the same token there wins): a client
// repeating a TransactWriteItems after its table moved gets the first
// answer.
package txn
