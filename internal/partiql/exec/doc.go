// Package exec runs PartiQL statements (package partiql) on the engine:
// ExecuteStatement, BatchExecuteStatement (25 statements) and
// ExecuteTransaction (100 statements, ClientRequestToken). Writes go
// through the engine's Prepare/Check/Apply path (engine.Write for a
// statement, txn.Executor.RunPrepared for a transaction, which reuses the
// token, marker and cancellation logic of TransactWriteItems); reads go
// through engine.ReadRange (pages of 1 MB, Limit) and TransactGetItems.
// There is no other write path.
//
// # Writes
//
//   - INSERT: engine.PreparePut, condition attribute_not_exists(pk); a
//     failed condition is DuplicateItemException "Duplicate primary key
//     exists in table" (DynamoDB Local sends the code DuplicateItem; the
//     API model and the ExtendDB suite say DuplicateItemException).
//   - UPDATE: engine.PrepareUpdate with the update tree, condition
//     attribute_exists(pk) AND the other WHERE terms (an UPDATE of a
//     missing item fails its condition); RETURNING maps to ReturnValues;
//     engine.CheckTrees runs the checks of the parsed trees before the
//     item is read, in the service's order: the statement size
//     (partiql.UpdateSize: without if_not_exists fallbacks), an update of a
//     key attribute, the type of an index key, the paths into keys.
//   - DELETE: condition attribute_not_exists(pk) OR the other terms: a
//     missing item is a silent success.
//   - EXISTS (transactions only): a ConditionCheck on the other terms alone:
//     they can hold on a missing item, and a failed one never returns the
//     item. An EXISTS without other terms, or without the
//     whole key, is refused ("EXISTS() must contain a single item read with
//     additional condition").
//   - A parameter may hold 32 levels, an attribute 31: the write is refused
//     once its condition holds ("Nesting Levels have exceeded supported
//     limits", the short message).
//
// # SELECT
//
// partiql.PlanRead decides between key reads and a scan, and the order of
// the key reads. A page (select.go, ExtendDB suite, measured on Amazon
// DynamoDB; DynamoDB Local reads the disjuncts as written) makes at most 10
// reads, up to Limit items (an item read by its full key counts even when
// it does not exist) and 1 MB in all. The next page goes on with the reads
// this one began and did not end, then those it did not make, in the order
// of a java.util.HashMap on the read number (visitOrder). ORDER BY DESC on
// the sort key reverses each partition, and so does an ORDER BY without a
// sort key term.
//
// A read refused when it is made (a key value past its size limit, a key
// attribute in its filter) takes its place in the page and stays for the
// next one; the request fails when the page makes no other read.
//
// NextToken is base64 JSON {creationTime, request, left, version}; clients
// treat it as opaque. request is a hash of the statement and its
// parameters: a token of another statement is refused. The keys in it get
// the ExclusiveStartKey checks (engine.CheckStartKey); a read number past
// the last is "Invalid NextToken" (Local starts over); tokens do not expire
// (Local: "Given NextToken has already expired"). A page that stops also
// answers LastEvaluatedKey, the key of its last read.
//
// Other nested paths into key attributes in the WHERE clause are refused
// (engine.CheckReadKeyPaths, "Key: pk"). On an index: a GSI that does not
// project a selected attribute is refused; reads by key whose filters all
// name attributes the index does not project are refused, before the select
// list (engine.CheckFilterProjected); an LSI read reaches back to the table
// for unprojected attributes.
//
// # Batches and transactions
//
// BatchExecuteStatement answers an error of ours (a spent retry budget) for
// the whole request only when no statement has written yet. After one has,
// the statement at fault and those after it, which do not run, get
// InternalServerError in Responses: the SDKs resend a request answered 5xx,
// and the writes already made would be applied twice
// (TestBatchStatementBudgetSpentAfterWrite).
//
// BatchExecuteStatement: all reads (point reads by full key, "Select
// statements within BatchExecuteStatement must specify the primary key in
// the where clause.") or all writes ("Read and write requests together in
// the same batch is not supported."), two statements on one item refuse
// the request; every other error is the statement's Error entry (Code
// ValidationError, ResourceNotFound, ConditionalCheckFailed with Item,
// DuplicateItem...), TableName set once the key of the statement is found.
// A write that fails on its item is charged: its units count in the total
// of the table, not in its Table member, when another statement succeeds on
// that table. Only the
// statements that translate count for the mix: a read whose key values
// fit, a write whose key is found (a blank statement is "The statement was
// empty."). The real service's rules (ExtendDB suite); DynamoDB Local
// counts every statement that parses.
//
// ExecuteTransaction (the real service's order, ExtendDB suite; DynamoDB
// Local decides the mix on the first words, then stops at the first
// member that fails): member after member, its own refusals ("Validation
// failed in TransactStatements[i]: ...": syntax, analysis, an index for a
// write or an EXISTS, then once its table is found RETURNING, an index
// read, a partial key read, the EXISTS form and a path into a key it tests
// against a value), then the read/write mix
// against the members before it; a blank member fails the request
// ("ExecuteTransaction can not have empty statement."). A member on a
// missing table, a write whose key does not fit ("The provided key element
// does not match the schema"; an INSERT: "Missing the key pk in the item",
// "Type mismatch for key sk expected: S actual: N"), a SET or REMOVE of a
// key attribute, or a later refusal of its translation, is a cancellation
// reason: once every member is read, TransactionCanceledException with
// one reason per member ("None" for the others) and nothing runs (no
// condition, no duplicate check).
// Every statement is at most 8192 characters (a request constraint, see
// below). Reads are a
// TransactGetItems, the select list sent as its ProjectionExpression (the 4
// MB response counts the projected items), except beside a filter term;
// writes one FoundationDB transaction
// (txn.RunPrepared): a failed condition is a ConditionalCheckFailed reason,
// an INSERT of an existing item a DuplicateItem reason (DynamoDB Local says
// ValidationError); key problems are cancellation reasons found before
// anything runs (above).
// A ClientRequestToken compares what the statements do and
// ReturnConsumedCapacity (package txn, "ClientRequestToken"): the WHERE
// clause without the key, nested as written (WriteKey), where a comparison
// with TRUE or FALSE counts (Fold.Written).
//
// # Request constraints
//
// constraints.go checks the request model's constraints before any
// statement is read, and reports every failed one in a single
// ValidationException ("1 validation error detected: Value '...' at
// 'statements.1.member.statement' failed to satisfy constraint: ...", "N
// validation errors detected: ...; ...", at most ten), in the service's
// order: ExecuteStatement returnValuesOnConditionCheckFailure, nextToken,
// limit, statement, returnConsumedCapacity, parameters; a batch its
// returnConsumedCapacity, the list, then each member (on-failure,
// statement, parameters); a transaction its clientRequestToken, the list,
// each member, then returnConsumedCapacity. A list past its limit is echoed
// as Java's toString of the service's classes (BatchStatementRequest(...),
// AttributeValue(...); a map's members in java.util.HashMap order, filled
// in the order of the request's body).
// ExtendDB suite, measured on Amazon DynamoDB, not verified by us.
//
// # Parameters
//
// A parameter of the wrong JSON type is a SerializationException for the
// whole request, before everything else. One refused for its content (an
// empty set, a null, a value without a type, a number, the nesting) decodes
// as types.Refused and fails its statement when it is reached, after a blank
// statement and before a syntax error: the statement's Error entry in a
// batch, a ValidationException without the member's position in a
// transaction (refused; ExtendDB suite, tests/test_partiql_batch.py and
// test_partiql_transaction.py; DynamoDB Local refuses the whole request
// first). Numbers are read with number.ParseParameter.
//
// # Notes
//
// ReturnConsumedCapacity is answered (DynamoDB Local never answers it for
// these operations; amounts follow Query, GetItem and the transactions; not
// verified). ExecuteTransaction tokens share the txn directory with
// TransactWriteItems (one namespace). The interceptor's Call.Tables() reads
// the tables named in the statements (partiql.StatementRef, a parse
// without analysis), so per-table request metrics and the throttling
// pre-check see PartiQL requests: ExecuteStatement is admitted as the read
// or write of its table (or GSI), ExecuteTransaction as a transaction,
// and BatchExecuteStatement asks the capacity.Gate of the context for each
// statement before running it (a refused one gets the statement Error
// ProvisionedThroughputExceeded or ThrottlingError, TableName set; not
// verified against the service).
//
// Tests: exec_test.go (FoundationDB only: transaction staging, the batch
// read/write count, ORDER BY), internal/server's TestPartiQLOracle
// (goldens of DynamoDB Local in internal/partiql/testdata) and
// TestThrottlePartiQLHTTP.
package exec
