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
//     engine.CheckTrees runs the checks of the parsed trees (nested key
//     paths, update of a key attribute after the condition) and the
//     statement size (partiql.UpdateSize: without if_not_exists fallbacks).
//   - DELETE: condition attribute_not_exists(pk) OR the other terms: a
//     missing item is a silent success.
//   - EXISTS (transactions only): a ConditionCheck, attribute_exists(pk)
//     AND the other terms; an EXISTS without other terms, or without the
//     whole key, is refused ("EXISTS() must contain a single item read with
//     additional condition").
//
// # SELECT
//
// partiql.PlanRead decides between key reads and a scan. Key reads run one
// after another (ORDER BY on the partition key orders them, DESC on the
// sort key reverses each; without a sort key term the items of a partition
// come in descending order, as the real service answers, ExtendDB suite),
// at most 10 per page (DynamoDB Local), and Limit counts the items read.
// NextToken is base64 JSON {creationTime,
// opIndexToExclusiveNextKey: {i: key}, version} like DynamoDB Local's;
// clients treat it as opaque. Its key gets the ExclusiveStartKey checks
// (engine.CheckStartKey, Query's messages, as DynamoDB Local); a key of
// another partition ends that read (Local: empty page); a read index past
// the last is "Invalid NextToken" (Local starts over); tokens do not
// expire (Local: "Given NextToken has already expired"). A path into a key
// attribute tested against values in a read by key is "Key sk"
// (partiql.PlanRead, the real service; not verified); other nested paths
// into key attributes in the WHERE clause are refused
// (engine.CheckReadKeyPaths, "Key: pk", DynamoDB Local). On an index: a GSI that does not
// project a selected attribute is refused; beside a select list, a filter
// of a read by key on an unprojected attribute is refused
// (engine.CheckFilterProjected; SELECT * filters on the base items, as
// DynamoDB Local does); an LSI read reaches back to the table for
// unprojected attributes. Each key read has its own 1 MB budget, so a page
// of 10 reads can hold up to about 10 MB.
//
// # Batches and transactions
//
// BatchExecuteStatement: all reads (point reads by full key, "Select
// statements within BatchExecuteStatement must specify the primary key in
// the where clause.") or all writes ("Read and write requests together in
// the same batch is not supported."), two statements on one item refuse
// the request; every other error is the statement's Error entry (Code
// ValidationError, ResourceNotFound, ConditionalCheckFailed with Item,
// DuplicateItem...), TableName set once the table is known. Only the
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
// read, a partial key read, the EXISTS form), then the read/write mix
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
// The ClientRequestToken hash covers the statements and their parameters;
// a reused token with another request is IdempotentParameterMismatchException
// "Specified idempotent token was used with different request parameters
// within the idempotency window".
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
// AttributeValue(...); a map's members in java.util.HashMap order, keys of
// one bucket in sorted order since a Go map loses the request's order).
// ExtendDB suite, measured on Amazon DynamoDB, not verified by us.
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
