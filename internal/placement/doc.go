// Package placement serves the DynamoDB API over several cells (P6): each
// cell is a complete dynafdb stack (server.Server: catalog, engine, jobs,
// throttling) on its own root directory ["dynafdb", cell], on its own
// FoundationDB cluster or sharing one, and every table lives in exactly one
// cell (decision D5). A Router in front authenticates a request once,
// finds the cell of the tables it names and runs it there
// (server.Server.Dispatch, no second HTTP layer). With one cell and the
// default flags cmd/dynafdb builds no router at all: the single-cell mode
// is unchanged by construction.
//
// # Directory
//
// The directory maps a table name to (cell, epoch, state). It lives in a
// small "global" cluster (flag -placement-cluster-file; by default the
// first cell's cluster), under ["dynafdb", <-placement-root>]/placement
// (Directory: entries, co-location homes, per-cell counts, registered
// cells). The epoch of a binding is the read version of the directory
// transaction that wrote it: it grows each time a name is bound again.
// Routers cache entries without expiry (unbound names too); correctness
// never depends on the cache, as follows.
//
// # Where a request goes, and why a stale cache is harmless
//
// A cell holds a table under its name ('t', name) in its catalog, and the
// data plane reads that descriptor in the same FDB transaction as the
// items (catalog.Table). A table that left a cell (dropped, or fenced by a
// migration: its descriptor removed from ('t', name) in the transaction
// that fences it) is therefore refused by that cell, atomically, with
// ResourceNotFoundException, and nothing ran. On that answer the router
// reads the entry again from the directory: same cell and epoch, the table
// really does not exist and the error goes to the client; otherwise the
// request is replayed in the cell the directory now names (at most a few
// hops). An entry in state MOVING makes the router try the target too and
// then wait, with backoff, for the move to finish, within the request's
// FDB retry budget (then 503, which SDKs retry). A request can thus reach
// a wrong cell but never be served from a copy that is not the
// authoritative one, provided the migration follows this order (the copy
// and its catch-up, before step 1, are the migration's business: the
// target keeps its copy outside ('t', name), invisible to requests):
//
//  1. directory: entry MOVING (from, to), same epoch;
//  2. source: in one transaction, tombstone the binding
//     (Binder.TombstoneTx) and take the table out of ('t', name): from that
//     commit the source refuses every request on it, creations included;
//  3. target: final catch-up, Binder.Ensure under a new epoch (a directory
//     read version), then the table appears under ('t', name);
//  4. directory: entry BOUND in the target cell with the new epoch
//     (Directory.Update; Router.Invalidate only spares a refresh).
//
// Between 2 and 4 requests wait (or reach the target once it answers):
// the move's unavailability is that window. TestStaleCache plays these
// steps by hand.
//
// # Creating a table: unique names across cells
//
// CreateTable, ImportTable and the restores go through createIn:
//
//  1. Directory.Bind: the entry of the name, written (policy, co-location
//     group) if it does not exist yet, in one directory transaction whose
//     token tells our own commit after commit_unknown_result (D11);
//  2. Binder.Ensure in the chosen cell: the cell's own record of the name
//     ('b', name) in its "placement" directory, live under the epoch;
//  3. the cell's handler, unchanged: its create transaction calls the
//     catalog's create guard (catalog.SetCreateGuard, Binder.Guard), which
//     reads the binding in that transaction and refuses (ErrNotBound) when
//     it is not live, and stamps the epoch in the descriptor
//     (Ext["placement"]).
//
// Every creation of a name reaches the cell it is bound to, whose own
// uniqueness check decides between concurrent creations, so the answers
// are those of one cell (ResourceInUseException "Cannot create
// preexisting table"). A creation that this call bound and that failed
// (validation error) releases the name. Releasing (releaseIfUnused, also
// after DeleteTable) is: in the cell, one transaction that checks that no
// descriptor of the name exists (any status: a DELETING table keeps its
// name, as with one cell) and writes a tombstone of the epoch
// (Binder.ReleaseTx); then the directory entry is removed if it still has
// that epoch. Because the create guard and the release both read the
// binding and the descriptor, they are serialized by the cell: a slow
// creation of a released epoch can never commit, and a release never
// strands a table. Crash between any two steps: a binding without a table
// is harmless (the name keeps going to its cell, which creates it there)
// and the reconciler (KindReconcile, every minute, once per router
// through the first cell's job queue) releases those older than a grace
// period; a tombstone without its directory removal makes the next
// creation finish the release (Ensure answers ErrStaleEpoch) and bind
// again. Tombstones are forgotten after 24 h. Restores create the target
// in the cell of the backup or of the source table (Fixed policy); a
// target name bound to another cell is answered as a taken name
// (backup.TargetTaken) when a table holds it there.
//
// Tables already in a cell without a binding (created by a single-cell
// process) are adopted when a Router starts: bound to their cell.
//
// # Policies
//
// First, RoundRobin, LeastLoaded (fewest bound names), each optionally
// wrapped in Colocated: every table of a co-location group (GroupOf: the
// principal's account, else its access key) goes to the group's home
// cell, chosen by the base policy for its first table (decision D16).
// Flags -placement-policy and -placement-colocate; dynafdbctl placement
// pin binds a name to a cell before its creation, placement home sets a
// group's home.
//
// # Several tables in one request
//
// BatchGetItem and BatchWriteItem with tables of one cell go there
// untouched. With several cells, the whole request first goes to the cell
// of the first table (sorted names): it runs the checks that do not need
// the other schemas in DynamoDB's order and stops at the first table it
// does not hold; then every cell validates its share
// (engine.WithValidateOnly) and the shares run only when all are valid, in
// parallel; the answers are merged (Responses, Unprocessed*,
// ConsumedCapacity). A BatchGetItem share that fails while others ran is
// returned in UnprocessedKeys, whatever its error. A BatchWriteItem share
// is returned in UnprocessedItems only when its error proves that none of
// its writes was applied: throttling, or ResourceNotFoundException (the
// engine answers it only when no group of the share committed). Any other
// error of a write share (a 500 or a 503, such as the error of a
// transaction group of unknown outcome, a client error of a group after
// others committed) fails the whole request with that error, as on one
// cell: UnprocessedItems are, for the client, requests not applied, and
// its resend would undo the writes made since. A share whose handler
// panicked (it may have run) fails the whole request with
// InternalServerError, as a panic does on one cell; listings likewise
// answer InternalServerError when a cell panics. Known difference: with
// validation errors in two cells' shares, the error of the share with the
// first table name is sent, which may not be the one a single cell would
// pick.
//
// TransactWriteItems, TransactGetItems and ExecuteTransaction cannot span
// two FDB clusters. Tables of one cell: routed there. Several cells: the
// request goes to the cell of the first member's table, which answers its
// validation errors in order and stops at the first table it does not
// hold, before running anything; when every table exists, the answer is
// ValidationException MsgCrossCellTransaction (decision D16). Only a
// ResourceNotFoundException is replayed in a table's new cell: a
// TransactionCanceledException (a failed condition, a conflict) is the
// transaction's answer, sent at once even while one of its tables is
// MOVING (TestTransactCanceledDuringMove).
//
// BatchExecuteStatement runs in the cell of its first statement's table;
// the statements of other cells' tables, answered ResourceNotFound there
// without effect, run again in their cells and are put back in place. The
// all reads or all writes rule is applied by the router across cells
// (statements that parse, on existing tables), before anything runs.
// Known difference: the request-wide duplicate check runs per cell, so
// duplicates among the statements of a secondary cell are answered as an
// error of each of those statements, after the primary's statements ran
// (one cell refuses the whole request and runs nothing); so is any client
// error of a secondary share (throttling), and any error of a secondary
// share of reads. A server error (500, 503) of a secondary share of writes
// fails the whole request, as on one cell: some of its statements may have
// run.
//
// The router parses the statements of ExecuteStatement, ExecuteTransaction
// and BatchExecuteStatement before the cell's request checks; partiql.Parse
// bounds that work (more than 32768 bytes refused before lexing, at most
// 10000 nesting levels). A statement that does not parse names no table.
// Either way the whole request first reaches one cell, whose request
// checks answer a statement longer than 8192 characters with the
// ValidationException of one cell (TestLongStatement).
//
// # Listings and ARNs
//
// ListTables, ListStreams, ListBackups, ListExports and ListImports go to
// every cell and the pages are merged in the order one cell uses (name;
// table then stream label, page newest first; backup ID; export or import
// ID newest first), which is what makes pagination exact: the start
// position is a name or an ID, meaningful in every cell. ListStreams
// needed one change (streams.WithStartElsewhere) for a start stream held
// by another cell. Table, index and stream ARNs and TagResource's
// ResourceArn resolve to the table's cell. Streams, backups, exports and
// imports outlive their table: DescribeStream, GetShardIterator,
// GetRecords (the iterator starts with the stream ARN; it is signed with
// its cell's key), DescribeBackup, DeleteBackup, DescribeExport and
// DescribeImport go to the cell of the table named in the ARN first, then
// to the other cells while the answer is "not found".
//
// # Jobs, throttling, metrics
//
// Each cell keeps its own queue, registry and runner (cmd/dynafdb runs one
// runner per cell in the worker role); a table's jobs stay in its cell.
// Throttling (heartbeats, shares) and the cell poller are per cell;
// metrics of a cell carry cell=<name> (obs.Config.ConstLabels on one
// process registry), the router's request series cell="", and the
// router's own counters are dynafdb_placement_* (Stats).
//
// # Access keys
//
// With -auth sigv4, the router verifies signatures against the keys of a
// catalog on the global root (dynafdbctl -cluster-file <global> -cell
// <placement root> keys create), shared by all cells.
//
// # Not done here (open)
//
// Moving a table between cells follows the order above: package migrate
// (catalog.FenceTx keeps the data while the descriptor is out; tokens,
// stream records and iterators follow the table, backups stay readable
// in the old cell). While an entry is MOVING, routeOne, batches,
// transactions and the stream fallbacks wait for the move (backoff within
// the retry budget; reroutes, not waits, are bounded to 16 hops); a
// BatchExecuteStatement statement on the table and ListTables do not.
// /readyz checks the global cluster only (a cell down does
// not make the pod unready: the other cells still serve). A single-cell
// process (no -cells) started on a cell that a router serves bypasses the
// create guard: mixed deployments are not supported.
package placement
