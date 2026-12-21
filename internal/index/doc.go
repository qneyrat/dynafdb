// Package index maintains local and global secondary indexes (plan §4.5,
// decision D6) and runs online GSI creation and deletion.
//
// # Entries
//
// An index entry is a pointer: keys.LSIKey ('l', lsi, h32(pk), pk, lsk, sk)
// or keys.GSIKey ('g', gsi, h32(gpk), gpk, [gsk], pk, [sk]) with an empty
// value. Projections (KEYS_ONLY, INCLUDE, ALL) are applied when reading,
// on the base item read in the same transaction. An item has an entry
// when it Conforms to the index: every index key attribute present, of
// the declared type, not empty, within 2048 bytes (partition key) or
// 1024 bytes (sort key). Otherwise the index is sparse for it.
//
// # Maintenance (Hook)
//
// Hook is an engine.MutationHook, registered by the server's indexes
// feature after the stats hook. In the write transaction of every item
// (PutItem, UpdateItem, DeleteItem, batches, transactions, TTL deletions)
// it compares the entries of the old and new items for each LSI and each
// GSI that is ACTIVE or CREATING (not DELETING): a changed entry key
// clears the old pointer and sets the new one. These are blind writes,
// without reads, so they add no conflicts.
//
// Write units per index follow capacity.IndexWriteUnits (checked against
// DynamoDB Local, testdata/oracle.json and capacity's testdata/index.json).
// The entry size is the size of the projected attributes, plus 100 bytes
// for an LSI. An index is charged only when its projected entry changes.
// They go to Mutation.Consumed (AddGSI, AddLSI).
//
// Hook also implements engine.ItemValidator: the index key attributes of
// a written item are checked with DynamoDB's messages and order (see
// ValidateItem). DynamoDB Local lists indexes in java.util.HashMap order
// of their names, and that order is reproduced. ValidateItem returns a
// *types.Error with a key Reason (ReasonKeyInvalidType,
// ReasonKeyTypeMismatch, ReasonKeyEmpty, ReasonKeyTooLarge); the engine
// sends it as a ValidationException.
//
// # Online GSI creation and deletion (Manager)
//
// Manager.CatalogHooks are installed with Catalog.SetIndexHooks, and
// Manager.Register adds the job handlers to the workers' registry.
//
//   - Create (UpdateTable): the catalog adds the GSI as CREATING, and
//     OnCreate enqueues a KindBackfill job in the same transaction, with
//     one task per segment of the item space (keys.SegmentRange,
//     Manager.Segments). From that commit on, every write maintains the
//     index. The first step sets Backfilling (DescribeTable shows CREATING
//     with Backfilling false, then true, like DynamoDB). Each step then
//     reads a bounded batch of items with normal reads and sets their
//     entries. A write that races with a step conflicts with it, so the
//     step retries. A write committed before the step's read version
//     already maintained its entry, and the entry writes of both sides
//     are idempotent. The index therefore ends exact
//     (TestBackfillUnderConcurrentWrites compares it with a full table
//     scan after a backfill under concurrent writes with injected
//     conflicts and commit_unknown_result). Items that do not conform
//     (written before the index existed, with a key attribute of another
//     type or oversized) are skipped, as DynamoDB records index key
//     violations. Afterwards DynamoDB refuses any write of such an item
//     until it is fixed, and ValidateItem checks the whole item, so we do
//     too. The transaction that ends the last task sets the index ACTIVE
//     (OnComplete).
//   - Delete: the catalog clears the GSI key space (one ClearRange) and
//     removes it from the descriptor. OnDelete puts it back as DELETING,
//     which UpdateTable answers and DescribeTable shows like DynamoDB, and
//     enqueues a KindDrop job that removes it. Writes ignore a DELETING
//     index, and reads refuse it. A second online change is refused while
//     the deletion is pending (catalog: "Only 1 online index can be
//     created or deleted simultaneously per table").
//   - GSI throughput updates are handled by the catalog.
//
// Without a job queue (Catalog.Jobs nil, as in some tests) a new GSI
// stays CREATING and a deleted one goes at once.
//
// # Reads (Query and Scan on an index)
//
// Query and Scan are served by package engine (query.go, scan.go), which
// cannot import this package (index imports engine). It makes the same
// choices with its own code (lookupIndex, checkProjected, checkSelect,
// engine.ScanIndex). Lookup, CheckRead and Plan.Scan below are a
// reference implementation of those rules, exercised only by this
// package's tests (TestOracleReads, TestPlanScan).
//
// Lookup resolves IndexName. A missing or DELETING
// index gets "The table does not have the specified index: X". A
// CREATING GSI gets MsgBackfilling: its entries are incomplete. Then:
//
//	ix, err := index.Lookup(t, *in.IndexName)
//	plan, err := index.CheckRead(t, ix, index.ReadRequest{Scan, Consistent, Select, Projection, Filter})
//	res, err := plan.Scan(tr, engine.RangeOptions{Begin, End, Reverse, Limit, MaxBytes, Snapshot}, func(r index.Record) (bool, error) {
//		// r.Item: the projected entry (or the whole base item when
//		// plan.Fetch), to filter and project; r.Key: LastEvaluatedKey;
//		// r.Size: projected size (index read units, 1 MB page)
//	})
//
// Ranges come from keys.GSIPartitionRange, keys.LSIPartitionRange and
// keys.SortKeyRange on their prefixes, or keys.SpaceSegmentRange of
// keys.GSISpace or keys.LSISpace for a parallel Scan. StartKey gives the
// raw entry of an ExclusiveStartKey. CheckRead reproduces DynamoDB
// Local's checks and order (testdata/oracle.json "reads"):
// ConsistentRead on a GSI, then (Query only) filter attributes the index
// does not project, then projection attributes a GSI does not project,
// then Select ALL_ATTRIBUTES on a GSI not projecting ALL. On an LSI the
// last two make the read fetch the base item (Plan.Fetch).
//
// Read capacity observed on DynamoDB Local (testdata of the probes, not
// replayed here: Query is the query layer's):
//   - Query on an index charges the index, ReadUnits of the sum of the
//     projected entry sizes, and shows the table at 0;
//   - an LSI read that fetches charges the table on top,
//     ReadUnits(item size) per fetched item, rounded per item;
//   - DynamoDB Local charges a Scan on an index on the whole item sizes,
//     and evaluates a Scan's filter on the whole base item even for a
//     KEYS_ONLY GSI. Both look like artefacts of its implementation. The
//     real service reads the index, so Record.Size and the projected
//     Record.Item are what we offer.
//
// # Differences with DynamoDB Local
//
//   - UpdateItem: DynamoDB Local stores an item whose LSI sort key has the
//     wrong type or more than 1024 bytes. We reject it with the PutItem
//     messages.
//   - DynamoDB Local charges write units on a GSI with a sort key for items
//     that carry the index sort key but not its partition key, which are
//     not in the index (TestOracleWrites checks the model of that charge).
//     We charge nothing.
//   - The backfill skips items whose GSI key is oversized. DynamoDB Local
//     indexes them.
//   - Reads of a CREATING or DELETING GSI: DynamoDB Local fails with 500.
//     The MsgBackfilling wording is unverified.
//   - Index ItemCount and IndexSizeBytes are not maintained (always 0, the
//     catalog's choice).
package index
