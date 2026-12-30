// Package streams implements DynamoDB Streams on FoundationDB (plan §4.6,
// decision D8): the records written with every item change, shard
// generations, the four API operations (ListStreams, DescribeStream,
// GetShardIterator, GetRecords) and the purge job.
//
// # Wiring
//
//	svc, _ := streams.New(ctx, catalog, streams.Config{})
//	engine.AddHook(svc.Hook())                       // last mutation hook
//	catalog.SetStreamHooks(svc.CatalogHooks())       // CreateTable / UpdateTable
//	registry.Register(streams.KindPurge, svc.PurgeHandler())
//	registry.Schedule(jobs.Schedule{Kind: streams.KindPurge, Every: streams.PurgeEvery})
//
// internal/server/streams.go does this; server.Config.Streams carries the
// Config (shards per generation, retention, iterator lifetime, split
// threshold, clock).
//
// # State
//
// The stream state of a table lives in its descriptor, Table.Ext["streams"]
// (State): the streams of the table, oldest first (label, view type,
// creation and disabling times), each with its generations (number, shard
// count, creation time, parent generation, closed flag). Item writes read
// the descriptor anyway (catalog.Table, with a read conflict on it), so the
// hook needs no extra read, and a write racing with a generation change
// retries with the new state: no record lands in a closed generation.
// Generation numbers are a table-wide counter (State.NextGen), never
// reused, since they are part of the record keys.
//
// The cell's "streams" directory holds what changes without the
// descriptor (store.go): the start and end boundaries of each generation,
// written with SetVersionstampedValue in the transaction that opens or
// closes it (every record of the generation committed strictly between
// them; user version 0xFFFF for a start, 0 for an end, so that a split
// child's start, committed with its parent's end, is the greater), the
// trim point of each shard, per-minute record counters for
// automatic splits, and the iterator signing key.
//
// # Records
//
// One record per item write that changes the item (types.EqualItems: a
// put of the same item, an update that sets the same values, a delete of a
// missing item or a failed condition write nothing; checked on DynamoDB
// Local). INSERT, MODIFY or REMOVE; Keys always, NewImage and OldImage per
// the stream view type; SizeBytes is the size of Keys plus the images the
// record carries (DynamoDB Local's figures); userIdentity {Type: Service,
// PrincipalId: dynamodb.amazonaws.com} for service writes
// (engine.Origin.Service, TTL deletions). The record is stored under
// keys.StreamKey(R, gen, shard, record index, chunk), R the table's
// records directory (State.Records: a directory of the cell's
// "stream-records" directory named by the table ID, allocated when the
// table's first stream is enabled; records.go), outside the table's key
// space so that records outlive DeleteTable (a state written before
// records directories has no Records: its records stay in the table's
// prefix), with
// SetVersionstampedKey, cut into keys.ChunkSize chunks (two 400 KB images
// fit); all chunks of a record share the record index
// (engine.Tx.NextRecordIndex), so records of one transaction get distinct,
// ordered versionstamps. Shard = Hash32(partition key) % shard count, so
// the records of an item stay in order within a generation.
//
// SequenceNumber is the 12-byte versionstamp in decimal, zero padded to
// SeqDigits (29) digits: string order is numeric order and the length fits
// DynamoDB's 21 to 40. eventID is derived from the table ID and the
// versionstamp (stable across reads, UUID form like DynamoDB Local's).
// ApproximateCreationDateTime is the second of the request (DynamoDB Local
// rounds down to the minute).
// eventVersion "1.1", eventSource "aws:dynamodb", awsRegion the catalog's
// region.
//
// # Shards and generations
//
// A stream starts with Config.Shards shards (default 4, decision Q3). Split
// (or the purge job, when one shard received more than
// Config.SplitThreshold records in the last complete minute) closes the
// open generation and opens one with twice as many shards: child j's
// parent is shard j % N of the closed generation, which is the only shard
// that held its keys (Hash32 % 2N % N = Hash32 % N). A consumer that reads
// a parent to its end before its children (KCL) sees every item's changes
// in order (TestKCLLineage; with a real KCL 1.x consumer and splits
// during the read: test/streams/soak.sh). Disabling the stream closes its open
// generation; enabling creates a new stream: new label (bumped by a
// millisecond if needed so that each StreamArn is new), new generation.
//
// ShardId is "shardId-<20-digit generation creation ms>-<4 hex
// generation><4 hex shard>": generation creation times grow strictly
// within a table, so ShardIds sort by generation then shard, which
// DescribeStream's ExclusiveStartShardId relies on.
// StartingSequenceNumber is the generation's start boundary (lower than
// any record of the shard, present for an empty shard, above the parent
// shard's EndingSequenceNumber); a closed shard has EndingSequenceNumber,
// the number of its last record, or StartingSequenceNumber when it never held
// any (shardEnd; the trim point keeps the last record's number once the purge
// has emptied the shard).
//
// # API
//
// Checked against DynamoDB Local (testdata/gen_oracle.py records 137
// steps, 100 compared by oracle_test.go with one shard per generation, as
// Local has). Where the ExtendDB suite measured another answer on Amazon
// DynamoDB, the service's is ours (decision D13): testdata/service lists the
// steps, service_test.go holds the rules.
//
// Every operation checks its members in the same order: what is missing or
// unreadable at all (StreamArn, iterator), the constraints of the API model
// together ("Value at 'limit' failed to satisfy constraint: ...", without the
// value), what the members mean together, the form of the StreamArn, and then
// the stream and the shard.
//
//   - ListStreams: tables by name, the streams of a table newest first.
//     LastEvaluatedStreamArn is the last stream of a page that holds Limit
//     streams, even when nothing follows.
//   - DescribeStream: StreamStatus is ENABLED or DISABLED (changes are
//     immediate, as with Local; ENABLING and DISABLING are never shown).
//     ShardFilter CHILD_SHARDS lists the children of a shard, without
//     Limit's upper bound; without Type or without ShardId it is a server
//     error, as on the service (checkDescribe).
//   - GetShardIterator: TRIM_HORIZON starts at the shard's trim point,
//     LATEST after every record committed before the request (read
//     version), AT_TIMESTAMP at the first record written at that
//     millisecond or later (firstSince), as LATEST when there is none.
//     AT/AFTER_SEQUENCE_NUMBER start at a number; one below the shard reads
//     from its first record, one past the end of a closed shard is its last
//     record for AT and nothing for AFTER (seek), one of another form is
//     "Invalid SequenceNumber for the shard". TrimmedDataAccessException
//     before the trim point. The iterator is "<StreamArn>|1|<base64>":
//     table ID, generation, shard, position and issue time, signed with
//     HMAC-SHA256 by the cell's key (shared by every API process through
//     FDB). It expires after 15 minutes (ExpiredIteratorException with an
//     empty message, as Local).
//   - GetRecords: up to Limit (1 000) records, whole records only; the one
//     that brings the page to 512 KB, counting the new item and 436 bytes
//     for each, is the last, and so is the one that reaches about 1 MB of
//     stored records. One read transaction with the descriptor, so a shard
//     seen closed is read to its true end; NextShardIterator is omitted once
//     a closed shard is exhausted, also in the response that returns its
//     last records. TrimmedDataAccessException for a position before the trim
//     point or a generation that expired. An iterator that names a stream of
//     another account is AccessDeniedException.
//
// Forms accepted beyond the canonical ones
// (tests/test_streams_sequence_number_form.py): a SequenceNumber with
// leading zeros, one leading '+' and decimal digits of any script below
// U+10000 (ParseSeq; its 21 to 40 characters counted as characters); an
// iterator with trailing '|' and its version written "001" or "+1". A
// StreamArn of 37 to 1024 characters that is not a stream ARN of this
// partition, service and region is "Invalid StreamArn" (ValidationException;
// Local answers ResourceNotFoundException; arnshape.go).
//
// # Purge (KindPurge, every minute)
//
// One table with streams per step. For each shard, if its oldest record
// is older than Config.Retention (24 h), a bisection over versionstamps
// (records are ordered by commit, hence by time) finds the first young
// record, everything before it goes with one ClearRange, and the trim
// point is recorded. Generations closed for more than the retention are
// cleared whole and removed from the state, and so are streams disabled
// for more than the retention. The last phase forgets the store entries of
// dropped tables, once their tombstone (if any) is older than the
// retention, with their records directory. The same step checks the split
// counters.
//
// OldestRecord(tr, table) returns the time of the oldest record still
// stored (first key of every shard of every generation, snapshot reads
// issued at once); its age minus the retention is how far the purge is
// behind (metric dynafdb_stream_purge_backlog_seconds).
//
// # Known differences
//
//   - DeleteTable keeps the streams readable, DISABLED, for the retention
//     (records.go: tombstone written by catalog.StreamHooks.OnDrop,
//     looked up by name and label, listed by ListStreams with a
//     TableName after the streams of a table recreated under the same
//     name), as DynamoDB Local does, except that the cell-wide ListStreams
//     leaves them out (Local lists them); during that time records older than the retention are not
//     trimmed shard by shard: everything goes at the end of the retention
//     (purge job, orphan phase). A table whose state predates records
//     directories (no State.Records) still loses its records with
//     DeleteTable.
//   - A GetRecords page counts the new item only when the record holds it
//     (NEW_IMAGE, NEW_AND_OLD_IMAGES). The service counts it for KEYS_ONLY and
//     OLD_IMAGE too; the stored record does not have its size.
//   - Sequence numbers are versionstamps: their magnitude is not the
//     service's, only their form and order are.
//   - Record times come from each API process's clock; the purge bisection
//     assumes they grow with the commit order (clock skew far below the
//     retention).
//
// # Several cells (package placement)
//
// WithStartElsewhere (placement.go): a ListStreams whose
// ExclusiveStartStreamArn may be held by another cell lists after that
// position (table name, label) instead of answering an empty page, and
// tells through a StartProbe whether this cell holds the start stream.
//
// # Moving a table between cells (package migrate)
//
// migrate.go: the records and boundaries are copied with their keys, the
// generation open at the fence is closed with the fence's versionstamp
// and a child generation opened (MoveInTx). Gen.SeqOffset (0 except for a
// generation opened by a move and the children of its splits, which
// inherit it) is added to the commit version of a
// generation's sequence numbers (DescribeStream, GetRecords, eventID) and
// subtracted from those given to GetShardIterator, so that sequence
// numbers keep growing along the lineage although the target cluster's
// versions may be lower (TestReviewSplitAfterMoveKeepsLineageOrder,
// TestSplitAfterMoveKeepsOffset, TestAutoSplitAfterMove). Numbers already
// handed out are never renumbered, as consumers checkpoint them: a split
// child persisted by an older binary under a moved parent keeps offset 0
// (that one parent-child edge goes backwards; its own children follow
// it), and an older split keeps its child's start (user version 0) below
// its parent's end (0xFFFF), the two ranges meeting within a commit that
// holds no record (TestOldStateSeqUnchanged). AcceptKeyTx makes a cell accept the iterators
// signed by the cell a table came from (decodeForeign, tried only when the
// cell's own key fails). LATEST on a closed shard starts after the
// shard's end boundary (the same as the read version in one cell; a
// copied generation holds another cluster's versionstamps).
package streams
