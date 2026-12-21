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
// them), the trim point of each shard, per-minute record counters for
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
// keys.StreamKey(T, gen, shard, record index, chunk) with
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
// ApproximateCreationDateTime is the request time rounded down to the
// minute, as DynamoDB Local does (the API model says "to the second").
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
// in order (TestKCLLineage). Disabling the stream closes its open
// generation; enabling creates a new stream: new label (bumped by a
// millisecond if needed so that each StreamArn is new), new generation.
//
// ShardId is "shardId-<20-digit generation creation ms>-<4 hex
// generation><4 hex shard>": generation creation times grow strictly
// within a table, so ShardIds sort by generation then shard, which
// DescribeStream's ExclusiveStartShardId relies on.
// StartingSequenceNumber is the generation's start boundary (lower than
// any record of the shard, present for an empty shard); a closed shard has
// EndingSequenceNumber, its end boundary.
//
// # API
//
// Checked against DynamoDB Local (testdata/gen_oracle.py records 137
// steps, 100 compared by oracle_test.go with one shard per generation, as
// Local has): validation messages and their order, response shapes, view
// types, record order, iterator types, closed shards, ListStreams paging.
//
//   - ListStreams pages like DynamoDB Local: pages follow the streams
//     oldest first (tables by name, then creation), each page is returned
//     newest first, LastEvaluatedStreamArn is the newest of the page.
//     Local orders all tables' streams by creation time; we order tables
//     by name.
//   - DescribeStream: StreamStatus is ENABLED or DISABLED (changes are
//     immediate, as with Local; ENABLING and DISABLING are never shown).
//     ShardFilter CHILD_SHARDS lists the children of a shard.
//   - GetShardIterator: TRIM_HORIZON starts at the shard's trim point,
//     LATEST after every record committed before the request (read
//     version), AT/AFTER_SEQUENCE_NUMBER at a sequence number within the
//     shard's boundaries ("Invalid SequenceNumber for the shard"
//     otherwise), TrimmedDataAccessException before the trim point. The
//     iterator is "<StreamArn>|1|<base64>": table ID, generation, shard,
//     position and issue time, signed with HMAC-SHA256 by the cell's key
//     (shared by every API process through FDB). It expires after 15
//     minutes (ExpiredIteratorException with an empty message, as Local).
//   - GetRecords: up to Limit (1 000) records and about 1 MB, whole
//     records only, in one read transaction with the descriptor, so a
//     shard seen closed is read to its true end; NextShardIterator is
//     omitted once a closed shard is exhausted, also in the response that
//     returns its last records. TrimmedDataAccessException for a position
//     before the trim point or a generation that expired.
//
// Where DynamoDB Local answers 500 (missing or unknown ShardIteratorType,
// a non-numeric or out of range SequenceNumber) we answer the model's
// ValidationException ("1 validation error detected: Value ... at
// 'shardIteratorType' ...", or MsgSeqNotInShard); wording unverified.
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
// dropped tables. The same step checks the split counters.
//
// OldestRecord(tr, table) returns the time of the oldest record still
// stored (first key of every shard of every generation, snapshot reads
// issued at once); its age minus the retention is how far the purge is
// behind (metric dynafdb_stream_purge_backlog_seconds).
//
// # Known differences
//
//   - DeleteTable drops the stream records with the table's key space (one
//     ClearRange); DynamoDB (and Local) keep the stream readable, DISABLED,
//     for 24 hours.
//   - ApproximateCreationDateTime is minute-rounded like Local.
//   - Record times come from each API process's clock; the purge bisection
//     assumes they grow with the commit order (clock skew far below the
//     retention).
package streams
