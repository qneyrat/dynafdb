// Package catalog stores table descriptors in FoundationDB, caches them,
// and implements the control plane: CreateTable, DescribeTable,
// UpdateTable, DeleteTable, ListTables, TagResource, UntagResource,
// ListTagsOfResource, DescribeLimits and DescribeEndpoints. It also
// stores the access keys used by SigV4.
//
// # Layout
//
// In the cell's "catalog" directory (tuple keys):
//
//	('t', name)                 descriptor (Table, JSON)
//	('id', tableID)             name
//	('v')                       catalog version (atomic add on every change)
//	('n', tableID, shard, 'c')  item count counter (16 shards, atomic add)
//	('n', tableID, shard, 'b')  item bytes counter
//	('cred', accessKeyID)       Credential (JSON)
//
// Each table gets a directory "tables"/<tableID> whose short prefix
// (directory layer allocator) is Table.Prefix: every key of the table
// (package keys) starts with it, and the data path never touches the
// directory layer. A table deleted and recreated gets a new ID and prefix.
//
// # Descriptor
//
// Table holds the name, ID, prefix, status, key schema and attribute
// definitions, LSIs and GSIs (Index: name, Num used in keys.LSIKey and
// keys.GSIKey, key schema, projection, status, backfilling flag, GSI
// throughput), billing mode and throughput, stream (enabled, view type,
// latest label), TTL (attribute, enabled), tags, deletion protection,
// table class, creation date, a Version incremented on every change, and
// Ext, a map of JSON blobs where other packages keep their own state
// (Table.SetExt / GetExt). Descriptors returned by the catalog are shared:
// Clone before changing one, or use Mutate.
//
// A GSI may have a multi-attribute key (up to MaxGSIHashKeys HASH then
// MaxGSIRangeKeys RANGE attributes): Index.Multi lists them, KeySchema
// keeps the first HASH and first RANGE attribute, and HashAttrs,
// RangeAttrs, KeyNames and IsKeyAttr cover both forms (descriptors without
// Multi read as before). parseGSIKeySchema checks a GSI KeySchema in
// DynamoDB Local's order (testdata/gen_mgsi_oracle.py, 58 CreateTable
// requests): length 8, then per element name, name length, key type and a
// repeated name ("Two keys can not have the same name"), then no HASH, key
// order, "Too many partition keys. GSI can have at most 4 partition keys",
// "Too many sort keys. GSI can have at most 4 sort keys", then attributes
// not defined. The table and LSI key schemas keep their rules. DynamoDB
// Local accepts and stores another KeyType than HASH or RANGE in a GSI key;
// we answer the real service's enum error (wording unverified).
//
// ARNs: arn:aws:dynamodb:<Region>:<Account>:table/<name>, /index/<name>,
// /stream/<label> (Config.Region, Config.Account).
//
// # Cache and invalidation
//
// Table(tr, name) is the data path lookup: it reads FDB's metadata version
// (\xff/metadataVersion) with a snapshot read, which costs nothing (it
// comes with the read version) and conflicts with nothing. When it has not
// moved, the cached descriptor is used. The key is global to the cluster
// and moves on any catalog change of any cell (and on other agents' test
// runs), so a moved metadata version only means "maybe stale": the catalog
// version ('v') of this cell is read next, and the cache is dropped only
// when it moved. Every change (Save) bumps both, at commit. In a
// read-write transaction Table also adds a read conflict on the
// descriptor's key: a write racing with an UpdateTable or DeleteTable of
// the same table retries with the new descriptor. CacheStats counts the
// lookups served from the cache (Hits), from the cache after reading the
// cell's version (Revalidated) and from FDB (Misses), for metrics.
//
// Mutate(ctx, name, fn) and MutateTx(tr, name, fn) change a descriptor
// (UpdateTimeToLive, stream state, index status at the end of a
// backfill). Save bumps the metadata version, after which the transaction
// must not read it (FDB error 1036): do lookups first.
//
// # Idempotent control plane (decision D11)
//
// A control plane change replayed after commit_unknown_result (or a
// timeout while committing) must answer like the first attempt, not
// "Table already has an enabled stream" or "Index is being created", and
// must not apply twice (a stream split would double twice). RunMarked(ctx,
// c, t0, fn) runs fn with an fdbx idempotency marker in the table's key
// space (keys.MarkerKey(t0.Prefix, fresh UUID)), storing the JSON of the
// result; the engine's marker GC job clears it after 10 minutes. It
// serves UpdateTable (capacity, billing, streams, GSI create, delete and
// update, deletion protection, table class), TagResource, UntagResource
// and Mutate (streams.Service.Split among others); the table is looked up
// first and fn checks that its ID did not change. CreateTable is
// idempotent by its table ID (chosen before the loop: finding its own ID
// means its commit happened), DeleteTable by remembering the table it
// marked. UpdateTimeToLive has its own marker (package ttl).
//
// # Statuses
//
// A table restored by package backup is created CREATING (CreateTx, from a
// descriptor validated by ValidateCreate, the CreateTable rules) and set
// ACTIVE by the restore job (MutateTx); meanwhile the data plane answers
// ResourceNotFoundException, DeleteTable and UpdateTable
// ResourceInUseException MsgTableBeingCreated (wording not verified).
// Describe hooks (AddDescribeHook) let that package add RestoreSummary and
// SSEDescription, and its drop guard (SetDropGuard) keeps a DELETING table
// whose on-demand backup is still being copied: DropTx then leaves it
// DELETING, and the backup package drops it at the end of the copy.
//
// A table is ACTIVE at creation, like DynamoDB Local. DeleteTable marks it
// DELETING (and enqueues a KindDropTable job when Catalog.Jobs is set),
// answers with the DELETING description, then drops it in a second
// transaction: directory removal (one ClearRange of the whole prefix),
// counters and descriptor. If the process dies in between, a worker
// running DropTableHandler finishes it; the name stays taken until then.
// The drop transaction first calls StreamHooks.OnDrop (the streams package
// keeps the table's streams readable for 24 hours). Data plane operations
// treat a DELETING table as missing.
//
// A table ARN ("arn:<partition>:dynamodb:<region>:<account>:table/<name>")
// is accepted in place of TableName (tablearn.go). On the control plane
// (ControlTableName; BackupTableName for package backup, which checks the
// region earlier) it must be one of this deployment: another account is an
// AccessDeniedException, another region a ValidationException. The item
// operations (ResolveTableName, CheckRequestTableName, through
// engine.TableForRequest) check its form only. A missing table is NotFound()
// on the data plane and TableNotFound(name), which names it, on the control
// plane.
//
// UpdateTable applies its change at once. Its answer says TableStatus
// UPDATING, with the warm throughput from before, for a change the service
// applies in the background (capacity, billing mode, table class, stream,
// GSI: updateAnswer); the next DescribeTable says ACTIVE, except while a GSI
// is allocated or deleted. There is no time during which another change is
// refused.
//
// StreamHooks (SetStreamHooks) let the streams package follow the stream
// specification: OnChange runs in the CreateTable transaction of a table
// created with a stream and in the UpdateTable transaction that enables or
// disables it, before the descriptor is saved.
//
// A GSI added by UpdateTable is CREATING (Backfilling false) until the
// index package's hook (SetIndexHooks: OnCreate enqueues the backfill,
// which sets Backfilling, then ACTIVE through MutateTx). A deleted GSI is
// removed from the descriptor and its key space cleared with one
// ClearRange in the same transaction; OnDelete is then called, and the
// index package puts it back as DELETING until its drop job removes it.
// RemoveGSI (admin.go) does the same removal without the hook, for
// operator tools (index.Abort).
//
// # Validation
//
// CreateTable, UpdateTable, DeleteTable, DescribeTable and ListTables answer
// as Amazon DynamoDB (decision D13): order and messages are those measured
// by the ExtendDB suite. The table's name, the tags and the table class come
// first, then the API model's constraints of every member, reported together
// (members.go, at most ten), then the service's own sentences: validateCreate
// (validate.go), checkUpdate (updaterules.go, before the table is read) and
// applyUpdate. keyrules.go holds the key schemas and the order of the names
// in their messages, tagrules.go the grammar of tags, warm.go the warm
// throughput.
//
// testdata/gen_oracle.py records 91 CreateTable requests and a 40-step
// UpdateTable/DeleteTable sequence on DynamoDB Local, replayed by
// oracle_test.go (descriptions compared field by field, dates and IDs aside,
// with Region "ddblocal" so ARNs match). Where the service answers something
// else, testdata/service holds its answer.
//
// What dynafdb does not have is refused, after every check of the service
// (so that a malformed request gets the service's answer): ResourcePolicy,
// VectorIndexes, VectorIndexUpdates and an SSESpecification with a
// KMSMasterKeyId. The restores (package backup) and ImportTable refuse the
// same. Accepted without the effect the service gives them:
//
//   - SSESpecification Enabled is kept and shown as SSEDescription (ENABLED,
//     KMS). It encrypts nothing: encryption at rest is that of the disks,
//     the same for every table (decision D12).
//   - WarmThroughput is checked, kept (the highest value asked or reached)
//     and shown; nothing is provisioned for it.
//   - TableClass, ProvisionedThroughput and OnDemandThroughput are kept and
//     shown; docs/dev.md says what throttling uses.
//   - CreateTable drops GlobalTableSourceArn and
//     GlobalTableSettingsReplicationMode. Without a region group (decision
//     D15) UpdateTable drops ReplicaUpdates, MultiRegionConsistency,
//     GlobalTableWitnessUpdates, DisassociationProtectionEnabled and
//     GlobalTableSettingsReplicationMode, as DynamoDB Local does.
//
// TestNoMemberIsDroppedSilently fails for a member of the two requests that
// is in none of these cases.
//
// Other differences with DynamoDB Local or the service:
//
//   - DescribeTable includes TableId (as the real service).
//   - DeleteTable answers TableStatus DELETING (Local: ACTIVE), without the
//     members the service leaves out then (key schema, indexes, ...).
//   - A table is ACTIVE when CreateTable answers; the service says CREATING.
//   - Tagging and DescribeEndpoints are not implemented by DynamoDB Local
//     ("Tagging is not currently supported in DynamoDB Local.").
//     DescribeEndpoints answers the address the client used, unless
//     Config.Endpoint gives another.
//   - Index ItemCount and IndexSizeBytes are always 0 (Local counts them).
//   - ItemCount and TableSizeBytes are exact and live (counters updated by
//     every write), like DynamoDB Local; the real service refreshes them
//     about every six hours.
//
// # Credentials
//
// CreateCredential, ListCredentials, SetCredentialDisabled and
// DeleteCredential manage access keys ("DYNA" + 16 characters, 40-character
// secret). Credentials() is the sigv4.CredentialStore of the server; it
// caches each key for 10 s, so a disabled key may keep working that long.
//
// # Several cells (package placement)
//
// SetCreateGuard installs a check run in every table creation transaction
// (CreateTable, CreateTx: restores and imports) once the name is free in
// the cell, before the descriptor is saved (placement.go). Package
// placement refuses a creation without a live binding of the name to the
// cell and stamps the binding's epoch in Ext["placement"]. Without a guard
// (one cell) nothing changes.
//
// # Global tables (package globaltables)
//
// globaltables.go: SetUpdateHook lets package globaltables take over an
// UpdateTable with global tables members (after checkUpdate, before
// the lookup);
// SetDeleteHook runs in the DeleteTable transaction (a STRONG replica is
// refused, an MREC replica leaves its group); CreateTableAs is CreateTable
// with an ID chosen by the caller (idempotent for a job) and a callback on
// the new descriptor; EnableStreamTx enables a stream inside a
// transaction, stream hooks included. UpdateTableID (update.go) is
// UpdateTable bound to a table ID, with an optional check of the
// descriptor, both in the update's transaction: the inter-region
// update-table never changes a table dropped and created again under the
// name since the caller described it. Without hooks (no region group, the
// default) nothing changes.
//
// # Moving a table between cells (package migrate)
//
// migrate.go: AllocPrefixTx allocates a table's prefix without a
// descriptor (the copy fills it invisibly), PublishTx saves a descriptor
// whose prefix exists (create guard included), FenceTx takes a
// descriptor out of ('t', name) while keeping its prefix, counters and ID
// record (every data plane transaction reads the descriptor with a
// conflict, so nothing writes the table after that commit),
// ClearMovedTx removes what a table left in a cell, PrefixExists finds a
// remnant. Single-cell deployments never call them.
package catalog
