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
// the same table retries with the new descriptor.
//
// Mutate(ctx, name, fn) and MutateTx(tr, name, fn) change a descriptor
// (UpdateTimeToLive, stream state, index status at the end of a
// backfill). Save bumps the metadata version, after which the transaction
// must not read it (FDB error 1036): do lookups first.
//
// # Statuses
//
// A table is ACTIVE at creation, like DynamoDB Local. DeleteTable marks it
// DELETING (and enqueues a KindDropTable job when Catalog.Jobs is set),
// answers with the DELETING description, then drops it in a second
// transaction: directory removal (one ClearRange of the whole prefix),
// counters and descriptor. If the process dies in between, a worker
// running DropTableHandler finishes it; the name stays taken until then.
// Data plane operations treat a DELETING table as missing.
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
//
// # Validation
//
// CreateTable, UpdateTable, DeleteTable, DescribeTable and ListTables
// follow DynamoDB Local's checks, order and messages: testdata/gen_oracle.py
// records 91 CreateTable requests and a 40-step UpdateTable/DeleteTable
// sequence, replayed by oracle_test.go (descriptions compared field by
// field, dates and IDs aside, with Region "ddblocal" so ARNs match).
// Where DynamoDB Local fails (500) or accepts garbage (unknown BillingMode,
// StreamViewType, TableClass) we answer the real
// service's enum ValidationException "1 validation error detected: Value
// 'X' at 'member' failed to satisfy constraint: Member must satisfy enum
// value set: [...]" (wording not verified, no access to the real service).
//
// Other deliberate differences with DynamoDB Local:
//
//   - DescribeTable includes TableId (as the real service).
//   - DeleteTable answers TableStatus DELETING (Local: ACTIVE).
//   - ProvisionedThroughput given with PAY_PER_REQUEST is ignored, as
//     DynamoDB Local does; the real service rejects it.
//   - Tagging and DescribeEndpoints are not implemented by DynamoDB Local
//     ("Tagging is not currently supported in DynamoDB Local."); ours
//     follow the API model, messages unverified. Tag keys must be 1 to 128
//     characters, values at most 256, 50 tags per table.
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
package catalog
