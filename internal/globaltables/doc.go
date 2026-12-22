// Package globaltables is the control plane of DynamoDB global tables (P6):
// the eight operations CreateGlobalTable, UpdateGlobalTable,
// DescribeGlobalTable, ListGlobalTables, DescribeGlobalTableSettings,
// UpdateGlobalTableSettings, DescribeTableReplicaAutoScaling,
// UpdateTableReplicaAutoScaling, UpdateTable ReplicaUpdates /
// MultiRegionConsistency / GlobalTableWitnessUpdates /
// DisassociationProtectionEnabled, the global members of DescribeTable,
// and the multi-Region strong consistency (MRSC) mode. Specification:
// docs/global-tables.md (validation order and messages are dynafdb's,
// not verified: no source gives them); decisions D15 and D18.
//
// # Default mode
//
// Without a region group (no peer region: Config.Enabled false, the
// default of cmd/dynafdb) nothing of this package runs: internal/server
// answers the eight operations UnknownOperationException before reading
// the body, no catalog hook is installed, DescribeTable has no global
// member. That is DynamoDB Local's behaviour (decision D15), kept so that
// the single-cell mode and the reference conformance stay unchanged.
//
// # Regions
//
// A deployment is one region (catalog Region, -region). A region group
// (Config) lists the peer regions with the base URL of their dynafdb
// listener, a shared secret for the inter-region API (peer.go: HMAC-SHA256
// of op, caller region, date and body hash; ±5 min; idempotent operations,
// so a replay changes nothing; TLS is the network's business), and for
// MRSC the multi-region cell (MRSCConfig: its name, the regions that serve
// it, the witness region). A region serves its own cell (Role Regional:
// regional tables, MREC and 2017 replicas) and, with an MRSCConfig, the
// multi-region cell (Role Strong), one FoundationDB multi-region cluster
// served by the pods of every serving region, each with its datacenter ID
// (-fdb-datacenter-id: reads go to the local DC's storage servers;
// docs/multi-region.md). Global tables need a single-cell deployment (no
// placement router yet).
//
// The Front (front.go) is the region's HTTP handler: the inter-region API
// under PathPrefix, and the DynamoDB API routed to one of the two cells. A
// table goes to the multi-region cell when it is one this region serves
// there (State.VisibleTo); the set is re-read every RefreshEvery, after
// this region's own changes, on a peer's refresh call, before every
// CreateTable, and after a ResourceNotFoundException (the request is then
// replayed in the other cell: nothing ran where the table is not).
// ListTables merges both cells. A request on tables of both cells is
// refused (MsgMixed), transactions excepted (refused as MRSC).
//
// # MRSC (STRONG), decision D18
//
// A STRONG table lives in the multi-region cell; its replicas are regions
// serving that cell; its State (replicas, witness) is stored once, in its
// descriptor there, and every region reads the same one. FoundationDB
// gives what the lab measured (docs/multi-region.md): one sequencer in the
// active region, commits made durable in the satellite before they are
// acknowledged, a read version from the active region for every
// transaction, so that a strongly consistent read from any region sees the
// last acknowledged write (the remote storage waits for the version), and
// a conditional write is evaluated on the last version. Writes from any
// region (the FDB client sends them to the active region). Two concurrent
// writes of one item conflict in FDB and are retried by the transaction
// loop as within a region: ReplicatedWriteConflictException is never sent
// (there is no second writer to conflict with). Not supported, refused
// before anything runs (Attachment.Admit): TransactWriteItems,
// TransactGetItems, ExecuteTransaction, UpdateTimeToLive enabling,
// DeleteTable of a replica; LSIs and TTL refuse the conversion.
//
// Conversion: UpdateTable ReplicaUpdates Create (+ a witness, or two
// Creates: three participants, MRSCParticipants) MultiRegionConsistency
// STRONG. For a table of the region's own cell, the table is created again
// in the multi-region cell (convert.go): only an EMPTY table can be
// converted (items would have to move between cells: the migration's
// business, not available yet; MsgStrongNotEmpty). A table of the
// multi-region cell owned by the region (State.Owner: a STRONG table whose
// other participants were removed) converts in place, items included.
// Removing the other participants (all together) leaves the table, items
// included, in the multi-region cell, owned by the region of the request,
// invisible to the others.
//
// # MREC (EVENTUAL)
//
// An MREC table has one table per region, each in its region's own cell,
// with its own copy of the State; the region that changes the group pushes
// the new state to the others (put-state). A replica Create is a job
// (jobs.go, KindReplica, enqueued in the UpdateTable transaction with its
// D11 marker): the replica table is created in its region (create-replica:
// same keys, indexes, capacity, class; stream NEW_AND_OLD_IMAGES, enabled
// on the source too), then the Replicator fills it and keeps it in sync
// (Start, Progress until Ready), and only then is the replica ACTIVE and
// the table back to ACTIVE. Delete drops the replica table in its region;
// Disassociate drains (Replicator.Drain) and makes the local table
// regional; DeleteTable of a replica makes it leave the group.
//
// The items are the Replicator's (replicator.go: backfill, catch-up from
// the stream records, conflicts, lag). This package ships only
// NoReplication, the EMPTY backend: replica tables are created and the
// control plane works end to end, but NO item is replicated, and
// DescribeTable says so on every remote replica (MsgNotReplicating). The
// MREC replicator is package mrec (decision D22), cmd/dynafdb's backend
// unless -mrec=false; a Replicator that also implements BindCell is bound
// to the region's cell by internal/server. Extension points it uses
// (extension.go): Service.HandleInternal (more inter-region operations,
// signed and verified like these), Service.CallPeer (calls with a bound
// of the caller's), NewPeerError, PeerError.
//
// 2017.11.29 (legacy.go): CreateGlobalTable joins existing empty tables
// (same keys, indexes, write capacity, NEW_AND_OLD_IMAGES stream) under one
// group; UpdateGlobalTable adds or removes members (a removed table stays,
// regional); DescribeGlobalTableSettings / UpdateGlobalTableSettings read
// and apply capacities in every member region (autoscaling members are
// accepted, not applied). aws:rep:* attributes are not written.
//
// # Known differences and open points
//
//   - Every validation message and order is dynafdb's (NOT VERIFIED).
//   - Group state pushes are best effort: a region unreachable when a
//     change completes keeps its previous view (no periodic
//     reconciliation yet). Two regions changing one group at once: the
//     last push wins in each region.
//   - Between the regional fence and the creation in the multi-region cell
//     (one transaction there), requests on a table being converted get
//     ResourceNotFoundException.
//   - The multi-region cell's server has no metrics of its own (its
//     requests are counted by the front's protocol metrics).
//   - ListStreams, ListBackups, ListExports and ListImports without a
//     table name list the region's own cell only.
//   - Synchronized settings of MREC replicas (GSI changes, capacity, TTL)
//     are not propagated by UpdateTable yet; UpdateGlobalTableSettings
//     does it for 2017 tables.
package globaltables
