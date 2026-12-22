// Package mrec replicates the items of MREC (multi-Region eventually
// consistent: 2019.11.21 EVENTUAL) and 2017.11.29 global tables between
// the regions of a group: the Replicator backend of package globaltables
// (P6, decision D22; spec docs/global-tables.md §8 and §15). The control
// plane (replica lifecycle, states, DescribeTable) stays in globaltables;
// this package owns everything about items.
//
// # Versions: hybrid logical clock, last writer wins
//
// Every write of a replicated table (a global table with another replica)
// gets a Stamp: an HLC value (Unix ms << 16 | 16-bit counter, Clock: one
// per process, never going back, above every value received) and the
// region that wrote it. Versions are totally ordered by (HLC, region): the
// greater wins, on the whole item (no merge of attributes), and a tie on
// the HLC is broken by the region name, deterministically. The stamp is
// stored next to the item, under the table prefix ('v' + the item's key
// components, keys.TagVersion), outside the item: never returned, never
// counted in the item size, ItemCount or TableSizeBytes, invisible to
// every reader of the item space (Scan, Query, backups, exports, index
// backfills). An item written before its table became global has no stamp
// (zero: it loses against any replicated version).
//
// A local write gets max(Clock.Now, stored stamp + 1): it reads the stored
// stamp in its transaction (started in parallel with the item's own read,
// engine.Prefetcher), so whatever the process and its clock skew, a local
// write is newer than every version this region holds for the item: an
// overwrite always wins over what it overwrote (else a region with a slow
// clock would keep its write locally while the others ignore it as older:
// permanent divergence, TestLocalWriteAfterRemote), and a region never
// gives one item the same HLC twice. A deletion is a version like any
// other: its stamp stays as a tombstone (Deleted, with Service for a TTL
// deletion), indexed by deletion time ('z') for its collection.
//
// Conditions (ConditionExpression, transactions) are evaluated on the
// local version, as DynamoDB says: two attribute_not_exists in two
// regions both succeed, one version survives, no error is sent (E4).
// Transactions are atomic in their region only; another region may see
// part of one (E5). A strongly consistent read returns the latest version
// present in its region.
//
// # Outbox and shipping
//
// The hook (hook.go, a mutation hook of the region's engine, registered
// by BindCell) also appends the item's key to the table's outbox ('r'
// 'j': 16 shards by partition hash, versionstamped keys, value = write
// time and key) and bumps the shard's tick (atomic add). A replicated
// write (engine Origin.Op OriginOp) keeps the stamp it applies and writes
// no outbox entry: it is never replicated again (E10, no echo). One link
// per (table, other region) ships the outbox from this region (Run, the
// supervisor of the worker role; one process per link under a lease,
// renewed by its commits, taken over when it expires: E8). A shipment
// reads, at one read version, up to 64 entries per shard after the link's
// cursors and the CURRENT version (stamp and item) of each key written,
// sends them (inter-region operation mrec-apply, signed by package
// globaltables, at most 1 MiB of items), then commits the new cursors
// under the lease. Several writes of a key between two shipments are sent
// once, as the latest: allowed by the service ("may be merged into a
// single write"); the order per item is kept (one key stays in one shard,
// its versions only grow: E9). A key's current version is sent whatever
// its origin (when a local write was overwritten by a replicated one
// before the shipment, the target receives its own version back and
// ignores it as stale): skipping the target's own versions would starve a
// replica created again (TestReplicaRecreated). An idle link waits on a watch of the 16 ticks
// (set in a transaction that first checks that nothing is pending), so a
// write is shipped within milliseconds without polling.
//
// The destination applies a shipment by chunks of 32 versions in parallel
// transactions (a conflict with a local write retries its chunk only): a
// version older than, or the same as, the stored stamp is ignored
// ("stale": a replay changes nothing, so delivery is at least once and
// order across shipments does not matter), a newer one is written through
// engine.Apply, so the destination's indexes, TTL entries, counters and
// stream see it like any write (its stream holds the replicated writes:
// "each global table produces an independent stream based on all its
// writes, regardless of the origination point"). The capacity of applied
// writes is charged to the destination's throttling (debt, never
// refused: the replication never slows down; the destination's clients
// get throttled instead). The sender advances its cursors only once every
// chunk succeeded; entries every link has shipped are trimmed.
//
// Transport: the inter-region HTTP API of package globaltables (HMAC of
// the group secret), not a direct client of the remote FoundationDB
// cluster: a region only knows its peers by -peer-regions URLs, a remote
// FDB client would need to reach every process of the remote cluster
// across the WAN and to hold transactions open over it, and applying in
// the destination's own process charges its throttling and runs its hooks.
//
// # New replica: backfill and catch-up
//
// Start (called by the replica creation job, in the region that received
// the UpdateTable) creates the link in phase start, then asks every other
// region of the group that accepts writes to pin its own link to the new
// replica (mrec-link: cursors of its slowest existing link), and only then
// begins the backfill: a fuzzy copy of the table by pages of items with
// their stamps (phase backfill, ReplicaStatusPercentProgress from the
// partition hash reached), followed by the outbox from the cursors taken
// when the link was created (phase live). Last writer wins makes the copy
// and the catch-up commute. The pins close the third-region gap: a write
// of region B that reached this region after the copy read its key is
// shipped to the new replica by B's pinned link (TestThirdRegionJoin fails
// without them). The replica is ready (ACTIVE) once its link found the
// outbox empty. This is the migration's method (copy then journal
// catch-up, internal/migrate), over the inter-region API: migrate's
// machinery needs both cells in one process. The supervisor creates a
// link for every other replica of the state, CREATING ones included (a
// link must exist before the outbox entries it needs can be trimmed: a
// replica created at the same time as another receives that one's first
// writes through it), from the cursors of the slowest existing link or
// the start of the outbox; it drops the links of regions that left the
// state (unless pinned), so that a replica created there again starts
// from a backfill. Start recognizes a link left from an earlier replica
// of the target region (Since of the replica in the state) and restarts
// it as a backfill (TestReplicaRecreated, both from the deleting region
// and from another one). 2017 groups get their links the same way.
// Stop drops a link; Drain waits until the entries committed before its
// first call are shipped (Disassociate). A table that is no longer global
// loses its stamps, tombstones and outbox (cleanup, in a transaction that
// checks the descriptor).
//
// A region down or unreachable: its links stop advancing, the outboxes
// keep everything for it, and it catches up both ways when it comes back
// (TestConvergence, test/mrec). The outbox of a region that never comes
// back grows until its replica is deleted (DynamoDB turns a replica
// unreachable for 20 hours into REGION_DISABLED, then removes it; dynafdb
// does not: open point).
//
// # Tombstones and resurrection
//
// A tombstone is collected TombstoneHorizon (default 24 h,
// -mrec-tombstone-horizon) after the deletion (gc.go, one collector per
// table under lease). Until then an older write arriving late loses
// against it (E3). After it, such a write is applied as new: an item
// deleted everywhere comes back if a region still holds an older write of
// it unshipped for longer than the horizon (a region partitioned, or its
// replicator stopped, for a day). TestTombstones shows both. The horizon
// must therefore exceed the longest replication outage. DynamoDB bounds
// the same risk differently: a replica unreachable for 20 hours is
// REGION_DISABLED and leaves the group (MREC: it becomes a regional
// table), so no write older than that is ever replicated; dynafdb has no
// such ejection yet, and no low-water mark of what every region has
// acknowledged (which would make the collection exact): both are open.
//
// # Known limits (open)
//
//   - A replica deleted (or disassociated with DisassociationMode NOW)
//     while its outbox still holds versions shipped to some regions and
//     not to others leaves those regions different for the keys concerned
//     until they are written again: no region forwards another's versions
//     and there is no anti-entropy pass.
//   - A tombstone collected before a lagging link shipped the deletion: the
//     outbox entry finds no stamp and sends nothing, so the item stays in
//     that region (the second face of the horizon, with resurrection).
//   - Observe has no bound: a peer with a clock far in the future drags
//     every region's HLC forward (its writes then win every conflict until
//     the physical clocks catch up).
//   - ReplicationLatency subtracts the source's HLC (its clock) from the
//     destination's clock (skew included), and its source label is the
//     region that shipped, not always the one that wrote.
//   - The supervisor reads every table descriptor of the cell each
//     ScanEvery, and an idle link holds 16 watches (FDB's default limit is
//     10 000 per database handle): fine for hundreds of global tables, not
//     measured beyond.
//   - Creation waits for every writing region to pin its link: a peer down
//     during Start delays the creation (retried at every step of its job).
//
// # TTL, streams, versions
//
//   - 2019: a TTL deletion (engine Origin.Service) is replicated like any
//     deletion; its tombstone is marked Service and the destination applies
//     it as a service write (its stream record has the service identity).
//     Both regions' sweeps may delete an expired item: the tombstones
//     converge (E6). 2017: TTL deletions stay local (not replicated: no
//     outbox entry, and a Service tombstone found as the current version
//     of a key written earlier is not sent either), so the regions of a
//     2017 group may differ by design (TestLegacy2017).
//   - The TTL setting itself is not synchronized (control plane, CP13:
//     open), nor are the other synchronized settings.
//   - 2017 aws:rep:updatetime / updateregion / deleting attributes are not
//     written (CP22: open); 2017 groups replicate as 2019 does otherwise.
//   - ReplicationLatency: histogram dynafdb_replication_latency_seconds
//     {source,destination} in the destination (time from the HLC's physical
//     part to the application; backfill excluded), with the applied, stale,
//     shipped and pending series (metrics.go). DescribeTable has no lag
//     member (the service exposes it in CloudWatch only); Lag returns the
//     link's last measured backlog.
//
// # Costs (docs/global-tables.md §15 for the measures)
//
// Per local write of a replicated table: one more read (the stamp, in
// parallel with the item), three more mutations (stamp, outbox entry,
// tick), and the stream records of NEW_AND_OLD_IMAGES that MREC requires.
// Per replicated write in each destination: a write of the item with its
// indexes and stream, and its stamp. Per shipment in the source: one read
// transaction, one commit of the cursors.
//
// # Verification
//
// Config.Audit (-mrec-audit) records every local write (stamp and image)
// in the table; ReadAudit and the inter-region operation mrec-dump (with
// Dump of the items and stamps) let a checker verify that every region
// holds, for each item, the write of greatest stamp among all the writes
// made anywhere: the Go tests (helpers_test.go checkLWW) and test/mrec
// (three deployments, scripts/dev-mrec).
package mrec
