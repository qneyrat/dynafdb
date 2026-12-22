// Package throttle limits the read and write capacity units requests
// consume, per table and per GSI, as DynamoDB does in provisioned and
// on-demand modes (decision D9: throttling lives in our layer, FDB tag
// quotas are gone in 8.0). The server enables it with
// server.Config.Throttle (the binary's -throttle, on by default; off in
// scripts/dev-serve so answers stay comparable with DynamoDB Local, which
// never throttles).
//
// # Buckets
//
// Each throttled resource has a token bucket (capacity.Bucket) of
// capacity units:
//
//   - provisioned table: reads at ReadCapacityUnits, writes at
//     WriteCapacityUnits per second; LSIs consume the table's units;
//   - provisioned GSI: its own read and write buckets; a write to the
//     table is refused when any GSI's write bucket is empty (GSI back
//     pressure), a Query or Scan with IndexName uses the GSI's read
//     bucket;
//   - on-demand table or GSI: a bucket only when OnDemandThroughput sets
//     a maximum (absent, 0 or -1: none), plus the per-table account quota
//     (40,000 RRU and WRU per second by default, the table and its GSIs
//     together; Config.AccountTableMax).
//
// A bucket keeps up to BurstSeconds (300 s, as DynamoDB) of unused
// capacity and starts with InitialSeconds (1 s): a pod that starts or
// joins does not mint a 5-minute burst. A table's buckets are keyed by its
// ID (a table dropped and recreated starts afresh) and forgotten after 10
// minutes without requests.
//
// # Admission
//
// The server's interceptor (internal/server/throttle.go, InterceptAdmit)
// calls Admit before the handler (AdmitStatement for ExecuteStatement,
// AdmitStatements for ExecuteTransaction, from the statements' tables):
// a request is refused while one of the
// buckets it uses is at or below zero. An admitted request reserves its
// minimum cost (1 write unit, 0.5 read unit) on its main bucket; After,
// Settle debits what it really consumed (server.Call.Capacity, recorded by
// the engine whatever ReturnConsumedCapacity) and releases the
// reservation. The real cost is only known afterwards, so a bucket may go
// below zero (a 400 KB write admitted with 1 unit left): the debt is paid
// by the refill before anything else is admitted, as DynamoDB lets a
// bucket go negative. Over a long run the admitted rate is the provisioned
// rate whatever the request sizes.
//
// Errors (DynamoDB Local never throttles, so no message comes from the
// oracle; sources in errors.go):
//
//   - provisioned: ProvisionedThroughputExceededException, MsgTable or,
//     for a GSI, MsgIndexWrite (write) and MsgIndexRead (Query/Scan), with
//     ThrottlingReasons [{reason, resource}] (TableWriteProvisionedThroughputExceeded,
//     IndexReadProvisionedThroughputExceeded..., resource the table or
//     index ARN);
//   - on-demand maximum: ThrottlingException MsgMaxOnDemand, reason
//     ...MaxOnDemandThroughputExceeded; account quota: ThrottlingException
//     MsgAccount, reason TableReadAccountLimitExceeded or
//     TableWriteAccountLimitExceeded. The member is throttlingReasons
//     (lowercase) on ThrottlingException, as in the service model;
//   - TransactWriteItems and TransactGetItems: TransactionCanceledException,
//     reason ProvisionedThroughputExceeded (ThrottlingError for on-demand
//     limits) for the items of the refused tables, None for the others.
//     The model also lists ProvisionedThroughputExceededException for
//     these operations; which one the service sends is not verified.
//
// BatchGetItem and BatchWriteItem are never refused by the interceptor:
// it puts the request's Ticket in the context as a capacity.Gate, and the
// engine, after validating the whole request, asks it table by table how
// many requests may run (estimates: WriteUnits of each item put or key
// deleted, 0.5 or 1 per key read). The leading requests that fit in what
// the bucket holds run (at least one while it is above zero), the others
// go to UnprocessedItems / UnprocessedKeys; when no table admits anything,
// the request fails with the first table's error, as the BatchWriteItem
// documentation of the service model says ("If BatchWriteItem cannot
// process any items due to throttling (...), it returns a
// ProvisionedThroughputExceededException or a ThrottlingException").
//
// Not throttled: control plane operations, DynamoDB Streams, tables that
// do not exist or are not ACTIVE/UPDATING (the handler answers), requests
// whose table lookup failed (fail open, logged).
//
// # Pods
//
// Every API pod's limiter writes a heartbeat in the cell's "throttle"
// directory every Heartbeat (1 s): ('pod', PodID) = {read version, per
// resource its smoothed consumption, whether it refused requests in the
// last two heartbeats (constrained), the resource's rate, and the version
// of the allocation it applied}. FDB read versions advance about 1,000,000
// per second, so liveness (PodTTL, 5 s) needs no synchronised clocks; a
// pod stopping cleanly removes its key (the binary waits for it), a dead
// one expires, and keys dead for 4 × PodTTL are cleared by the others.
// Start waits for the first heartbeat, so a pod knows the others before it
// serves.
//
// Each pod refills its buckets at rate × share. The live pod with the
// smallest ID is the leader: at its heartbeat it computes, for every
// resource some pod published, max-min fair shares (allocate): an
// unconstrained pod gets what it consumes plus 20 % and 1 % of the rate,
// constrained pods share the rest equally, what nobody needs is spread
// equally; it writes them in ('alloc') with a version number, and the
// others read it at their heartbeat. A resource nobody published is
// shared equally (1/N). Shares never sum above 1, whatever the order of
// the heartbeats: the leader publishes a new version only once every live
// pod acknowledged the current one, and in a new version a share goes
// down at once but up only into what the current version leaves
// unallocated (TestPodsShareInvariant). Moving capacity from one pod to
// another thus takes two versions, two to three heartbeats. The same tick
// reloads the limits of the tables in use (Catalog.Lookup: free when
// nothing changed), so an UpdateTable served by another pod applies within
// one heartbeat; the pod that served it reloads at once (Refresh).
//
// Measured (TestThrottlePrecision, 2 pods, 200 WCU, 1 KB writes, 30 s
// after a 3 s warm-up): admitted / provisioned 1.000 with clients split
// 8/8, 1.000 split 14/2 (both pods constrained: half each), 0.990 with
// every client on one pod (the idle pod keeps 1 %); 1.001, 1.030 and 0.970
// counting the warm-up (1 s of initial capacity per pod, and the shift of
// the shares).
//
// This is an approximation, in the spirit of DynamoDB's adaptive
// capacity, not an exact global limit:
//
//   - when the demand moves between pods, the new owner waits two to three
//     heartbeats for its share; a pod that joins (scale-up, rolling
//     restart) refuses every resource already allocated until the leader
//     gives it a share, two to three heartbeats (its refusals mark it
//     constrained; TestPodsJoin), and so do all pods for a while when they
//     all restart at once (the stored allocation names the old pod IDs);
//     an existing pod still counts N-1 pods for resources nobody published
//     until its next heartbeat;
//   - constrained pods get equal shares, not shares proportional to what
//     they would consume (unknown once refused);
//   - the 1 % headroom of idle pods is capacity nobody uses while the
//     demand is skewed;
//   - each pod's burst is its share of 300 s; capacity a pod accumulated
//     is not handed over when the shares change (clamped, never minted);
//   - a pod that dies without removing its heartbeat keeps its share for
//     up to PodTTL, and the allocation does not change until it expires
//     (it acknowledges nothing); a recovery of the FDB cluster that jumps
//     versions makes every pod look dead to the others for one heartbeat.
//
// Partition-level limits (3,000 RCU / 1,000 WCU per partition,
// KeyRangeThroughputExceeded) are not modelled.
package throttle
