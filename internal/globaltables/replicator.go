package globaltables

import (
	"context"
	"time"
)

// Replication of MREC (EVENTUAL) global tables between regions.
//
// The control plane (this package) owns the replica lifecycle: it creates
// the replica table in its region (inter-region API create-replica), then
// asks the Replicator to fill it and keep it in sync, polls Progress until
// Ready, and only then reports the replica ACTIVE; on a replica Delete or a
// Disassociate it calls Drain (WAIT_FOR_REPLICATION) and Stop. A Replicator
// owns everything about items: the backfill (copy of the existing items,
// by ranges), the catch-up and continuous replication (reading the
// source's stream records, decision D8), conflict resolution (last writer
// wins on a hybrid timestamp, tombstones: docs/global-tables.md §8), lag.
// All its methods are called from job steps, repeatedly: they must be
// idempotent and return quickly (well under a second), keeping their own
// progress in FoundationDB.

// ReplicaSpec names one replication link: the items of Table (in the
// Source region) towards its replica in Target.
type ReplicaSpec struct {
	Table string `json:"table"`
	// TableID is the table's ID in Source (TableId); the replica in Target
	// has its own.
	TableID string `json:"tableId"`
	Group   string `json:"group"`
	Source  string `json:"source"`
	Target  string `json:"target"`
	// Regions are all the replica regions of the group after the change.
	Regions []string `json:"regions"`
}

// Lag is the replication delay of a link.
type Lag struct {
	// Records not yet applied in Target (PendingReplicationCount).
	Records int64
	// Age of the oldest record not yet applied (ReplicationLatency).
	Age time.Duration
}

// Replicator replicates the items of MREC global tables. See the comment
// at the top of this file for the contract.
type Replicator interface {
	// Name identifies the backend (logs, metrics).
	Name() string
	// Replicating reports whether items really are replicated. False only
	// for NoReplication: DescribeTable then says so on every remote
	// replica (MsgNotReplicating) instead of showing a silent ACTIVE.
	Replicating() bool
	// Start begins the replication of spec: backfill, then catch-up. Called
	// once the replica table exists in Target, and again on every step of
	// the creation job until Progress reports Ready.
	Start(ctx context.Context, spec ReplicaSpec) error
	// Progress reports the backfill progress (0 to 100) and whether the
	// replica is in sync (Ready: the creation job then sets it ACTIVE).
	Progress(ctx context.Context, spec ReplicaSpec) (percent int, ready bool, err error)
	// Drain returns once every write committed in Source before the call
	// has been applied in Target (Disassociate WAIT_FOR_REPLICATION).
	// Called repeatedly until it reports true.
	Drain(ctx context.Context, spec ReplicaSpec) (done bool, err error)
	// Stop ends the link (replica deleted, region disassociated); the
	// replicator forgets its state. Idempotent.
	Stop(ctx context.Context, spec ReplicaSpec) error
	// Lag returns the current delay of the link (zero when unknown).
	Lag(ctx context.Context, spec ReplicaSpec) (Lag, error)
}

// MsgNotReplicating is the ReplicaStatusDescription of every remote replica
// of an MREC table when the deployment has no replicator (NoReplication).
const MsgNotReplicating = "dynafdb: no MREC replicator is configured in this region; items are not replicated to or from this replica"

// NoReplication is the EMPTY MREC backend: it accepts every link and
// reports it ready at once, but copies and replicates NOTHING. Replica
// tables are created with the right schema and settings, the control plane
// works end to end, and DescribeTable shows MsgNotReplicating on every
// remote replica. It exists so that the control plane can be built and
// tested before the replicator (P6, MREC agent); never use it in
// production for an EVENTUAL table.
type NoReplication struct{}

// Name implements Replicator.
func (NoReplication) Name() string { return "none" }

// Replicating implements Replicator: false.
func (NoReplication) Replicating() bool { return false }

// Start implements Replicator (nothing to do).
func (NoReplication) Start(context.Context, ReplicaSpec) error { return nil }

// Progress implements Replicator: 100 %, ready (nothing is copied).
func (NoReplication) Progress(context.Context, ReplicaSpec) (int, bool, error) { return 100, true, nil }

// Drain implements Replicator: done (nothing is pending).
func (NoReplication) Drain(context.Context, ReplicaSpec) (bool, error) { return true, nil }

// Stop implements Replicator (nothing to do).
func (NoReplication) Stop(context.Context, ReplicaSpec) error { return nil }

// Lag implements Replicator: unknown.
func (NoReplication) Lag(context.Context, ReplicaSpec) (Lag, error) { return Lag{}, nil }
