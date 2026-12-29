package globaltables

import (
	"sort"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
)

// ExtName is the descriptor extension (catalog.Table.Ext) holding a
// table's global table state.
const ExtName = "globaltable"

// ExtAutoScaling holds the replica autoscaling settings recorded by
// UpdateTableReplicaAutoScaling (never applied: there is no Application
// Auto Scaling).
const ExtAutoScaling = "replicaAutoScaling"

// Consistency modes (MultiRegionConsistency).
const (
	ModeEventual = "EVENTUAL"
	ModeStrong   = "STRONG"
)

// Replica and witness statuses produced by dynafdb (docs/global-tables.md
// §5.2: never INACCESSIBLE_ENCRYPTION_CREDENTIALS, REPLICATION_NOT_AUTHORIZED,
// ARCHIVING, ARCHIVED, REGION_DISABLED).
const (
	StatusCreating       = "CREATING"
	StatusActive         = "ACTIVE"
	StatusUpdating       = "UPDATING"
	StatusDeleting       = "DELETING"
	StatusCreationFailed = "CREATION_FAILED"
)

// State is Table.Ext[ExtName]. For an MREC (EVENTUAL) or 2017 table each
// region keeps its own copy, pushed by the region that changes the group
// (inter-region API put-state). For a STRONG table it is stored once, in
// the descriptor of the multi-region cell, read by every region.
type State struct {
	// Group identifies the replication group (a UUID): a region accepts
	// state pushes only for its own group.
	Group string `json:"group"`
	// Version is api.GlobalTableVersion2019 or GlobalTableVersion2017;
	// empty for a non-global table of the multi-region cell (Owner).
	Version string `json:"version,omitempty"`
	// Mode is ModeEventual or ModeStrong (2019); empty for 2017.
	Mode string `json:"mode,omitempty"`
	// Owner is, for a table of the multi-region cell that is not (or no
	// longer) global, the region it belongs to: only that region sees it.
	Owner     string    `json:"owner,omitempty"`
	Replicas  []Replica `json:"replicas,omitempty"`
	Witnesses []Witness `json:"witnesses,omitempty"`
	// DisassociationProtection (MREC 2019) defaults to true.
	DisassociationProtection *bool `json:"disassociationProtection,omitempty"`
	// GlobalStatus and Created describe a 2017 global table
	// (GlobalTableStatus, CreationDateTime).
	GlobalStatus string    `json:"globalStatus,omitempty"`
	Created      time.Time `json:"created,omitzero"`
	// Converting is set on the regional descriptor of a table being moved
	// to the multi-region cell (its ID there).
	Converting string `json:"converting,omitempty"`
}

// Replica is one replica of a global table.
type Replica struct {
	Region string `json:"region"`
	// TableID is the catalog ID of the replica table in its region (MREC
	// and 2017), the incarnation the inter-region requests about it name
	// (peer.go). Empty in a state written before it existed, or before
	// the region answered: requests then fall back to a describe
	// (delete-replica) or are not bound (put-state, remove-region).
	TableID     string `json:"tableId,omitempty"`
	Status      string `json:"status"`
	Progress    string `json:"progress,omitempty"`
	Description string `json:"description,omitempty"`
	// Since is when Status last changed (Unix ms).
	Since           int64        `json:"since,omitempty"`
	KMSMasterKeyID  string       `json:"kms,omitempty"`
	ReadOverride    *int64       `json:"readOverride,omitempty"`
	MaxReadOverride *int64       `json:"maxReadOverride,omitempty"`
	GSIs            []ReplicaGSI `json:"gsis,omitempty"`
	TableClass      string       `json:"tableClass,omitempty"`
}

// ReplicaGSI is the per-replica override of one GSI.
type ReplicaGSI struct {
	Name            string `json:"name"`
	ReadOverride    *int64 `json:"readOverride,omitempty"`
	MaxReadOverride *int64 `json:"maxReadOverride,omitempty"`
}

// Witness is the witness region of a STRONG table.
type Witness struct {
	Region string `json:"region"`
	Status string `json:"status"`
}

// Get returns the state of t (nil when t has none).
func Get(t *catalog.Table) *State {
	var s State
	if ok, err := t.GetExt(ExtName, &s); !ok || err != nil {
		return nil
	}
	return &s
}

// Put stores s in t (a copy about to be saved); nil removes the state.
func Put(t *catalog.Table, s *State) error {
	if s == nil {
		delete(t.Ext, ExtName)
		return nil
	}
	sort.Slice(s.Replicas, func(i, j int) bool { return s.Replicas[i].Region < s.Replicas[j].Region })
	return t.SetExt(ExtName, s)
}

// Global reports whether s makes its table a global table (2019 or 2017).
func (s *State) Global() bool { return s != nil && s.Version != "" }

// Strong reports whether s is an MRSC global table.
func (s *State) Strong() bool { return s.Global() && s.Mode == ModeStrong }

// Eventual reports whether s is an MREC global table (2019).
func (s *State) Eventual() bool {
	return s.Global() && s.Version == api.GlobalTableVersion2019 && s.Mode != ModeStrong
}

// Legacy reports whether s is a 2017.11.29 global table.
func (s *State) Legacy() bool { return s.Global() && s.Version == api.GlobalTableVersion2017 }

// Replica returns the replica of region r (nil when absent).
func (s *State) Replica(r string) *Replica {
	if s == nil {
		return nil
	}
	for i := range s.Replicas {
		if s.Replicas[i].Region == r {
			return &s.Replicas[i]
		}
	}
	return nil
}

// Witness returns the witness of region r (nil when absent).
func (s *State) Witness(r string) *Witness {
	if s == nil {
		return nil
	}
	for i := range s.Witnesses {
		if s.Witnesses[i].Region == r {
			return &s.Witnesses[i]
		}
	}
	return nil
}

// tableID returns the table ID of the replica of region r ("" when absent
// or unknown).
func (s *State) tableID(r string) string {
	if x := s.Replica(r); x != nil {
		return x.TableID
	}
	return ""
}

// RemoveReplica drops the replica of region r.
func (s *State) RemoveReplica(r string) {
	out := s.Replicas[:0]
	for _, x := range s.Replicas {
		if x.Region != r {
			out = append(out, x)
		}
	}
	s.Replicas = out
}

// Regions returns the regions of the replicas, sorted.
func (s *State) Regions() []string {
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(s.Replicas))
	for _, r := range s.Replicas {
		out = append(out, r.Region)
	}
	sort.Strings(out)
	return out
}

// Pending reports whether a replica or witness change is in progress.
func (s *State) Pending() bool {
	if s == nil {
		return false
	}
	for _, r := range s.Replicas {
		if r.Status == StatusCreating || r.Status == StatusUpdating || r.Status == StatusDeleting {
			return true
		}
	}
	for _, w := range s.Witnesses {
		if w.Status != StatusActive {
			return true
		}
	}
	return s.GlobalStatus == StatusCreating || s.GlobalStatus == StatusUpdating
}

// VisibleTo reports whether region r serves the table of the multi-region
// cell that has state s: a STRONG replica region, or the owner.
func (s *State) VisibleTo(r string) bool {
	if s == nil {
		return false
	}
	if s.Owner == r {
		return true
	}
	return s.Strong() && s.Replica(r) != nil
}

func clone(s *State) *State {
	if s == nil {
		return nil
	}
	c := *s
	c.Replicas = append([]Replica(nil), s.Replicas...)
	c.Witnesses = append([]Witness(nil), s.Witnesses...)
	return &c
}

// replicaARN is the ARN of the table in region r.
func replicaARN(region, account, name string) string {
	return "arn:aws:dynamodb:" + region + ":" + account + ":table/" + name
}

// describe adds the global table members to d (DescribeTable, and every
// TableDescription the catalog renders): only for a 2019 global table, as
// a regional table (and the default mode) has none (docs/global-tables.md
// §6.2).
func (s *Service) describe(t *catalog.Table, d *api.TableDescription) {
	st := Get(t)
	if !st.Global() || st.Version != api.GlobalTableVersion2019 {
		return
	}
	d.GlobalTableVersion = api.Ptr(api.GlobalTableVersion2019)
	mode := st.Mode
	if mode == "" {
		mode = ModeEventual
	}
	d.MultiRegionConsistency = api.Ptr(api.MultiRegionConsistency(mode))
	d.GlobalTableSettingsReplicationMode = api.Ptr(api.GlobalTableSettingsReplicationMode("ENABLED_WITH_OVERRIDES"))
	if mode == ModeEventual {
		p := true
		if st.DisassociationProtection != nil {
			p = *st.DisassociationProtection
		}
		d.DisassociationProtectionEnabled = api.Ptr(p)
	}
	for _, r := range st.Replicas {
		d.Replicas = append(d.Replicas, s.replicaDescription(t.Name, st, r))
	}
	for _, w := range st.Witnesses {
		d.GlobalTableWitnesses = append(d.GlobalTableWitnesses, api.GlobalTableWitnessDescription{RegionName: api.Ptr(w.Region), WitnessStatus: api.Ptr(api.WitnessStatus(w.Status))})
	}
}

func (s *Service) replicaDescription(name string, st *State, r Replica) api.ReplicaDescription {
	rd := api.ReplicaDescription{
		RegionName:    api.Ptr(r.Region),
		ReplicaStatus: api.Ptr(api.ReplicaStatus(r.Status)),
		ReplicaArn:    api.Ptr(replicaARN(r.Region, s.cfg.Account, name)),
	}
	desc := r.Description
	if desc == "" && st.Eventual() && !s.cfg.Replicator.Replicating() && r.Region != s.cfg.Region && r.Status == StatusActive {
		desc = MsgNotReplicating
	}
	if desc != "" {
		rd.ReplicaStatusDescription = api.Ptr(desc)
	}
	if r.Status == StatusCreating && r.Progress != "" {
		rd.ReplicaStatusPercentProgress = api.Ptr(r.Progress)
	}
	if r.KMSMasterKeyID != "" {
		rd.KMSMasterKeyId = api.Ptr(r.KMSMasterKeyID)
	}
	if r.ReadOverride != nil {
		rd.ProvisionedThroughputOverride = &api.ProvisionedThroughputOverride{ReadCapacityUnits: api.Ptr(*r.ReadOverride)}
	}
	if r.MaxReadOverride != nil {
		rd.OnDemandThroughputOverride = &api.OnDemandThroughputOverride{MaxReadRequestUnits: api.Ptr(*r.MaxReadOverride)}
	}
	for _, g := range r.GSIs {
		gd := api.ReplicaGlobalSecondaryIndexDescription{IndexName: api.Ptr(g.Name)}
		if g.ReadOverride != nil {
			gd.ProvisionedThroughputOverride = &api.ProvisionedThroughputOverride{ReadCapacityUnits: api.Ptr(*g.ReadOverride)}
		}
		if g.MaxReadOverride != nil {
			gd.OnDemandThroughputOverride = &api.OnDemandThroughputOverride{MaxReadRequestUnits: api.Ptr(*g.MaxReadOverride)}
		}
		rd.GlobalSecondaryIndexes = append(rd.GlobalSecondaryIndexes, gd)
	}
	if r.TableClass != "" {
		rd.ReplicaTableClassSummary = &api.TableClassSummary{TableClass: api.Ptr(api.TableClass(r.TableClass))}
	}
	return rd
}
