package globaltables

import (
	"context"
	"strconv"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// UpdateTable with global tables members (docs/global-tables.md §6.1).
// The validation order is dynafdb's ([C]): model constraints, table, state,
// form of the actions, regions, consistency rules, preconditions; every
// message is NOT VERIFIED (messages.go).

// wantsGlobal reports whether an UpdateTable request carries a member this
// file takes over. GlobalTableSettingsReplicationMode is accepted and
// ignored (single-account tables are ENABLED_WITH_OVERRIDES).
func wantsGlobal(in *api.UpdateTableInput) bool {
	return in.ReplicaUpdates != nil || in.MultiRegionConsistency != nil || in.GlobalTableWitnessUpdates != nil || in.DisassociationProtectionEnabled != nil
}

// otherChanges reports whether in changes something else than the global
// tables members.
func otherChanges(in *api.UpdateTableInput) bool {
	return in.BillingMode != nil || in.ProvisionedThroughput != nil || in.GlobalSecondaryIndexUpdates != nil ||
		in.StreamSpecification != nil || in.SSESpecification != nil || in.TableClass != nil ||
		in.DeletionProtectionEnabled != nil || in.OnDemandThroughput != nil || in.WarmThroughput != nil || in.VectorIndexUpdates != nil
}

func (s *Service) updateHook(c *cell) catalog.UpdateHook {
	return func(ctx context.Context, in *api.UpdateTableInput) (*api.UpdateTableOutput, bool, error) {
		if !wantsGlobal(in) {
			if err := s.checkReplicaStream(ctx, c, in); err != nil {
				return nil, true, err
			}
			return nil, false, nil
		}
		out, err := s.updateGlobal(ctx, c, in)
		if err != nil {
			return nil, true, err
		}
		return out, true, nil
	}
}

// checkReplicaStream refuses the stream changes an MREC replica does not
// allow (streams stay enabled, NEW_AND_OLD_IMAGES); a nil error lets the
// catalog serve the request.
func (s *Service) checkReplicaStream(ctx context.Context, c *cell, in *api.UpdateTableInput) error {
	if in.StreamSpecification == nil {
		return nil
	}
	t, _, _, err := lookup(ctx, c.cat, *in.TableName)
	if err != nil || t == nil {
		return err
	}
	st := Get(t)
	if !st.Eventual() && !st.Legacy() {
		return nil
	}
	if in.StreamSpecification.StreamEnabled != nil && !*in.StreamSpecification.StreamEnabled {
		return validation(MsgStreamDisable)
	}
	return nil
}

// checkConstraints applies the request model's constraints on the global
// tables members (one message, member order of the model).
func checkConstraints(in *api.UpdateTableInput) error {
	var c constraints
	if in.ReplicaUpdates != nil {
		c.listMin(len(in.ReplicaUpdates), api.MinReplicaUpdates, "replicaUpdates", "[]")
		for i, u := range in.ReplicaUpdates {
			p := "replicaUpdates." + strconv.Itoa(i+1) + ".member."
			if a := u.Create; a != nil {
				c.requireStr(a.RegionName, p+"create.regionName")
				replicaOverrides(&c, p+"create.", a.ProvisionedThroughputOverride, a.GlobalSecondaryIndexes, (*string)(a.TableClassOverride))
			}
			if a := u.Update; a != nil {
				c.requireStr(a.RegionName, p+"update.regionName")
				replicaOverrides(&c, p+"update.", a.ProvisionedThroughputOverride, a.GlobalSecondaryIndexes, (*string)(a.TableClassOverride))
			}
			if a := u.Delete; a != nil {
				c.requireStr(a.RegionName, p+"delete.regionName")
			}
			if a := u.Disassociate; a != nil {
				if a.DisassociationMode == nil {
					c.null(p + "disassociate.disassociationMode")
				} else {
					c.enum((*string)(a.DisassociationMode), p+"disassociate.disassociationMode", "WAIT_FOR_REPLICATION")
				}
				c.requireStr(a.RegionName, p+"disassociate.regionName")
			}
		}
	}
	c.enum((*string)(in.MultiRegionConsistency), "multiRegionConsistency", ModeEventual, ModeStrong)
	if in.GlobalTableWitnessUpdates != nil {
		switch n := len(in.GlobalTableWitnessUpdates); {
		case n < api.MinWitnessUpdates:
			c.add("[]", "globalTableWitnessUpdates", consMinLen+"1")
		case n > api.MaxWitnessUpdates:
			c.add("["+strconv.Itoa(n)+" members]", "globalTableWitnessUpdates", consMaxLen+"1")
		}
		for i, u := range in.GlobalTableWitnessUpdates {
			p := "globalTableWitnessUpdates." + strconv.Itoa(i+1) + ".member."
			if u.Create != nil {
				c.requireStr(u.Create.RegionName, p+"create.regionName")
			}
			if u.Delete != nil {
				c.requireStr(u.Delete.RegionName, p+"delete.regionName")
			}
		}
	}
	return c.err()
}

func replicaOverrides(c *constraints, p string, pt *api.ProvisionedThroughputOverride, gsis []api.ReplicaGlobalSecondaryIndex, class *string) {
	if pt != nil {
		c.minInt(pt.ReadCapacityUnits, p+"provisionedThroughputOverride.readCapacityUnits", 1)
	}
	if gsis != nil {
		c.listMin(len(gsis), api.MinReplicaGSIs, p+"globalSecondaryIndexes", "[]")
		for j, g := range gsis {
			q := p + "globalSecondaryIndexes." + strconv.Itoa(j+1) + ".member."
			c.requireStr(g.IndexName, q+"indexName")
			if g.ProvisionedThroughputOverride != nil {
				c.minInt(g.ProvisionedThroughputOverride.ReadCapacityUnits, q+"provisionedThroughputOverride.readCapacityUnits", 1)
			}
		}
	}
	c.enum(class, p+"tableClassOverride", "STANDARD", "STANDARD_INFREQUENT_ACCESS")
}

// plan is a validated UpdateTable of the global tables members.
type plan struct {
	creates, updates, deletes []api.ReplicationGroupUpdate
	disassociate              *api.DisassociateReplicationGroupMemberAction
	witnessCreate             string
	witnessDelete             string
	protection                *bool
	mode                      string // requested consistency (EVENTUAL by default)
	strong                    bool   // the table is or becomes STRONG
}

func (s *Service) updateGlobal(ctx context.Context, c *cell, in *api.UpdateTableInput) (*api.UpdateTableOutput, error) {
	if err := checkConstraints(in); err != nil {
		return nil, err
	}
	name := *in.TableName
	t0, items, _, err := lookup(ctx, c.cat, name)
	if err != nil {
		return nil, err
	}
	if t0 == nil || t0.Status == catalog.StatusDeleting {
		return nil, catalog.TableNotFound(name)
	}
	st := Get(t0)
	if c.role == Strong && !st.VisibleTo(s.cfg.Region) {
		return nil, catalog.TableNotFound(name)
	}
	if t0.Status == catalog.StatusCreating {
		return nil, protocol.NewResourceInUseException(catalog.MsgTableBeingCreated(name))
	}
	if t0.Status == catalog.StatusUpdating || st.Pending() || (st != nil && st.Converting != "") {
		return nil, protocol.NewResourceInUseException(MsgBusy + name)
	}
	p, err := s.validate(ctx, c, in, t0, st, items)
	if err != nil {
		return nil, err
	}
	switch {
	case p.protection != nil:
		return s.setProtection(ctx, c, t0, *p.protection)
	case p.strong && !st.Strong() && c.role == Regional:
		return s.convertToStrong(ctx, c, t0, p)
	case p.strong:
		return s.changeStrong(ctx, c, t0, p)
	default:
		return s.changeEventual(ctx, c, t0, p)
	}
}

// validate runs the checks after the table lookup, in order.
func (s *Service) validate(ctx context.Context, c *cell, in *api.UpdateTableInput, t *catalog.Table, st *State, items int64) (*plan, error) {
	p := &plan{mode: ModeEventual, protection: in.DisassociationProtectionEnabled}
	// Form of the actions.
	for _, u := range in.ReplicaUpdates {
		if len(u.Actions()) != 1 {
			return nil, validation(MsgOneAction)
		}
	}
	for _, u := range in.GlobalTableWitnessUpdates {
		if (u.Create != nil) == (u.Delete != nil) {
			return nil, validation(MsgOneWitnessAction)
		}
	}
	others := otherChanges(in)
	for _, u := range in.ReplicaUpdates {
		if u.Disassociate != nil && (len(in.ReplicaUpdates) > 1 || in.MultiRegionConsistency != nil ||
			in.GlobalTableWitnessUpdates != nil || in.DisassociationProtectionEnabled != nil || others) {
			return nil, validation(MsgDisassociateAlone)
		}
	}
	if in.DisassociationProtectionEnabled != nil && (in.ReplicaUpdates != nil || in.MultiRegionConsistency != nil ||
		in.GlobalTableWitnessUpdates != nil || others) {
		return nil, validation(MsgProtectionAlone)
	}
	seen := map[string]bool{}
	for _, u := range in.ReplicaUpdates {
		r, _ := u.Region()
		if seen[r] {
			return nil, validation(MsgOnePerRegion)
		}
		seen[r] = true
	}
	for _, u := range in.GlobalTableWitnessUpdates {
		r := witnessRegion(u)
		if seen[r] {
			return nil, validation(MsgOnePerRegion)
		}
		seen[r] = true
	}
	if others {
		return nil, validation(MsgCombined)
	}

	// Regions.
	local := s.cfg.Region
	for _, u := range in.ReplicaUpdates {
		r, _ := u.Region()
		if !s.cfg.known(r) || (u.Create != nil && r != local && s.cfg.Peers[r] == "") {
			return nil, validation(msgUnknownRegion(r))
		}
		switch {
		case u.Create != nil:
			if r == local || st.Replica(r) != nil {
				return nil, validation(msgReplicaExists(r))
			}
			p.creates = append(p.creates, u)
		case u.Update != nil:
			if !st.Global() || st.Replica(r) == nil {
				return nil, validation(msgNoReplica(r))
			}
			if st.Replica(r).Status == StatusCreationFailed {
				// Only a Delete leaves CREATION_FAILED: an Update would turn
				// it ACTIVE with no copy (mrec/doc.go).
				return nil, validation(msgReplicaFailed(r))
			}
			p.updates = append(p.updates, u)
		case u.Delete != nil:
			if !st.Global() || st.Replica(r) == nil {
				return nil, validation(msgNoReplica(r))
			}
			if r == local {
				return nil, validation(MsgLocalDelete)
			}
			p.deletes = append(p.deletes, u)
		case u.Disassociate != nil:
			if r != local {
				return nil, validation(msgDisassociateRegion(local))
			}
			p.disassociate = u.Disassociate
		}
	}
	for _, u := range in.GlobalTableWitnessUpdates {
		r := witnessRegion(u)
		if !s.cfg.known(r) {
			return nil, validation(msgUnknownRegion(r))
		}
		if u.Create != nil {
			if r == local || st.Replica(r) != nil || st.Witness(r) != nil {
				return nil, validation(msgReplicaExists(r))
			}
			p.witnessCreate = r
		} else {
			if st.Witness(r) == nil {
				return nil, validation(msgNoReplica(r))
			}
			p.witnessDelete = r
		}
	}

	// Consistency.
	if in.MultiRegionConsistency != nil {
		if len(p.creates) == 0 {
			return nil, validation(MsgConsistencyNoCreate)
		}
		p.mode = string(*in.MultiRegionConsistency)
	}
	if st.Legacy() {
		return nil, validation(MsgVersion2017)
	}
	if st.Global() {
		cur := st.Mode
		if cur == "" {
			cur = ModeEventual
		}
		if in.MultiRegionConsistency != nil && p.mode != cur {
			return nil, validation(MsgModeChange)
		}
		p.mode = cur
	}
	if p.disassociate != nil && !st.Eventual() {
		if !st.Global() {
			return nil, validation(MsgNotGlobal)
		}
		return nil, validation(MsgDisassociateMode)
	}
	if p.protection != nil && !st.Eventual() {
		return nil, validation(MsgNotGlobal)
	}
	if p.witnessCreate != "" && p.mode != ModeStrong {
		return nil, validation(MsgWitnessNotStrong)
	}
	if p.witnessDelete != "" && !st.Strong() {
		return nil, validation(MsgWitnessNotStrong)
	}
	p.strong = p.mode == ModeStrong
	if c.role == Strong && !p.strong && len(p.creates) > 0 {
		return nil, validation(MsgStrongCellOnly)
	}
	if p.strong && st.Strong() {
		if len(p.creates) > 0 || p.witnessCreate != "" {
			return nil, validation(MsgStrongNoAdd)
		}
		if len(p.deletes) > 0 || p.witnessDelete != "" {
			if len(p.deletes) != len(st.Replicas)-1 || p.witnessDelete == "" && len(st.Witnesses) > 0 {
				return nil, validation(MsgStrongRemoveAll)
			}
		}
	} else if p.strong {
		if len(p.creates)+btoi(p.witnessCreate != "") != api.MRSCParticipants-1 {
			return nil, validation(MsgStrongParticipants)
		}
		if s.cfg.MRSC == nil {
			return nil, validation(MsgStrongNoCell)
		}
		if !s.cfg.servesMRSC(local) {
			return nil, validation(msgNotStrongRegion(local))
		}
		for _, u := range p.creates {
			if r, _ := u.Region(); !s.cfg.servesMRSC(r) {
				return nil, validation(msgNotStrongRegion(r))
			}
		}
		if p.witnessCreate != "" && !s.cfg.isWitness(p.witnessCreate) {
			return nil, validation(msgNotStrongRegion(p.witnessCreate))
		}
	}

	// Preconditions.
	if p.strong && !st.Strong() {
		if t.TTL.Enabled {
			return nil, validation(MsgStrongTTL)
		}
		if len(t.LSIs) > 0 {
			return nil, validation(MsgStrongLSI)
		}
		if c.role == Regional && items > 0 {
			return nil, validation(MsgStrongNotEmpty)
		}
	}
	if !p.strong && len(p.creates) > 0 && t.Stream.Enabled && t.Stream.ViewType != "NEW_AND_OLD_IMAGES" {
		return nil, validation(MsgStreamView)
	}
	for _, u := range p.creates {
		r, _ := u.Region()
		if err := s.checkFreeIn(ctx, t.Name, r, p.strong); err != nil {
			return nil, err
		}
	}
	if p.strong && !st.Strong() && c.role == Regional {
		if sc := s.cell(Strong); sc != nil {
			o, _, _, err := lookup(ctx, sc.cat, t.Name)
			if err != nil {
				return nil, err
			}
			if o != nil {
				owner := "another Region"
				if os := Get(o); os != nil && os.Owner != "" {
					owner = os.Owner
				}
				return nil, validation(msgTableInRegion(t.Name, owner))
			}
		}
	}
	return p, nil
}

func witnessRegion(u api.GlobalTableWitnessGroupUpdate) string {
	if u.Create != nil {
		return str(u.Create.RegionName)
	}
	if u.Delete != nil {
		return str(u.Delete.RegionName)
	}
	return ""
}

// checkFreeIn refuses a replica Create towards a region that already has a
// table of that name. An unreachable region is not refused here: the
// creation job retries and fails the replica after CreateTimeout.
func (s *Service) checkFreeIn(ctx context.Context, name, region string, strong bool) error {
	var out describeResponse
	if err := s.peers.call(ctx, region, opDescribe, describeRequest{Table: name}, &out); err != nil {
		var pe *peerError
		if asPeerError(err, &pe) && pe.Code != "" {
			return err
		}
		s.cfg.Logger.Warn("globaltables: peer unreachable during validation", "region", region, "err", err)
		return nil
	}
	if out.Exists {
		return validation(msgTableInRegion(name, region))
	}
	return nil
}

func (s *Service) now() int64 { return s.cfg.Now().UnixMilli() }

// setProtection is DisassociationProtectionEnabled alone (MREC replica).
func (s *Service) setProtection(ctx context.Context, c *cell, t0 *catalog.Table, v bool) (*api.UpdateTableOutput, error) {
	return s.mutate(ctx, c, t0, func(tr fdb.Transaction, t *catalog.Table, st *State) (*State, error) {
		st.DisassociationProtection = &v
		return st, nil
	})
}

// mutate applies fn to the state of t0 in one marked transaction (D11) and
// answers the table's description.
func (s *Service) mutate(ctx context.Context, c *cell, t0 *catalog.Table, fn func(tr fdb.Transaction, t *catalog.Table, st *State) (*State, error)) (*api.UpdateTableOutput, error) {
	type res struct {
		T           *catalog.Table
		Items, Size int64
	}
	r, err := catalog.RunMarked(ctx, c.cat, t0, func(tr fdb.Transaction) (res, error) {
		cur, err := c.cat.ReadForUpdate(tr, t0.Name)
		if err != nil {
			return res{}, err
		}
		if cur == nil || cur.ID != t0.ID || cur.Status == catalog.StatusDeleting {
			return res{}, catalog.TableNotFound(t0.Name)
		}
		st := Get(cur)
		if cur.Status == catalog.StatusUpdating || st.Pending() {
			return res{}, protocol.NewResourceInUseException(MsgBusy + cur.Name)
		}
		t := cur.Clone()
		ns, err := fn(tr, t, clone(st))
		if err != nil {
			return res{}, err
		}
		if err := Put(t, ns); err != nil {
			return res{}, err
		}
		if err := c.cat.Save(tr, t); err != nil {
			return res{}, err
		}
		items, size, err := c.cat.Stats(tr, t)
		return res{t, items, size}, err
	})
	if err != nil {
		return nil, err
	}
	return &api.UpdateTableOutput{TableDescription: c.cat.Describe(r.T, r.Items, r.Size)}, nil
}

func newReplica(region string, now int64, status string) Replica {
	return Replica{Region: region, Status: status, Since: now}
}

func applyOverrides(r *Replica, pt *api.ProvisionedThroughputOverride, od *api.OnDemandThroughputOverride, gsis []api.ReplicaGlobalSecondaryIndex, class *api.TableClass, kms *string) {
	if pt != nil && pt.ReadCapacityUnits != nil {
		r.ReadOverride = api.Ptr(*pt.ReadCapacityUnits)
	}
	if od != nil && od.MaxReadRequestUnits != nil {
		r.MaxReadOverride = api.Ptr(*od.MaxReadRequestUnits)
	}
	if gsis != nil {
		r.GSIs = nil
		for _, g := range gsis {
			x := ReplicaGSI{Name: str(g.IndexName)}
			if g.ProvisionedThroughputOverride != nil && g.ProvisionedThroughputOverride.ReadCapacityUnits != nil {
				x.ReadOverride = api.Ptr(*g.ProvisionedThroughputOverride.ReadCapacityUnits)
			}
			if g.OnDemandThroughputOverride != nil && g.OnDemandThroughputOverride.MaxReadRequestUnits != nil {
				x.MaxReadOverride = api.Ptr(*g.OnDemandThroughputOverride.MaxReadRequestUnits)
			}
			r.GSIs = append(r.GSIs, x)
		}
	}
	if class != nil {
		r.TableClass = string(*class)
	}
	if kms != nil {
		r.KMSMasterKeyID = *kms
	}
}

// changeEventual creates, updates, deletes or disassociates MREC replicas:
// the descriptor (replicas CREATING/UPDATING/DELETING, table UPDATING) and
// one job per replica change, in the same marked transaction.
func (s *Service) changeEventual(ctx context.Context, c *cell, t0 *catalog.Table, p *plan) (*api.UpdateTableOutput, error) {
	now := s.now()
	return s.mutate(ctx, c, t0, func(tr fdb.Transaction, t *catalog.Table, st *State) (*State, error) {
		if st == nil {
			st = &State{Group: protocol.NewUUID(), Version: api.GlobalTableVersion2019, Mode: ModeEventual,
				Replicas: []Replica{newReplica(s.cfg.Region, now, StatusActive)}}
		}
		if own := st.Replica(s.cfg.Region); own != nil {
			own.TableID = t.ID // named by the other regions' requests (peer.go)
		}
		var acts []replicaParams
		for _, u := range p.creates {
			a := u.Create
			r := newReplica(*a.RegionName, now, StatusCreating)
			r.Progress = "0"
			applyOverrides(&r, a.ProvisionedThroughputOverride, a.OnDemandThroughputOverride, a.GlobalSecondaryIndexes, a.TableClassOverride, a.KMSMasterKeyId)
			st.Replicas = append(st.Replicas, r)
			acts = append(acts, replicaParams{Action: actCreate, Region: r.Region})
		}
		for _, u := range p.updates {
			a := u.Update
			r := st.Replica(*a.RegionName)
			applyOverrides(r, a.ProvisionedThroughputOverride, a.OnDemandThroughputOverride, a.GlobalSecondaryIndexes, a.TableClassOverride, a.KMSMasterKeyId)
			r.Status, r.Since = StatusUpdating, now
			acts = append(acts, replicaParams{Action: actUpdate, Region: r.Region})
		}
		for _, u := range p.deletes {
			r := st.Replica(*u.Delete.RegionName)
			r.Status, r.Since = StatusDeleting, now
			acts = append(acts, replicaParams{Action: actDelete, Region: r.Region})
		}
		if p.disassociate != nil {
			if st.DisassociationProtection == nil || *st.DisassociationProtection {
				return nil, validation(MsgProtected)
			}
			r := st.Replica(s.cfg.Region)
			r.Status, r.Since = StatusUpdating, now
			acts = append(acts, replicaParams{Action: actDisassociate, Region: s.cfg.Region})
		}
		if len(p.creates) > 0 && !t.Stream.Enabled {
			if err := c.cat.EnableStreamTx(tr, t, "NEW_AND_OLD_IMAGES"); err != nil {
				return nil, err
			}
		}
		t.Status = catalog.StatusUpdating
		for _, a := range acts {
			a.Table, a.ID, a.Group = t.Name, t.ID, st.Group
			if _, err := c.cat.Jobs.EnqueueTx(tr, KindReplica, a, nil); err != nil {
				return nil, err
			}
		}
		return st, nil
	})
}

// changeStrong changes a table of the multi-region cell: conversion of a
// table it owns to STRONG (metadata only: its items are already there),
// overrides of a replica, or removal of the other participants (the table
// goes back to its owner, the region of the request).
func (s *Service) changeStrong(ctx context.Context, c *cell, t0 *catalog.Table, p *plan) (*api.UpdateTableOutput, error) {
	now := s.now()
	out, err := s.mutate(ctx, c, t0, func(tr fdb.Transaction, t *catalog.Table, st *State) (*State, error) {
		if st == nil || !st.Strong() {
			if st == nil {
				st = &State{}
			}
			st.Group, st.Version, st.Mode, st.Owner = protocol.NewUUID(), api.GlobalTableVersion2019, ModeStrong, ""
			st.Replicas = []Replica{newReplica(s.cfg.Region, now, StatusActive)}
			for _, u := range p.creates {
				st.Replicas = append(st.Replicas, newReplica(*u.Create.RegionName, now, StatusCreating))
			}
			if p.witnessCreate != "" {
				st.Witnesses = []Witness{{Region: p.witnessCreate, Status: StatusCreating}}
			}
		}
		for _, u := range p.updates {
			a := u.Update
			r := st.Replica(*a.RegionName)
			applyOverrides(r, a.ProvisionedThroughputOverride, a.OnDemandThroughputOverride, a.GlobalSecondaryIndexes, a.TableClassOverride, a.KMSMasterKeyId)
			r.Status, r.Since = StatusUpdating, now
		}
		for _, u := range p.deletes {
			r := st.Replica(*u.Delete.RegionName)
			r.Status, r.Since = StatusDeleting, now
		}
		if p.witnessDelete != "" {
			st.Witness(p.witnessDelete).Status = StatusDeleting
		}
		t.Status = catalog.StatusUpdating
		if _, err := c.cat.Jobs.EnqueueTx(tr, KindReplica, replicaParams{Action: actStrong, Table: t.Name, ID: t.ID, Group: st.Group, Region: s.cfg.Region}, nil); err != nil {
			return nil, err
		}
		return st, nil
	})
	if err == nil {
		s.strongChanged(ctx, t0.Name)
	}
	return out, err
}

// since formats a duration for logs.
func since(ms int64) time.Duration { return time.Since(time.UnixMilli(ms)) }
