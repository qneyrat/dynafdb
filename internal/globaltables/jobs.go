package globaltables

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// Job kinds. A replica change is one job of one task, enqueued in the
// transaction that records the change (UpdateTable, DeleteTable): it runs
// in the worker role, under a lease, until the replica is settled.
const (
	// KindReplica drives one replica change (params: replicaParams).
	KindReplica = "globaltables.replica"
	// KindConvert moves an empty regional table to the multi-region cell
	// (params: convertParams).
	KindConvert = "globaltables.convert"
)

// Actions of a KindReplica job.
const (
	actCreate       = "create"       // MREC: replica table in its region, then the replicator
	actUpdate       = "update"       // MREC: overrides pushed to the region
	actDelete       = "delete"       // MREC: replica table deleted in its region
	actDisassociate = "disassociate" // MREC: the local region leaves the group
	actLeave        = "leave"        // local replica dropped (DeleteTable): the others forget it
	actStrong       = "strong"       // multi-region cell: settle replicas and witness
	actLegacy       = "legacy"       // 2017: push the group to its members, then ACTIVE
)

type replicaParams struct {
	Action string `json:"action"`
	Table  string `json:"table"`
	ID     string `json:"id"`
	Group  string `json:"group"`
	Region string `json:"region"`
	// Regions are the other regions of the group (actLeave).
	Regions []string `json:"regions,omitempty"`
}

func (s *Service) replicaJob(c *cell) jobs.Handler {
	return jobs.Handler{MaxFailures: 1000, Step: func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		var p replicaParams
		if err := json.Unmarshal(task.Job.Params, &p); err != nil {
			return jobs.Step{Done: true}, nil
		}
		var (
			done bool
			err  error
		)
		switch p.Action {
		case actCreate:
			done, err = s.stepCreate(ctx, c, tr, p)
		case actUpdate:
			done, err = s.stepUpdate(ctx, c, tr, p)
		case actDelete:
			done, err = s.stepDelete(ctx, c, tr, p)
		case actDisassociate:
			done, err = s.stepDisassociate(ctx, c, tr, p)
		case actLeave:
			done, err = s.stepLeave(ctx, p)
		case actStrong:
			done, err = s.stepStrong(ctx, c, tr, p)
		case actLegacy:
			done, err = s.stepLegacy(ctx, c, tr, p)
		default:
			done = true
		}
		if err != nil {
			return jobs.Step{}, err
		}
		if !done {
			s.wait(ctx)
		}
		return jobs.Step{Done: done}, nil
	}}
}

func (s *Service) wait(ctx context.Context) {
	t := time.NewTimer(s.cfg.StepWait)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// load reads the table of a job and its state; nil when the table is gone
// or was recreated.
func load(tr fdb.Transaction, cat *catalog.Catalog, p replicaParams) (*catalog.Table, *State, error) {
	t, err := cat.ReadForUpdate(tr, p.Table)
	if err != nil || t == nil || t.ID != p.ID {
		return nil, nil, err
	}
	st := Get(t)
	if st == nil || st.Group != p.Group {
		return nil, nil, nil
	}
	return t.Clone(), clone(st), nil
}

// settle saves t with st, the table ACTIVE when no change is pending.
func settle(tr fdb.Transaction, cat *catalog.Catalog, t *catalog.Table, st *State) error {
	if !st.Pending() && t.Status == catalog.StatusUpdating {
		t.Status = catalog.StatusActive
	}
	if err := Put(t, st); err != nil {
		return err
	}
	return cat.Save(tr, t)
}

func (s *Service) spec(t *catalog.Table, st *State, target string) ReplicaSpec {
	return ReplicaSpec{Table: t.Name, TableID: t.ID, Group: st.Group, Source: s.cfg.Region, Target: target, Regions: st.Regions()}
}

func (s *Service) stepCreate(ctx context.Context, c *cell, tr fdb.Transaction, p replicaParams) (bool, error) {
	t, st, err := load(tr, c.cat, p)
	if err != nil || t == nil {
		return true, err
	}
	r := st.Replica(p.Region)
	if r == nil || r.Status != StatusCreating {
		return true, nil
	}
	// 1. The replica table in its region (idempotent: same group).
	in := createInput(c.cat, t, true)
	var out describeResponse
	cs := clone(st)
	if own := cs.Replica(s.cfg.Region); own != nil {
		own.TableID = t.ID
	}
	if err := s.peers.call(ctx, p.Region, opCreateReplica, createReplicaRequest{Input: in, State: cs}, &out); err != nil {
		var pe *peerError
		if asPeerError(err, &pe) && (pe.Code == codeTableExists || pe.Code == "ValidationException") {
			return true, s.fail(ctx, tr, c, t, st, r, pe.Message)
		}
		if since(r.Since) > s.cfg.CreateTimeout {
			return true, s.fail(ctx, tr, c, t, st, r, msgPeerDown(p.Region))
		}
		s.cfg.Logger.Warn("globaltables: replica creation, region unreachable", "table", t.Name, "region", p.Region, "err", err)
		return false, nil
	}
	if out.ID != "" {
		r.TableID = out.ID // the incarnation later requests name (saved with the next settle)
	}
	// 2. Items: backfill and catch-up, by the replicator.
	spec := s.spec(t, st, p.Region)
	if err := s.cfg.Replicator.Start(ctx, spec); err != nil {
		s.cfg.Logger.Warn("globaltables: replicator start", "table", t.Name, "region", p.Region, "err", err)
		return false, nil
	}
	pct, ready, err := s.cfg.Replicator.Progress(ctx, spec)
	if err != nil {
		s.cfg.Logger.Warn("globaltables: replicator progress", "table", t.Name, "region", p.Region, "err", err)
		return false, nil
	}
	if !ready {
		if v := strconv.Itoa(min(max(pct, 0), 99)); v != r.Progress {
			r.Progress = v
			return false, settle(tr, c.cat, t, st)
		}
		return false, nil
	}
	// 3. ACTIVE in its region first (retried until it answers: the
	// replica table leaves CREATING only then), then here, then the other
	// regions (best effort).
	r.Status, r.Progress, r.Since = StatusActive, "", s.now()
	if err := s.putState(ctx, p.Region, r.TableID, t, st, false); err != nil {
		s.cfg.Logger.Warn("globaltables: replica activation, region unreachable", "table", t.Name, "region", p.Region, "err", err)
		return false, nil
	}
	if err := settle(tr, c.cat, t, st); err != nil {
		return false, err
	}
	s.pushState(ctx, t, st, false)
	return true, nil
}

// fail marks a replica CREATION_FAILED, removes what was created in its
// region and tells the other regions (best effort).
func (s *Service) fail(ctx context.Context, tr fdb.Transaction, c *cell, t *catalog.Table, st *State, r *Replica, why string) error {
	region := r.Region
	r.Status, r.Progress, r.Description, r.Since = StatusCreationFailed, "", why, s.now()
	_ = s.deleteReplica(ctx, region, t.Name, st)
	_ = s.cfg.Replicator.Stop(ctx, s.spec(t, st, region))
	if err := settle(tr, c.cat, t, st); err != nil {
		return err
	}
	// The other regions learn of the failure: one may hold a link pinned
	// for this creation, which mrec then drops (its outbox is trimmed
	// again). Not the failed region: just found unreachable, or its table
	// dropped.
	for _, o := range st.Regions() {
		if o == s.cfg.Region || o == region || s.cfg.Peers[o] == "" {
			continue
		}
		if err := s.putState(ctx, o, st.tableID(o), t, st, false); err != nil {
			s.cfg.Logger.Warn("globaltables: push state", "table", t.Name, "region", o, "err", err)
		}
	}
	return nil
}

func (s *Service) stepUpdate(ctx context.Context, c *cell, tr fdb.Transaction, p replicaParams) (bool, error) {
	t, st, err := load(tr, c.cat, p)
	if err != nil || t == nil {
		return true, err
	}
	r := st.Replica(p.Region)
	if r == nil || r.Status != StatusUpdating {
		return true, nil
	}
	r.Status, r.Since = StatusActive, s.now()
	if p.Region == s.cfg.Region && r.ReadOverride != nil && t.Billing.Mode == catalog.BillingProvisioned {
		t.Billing.Read = *r.ReadOverride
	}
	if p.Region != s.cfg.Region && s.cfg.Peers[p.Region] != "" {
		// A replica table created again there since this state recorded
		// it gets the state under its new ID (recorded by settle); a region
		// with no table of the group left can never take it: the update
		// ends here (only its own leave or a Delete changes that).
		if err := s.putState(ctx, p.Region, r.TableID, t, st, false); errors.Is(err, errNoReplica) {
			s.cfg.Logger.Warn("globaltables: replica update, region has no replica table", "table", t.Name, "region", p.Region, "err", err)
		} else if err != nil {
			s.cfg.Logger.Warn("globaltables: replica update, region unreachable", "table", t.Name, "region", p.Region, "err", err)
			return false, nil
		}
	}
	if err := settle(tr, c.cat, t, st); err != nil {
		return false, err
	}
	s.pushState(ctx, t, st, false)
	return true, nil
}

// deleteReplica drops region's replica table of st's group: the table st
// records (or, for a state without its ID, the one of the group the region
// has now); a record older than the region's replica (dropped and created
// again since, the push missed here) is corrected by callReplica. A region
// with no table of the group left is done.
func (s *Service) deleteReplica(ctx context.Context, region, name string, st *State) error {
	id, err := s.replicaTableID(ctx, region, name, st)
	if err != nil || id == "" {
		return err
	}
	err = s.callReplica(ctx, region, opDeleteReplica, name, st, id, func(id string) any {
		return tableGroupRequest{Table: name, Group: st.Group, ID: id}
	})
	if errors.Is(err, errNoReplica) {
		return nil
	}
	return err
}

func (s *Service) stepDelete(ctx context.Context, c *cell, tr fdb.Transaction, p replicaParams) (bool, error) {
	t, st, err := load(tr, c.cat, p)
	if err != nil || t == nil {
		return true, err
	}
	r := st.Replica(p.Region)
	if r == nil {
		return true, nil
	}
	err = s.deleteReplica(ctx, p.Region, t.Name, st)
	if err != nil && since(r.Since) < s.cfg.CreateTimeout {
		s.cfg.Logger.Warn("globaltables: replica deletion, region unreachable", "table", t.Name, "region", p.Region, "err", err)
		return false, nil
	}
	_ = s.cfg.Replicator.Stop(ctx, s.spec(t, st, p.Region))
	st.RemoveReplica(p.Region)
	if len(st.Replicas) <= 1 {
		// Only the local replica left: a regional table again (its stream
		// stays enabled).
		if err := Put(t, nil); err != nil {
			return false, err
		}
		if t.Status == catalog.StatusUpdating {
			t.Status = catalog.StatusActive
		}
		return true, c.cat.Save(tr, t)
	}
	if err := settle(tr, c.cat, t, st); err != nil {
		return false, err
	}
	s.pushState(ctx, t, st, false)
	return true, nil
}

func (s *Service) stepDisassociate(ctx context.Context, c *cell, tr fdb.Transaction, p replicaParams) (bool, error) {
	t, st, err := load(tr, c.cat, p)
	if err != nil || t == nil {
		return true, err
	}
	// WAIT_FOR_REPLICATION: every write made here has reached the others.
	for _, r := range st.Regions() {
		if r == s.cfg.Region {
			continue
		}
		done, err := s.cfg.Replicator.Drain(ctx, s.spec(t, st, r))
		if err != nil || !done {
			return false, nil
		}
	}
	for _, r := range st.Regions() {
		if r == s.cfg.Region || s.cfg.Peers[r] == "" {
			continue
		}
		err := s.callReplica(ctx, r, opRemoveRegion, t.Name, st, st.tableID(r), func(id string) any {
			return tableGroupRequest{Table: t.Name, Group: st.Group, Region: s.cfg.Region, ID: id, RegionID: t.ID}
		})
		if err != nil && !errors.Is(err, errNoReplica) {
			s.cfg.Logger.Warn("globaltables: disassociate, region unreachable", "table", t.Name, "region", r, "err", err)
			return false, nil
		}
		_ = s.cfg.Replicator.Stop(ctx, s.spec(t, st, r))
	}
	if err := Put(t, nil); err != nil {
		return false, err
	}
	t.Status = catalog.StatusActive
	return true, c.cat.Save(tr, t)
}

func (s *Service) stepLeave(ctx context.Context, p replicaParams) (bool, error) {
	for _, r := range p.Regions {
		if s.cfg.Peers[r] == "" {
			continue
		}
		if err := s.peers.call(ctx, r, opRemoveRegion, tableGroupRequest{Table: p.Table, Group: p.Group, Region: s.cfg.Region, RegionID: p.ID}, nil); err != nil {
			s.cfg.Logger.Warn("globaltables: leave, region unreachable", "table", p.Table, "region", r, "err", err)
			return false, nil
		}
	}
	return true, nil
}

// stepStrong settles a table of the multi-region cell: replicas and
// witness CREATING or UPDATING become ACTIVE (every serving region reads
// the same descriptor: nothing to copy), DELETING ones are removed; with no
// other participant left, the table belongs to the region of the request.
func (s *Service) stepStrong(ctx context.Context, c *cell, tr fdb.Transaction, p replicaParams) (bool, error) {
	t, st, err := load(tr, c.cat, p)
	if err != nil || t == nil {
		return true, err
	}
	now := s.now()
	out := st.Replicas[:0]
	for _, r := range st.Replicas {
		switch r.Status {
		case StatusDeleting:
			continue
		case StatusCreating, StatusUpdating:
			r.Status, r.Since = StatusActive, now
		}
		out = append(out, r)
	}
	st.Replicas = out
	ws := st.Witnesses[:0]
	for _, w := range st.Witnesses {
		if w.Status == StatusDeleting {
			continue
		}
		w.Status = StatusActive
		ws = append(ws, w)
	}
	st.Witnesses = ws
	if len(st.Replicas) <= 1 {
		st = &State{Group: st.Group, Owner: p.Region}
	}
	if err := settle(tr, c.cat, t, st); err != nil {
		return false, err
	}
	s.strongChanged(ctx, t.Name)
	return true, nil
}

// deleteHook: a replica of a STRONG table is never dropped alone; an MREC
// or 2017 replica dropped by DeleteTable leaves its group (job actLeave).
func (s *Service) deleteHook(c *cell) catalog.DeleteHook {
	return func(tr fdb.Transaction, t *catalog.Table) error {
		st := Get(t)
		if !st.Global() {
			return nil
		}
		if st.Strong() {
			return validation(MsgStrongDelete)
		}
		var others []string
		for _, r := range st.Regions() {
			if r != s.cfg.Region {
				others = append(others, r)
			}
		}
		if len(others) == 0 {
			return nil
		}
		_, err := c.cat.Jobs.EnqueueTx(tr, KindReplica, replicaParams{Action: actLeave, Table: t.Name, ID: t.ID, Group: st.Group, Regions: others}, nil)
		return err
	}
}

// createInput is the CreateTable request of a copy of t (replica in
// another region, or the table moved to the multi-region cell): keys,
// indexes, capacity, table class; with stream NEW_AND_OLD_IMAGES for an
// MREC replica, t's own stream otherwise. Deletion protection, tags, TTL
// and PITR are not synchronized (developer guide).
func createInput(cat *catalog.Catalog, t *catalog.Table, mrec bool) *api.CreateTableInput {
	d := cat.Describe(t, 0, 0)
	in := &api.CreateTableInput{TableName: api.Ptr(t.Name), KeySchema: d.KeySchema, AttributeDefinitions: d.AttributeDefinitions}
	if t.Billing.Mode == catalog.BillingPayPerRequest {
		in.BillingMode = api.Ptr(api.BillingMode(catalog.BillingPayPerRequest))
	} else {
		in.BillingMode = api.Ptr(api.BillingMode(catalog.BillingProvisioned))
		in.ProvisionedThroughput = &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(t.Billing.Read), WriteCapacityUnits: api.Ptr(t.Billing.Write)}
	}
	in.OnDemandThroughput = d.OnDemandThroughput
	for _, l := range d.LocalSecondaryIndexes {
		in.LocalSecondaryIndexes = append(in.LocalSecondaryIndexes, api.LocalSecondaryIndex{IndexName: l.IndexName, KeySchema: l.KeySchema, Projection: l.Projection})
	}
	for _, g := range d.GlobalSecondaryIndexes {
		if ix := t.Index(*g.IndexName); ix != nil && ix.Status == catalog.StatusDeleting {
			continue // the attributes of its key are no longer defined
		}
		gi := api.GlobalSecondaryIndex{IndexName: g.IndexName, KeySchema: g.KeySchema, Projection: g.Projection, OnDemandThroughput: g.OnDemandThroughput}
		if t.Billing.Mode != catalog.BillingPayPerRequest && g.ProvisionedThroughput != nil {
			gi.ProvisionedThroughput = &api.ProvisionedThroughput{ReadCapacityUnits: g.ProvisionedThroughput.ReadCapacityUnits, WriteCapacityUnits: g.ProvisionedThroughput.WriteCapacityUnits}
		}
		in.GlobalSecondaryIndexes = append(in.GlobalSecondaryIndexes, gi)
	}
	switch {
	case mrec:
		in.StreamSpecification = &api.StreamSpecification{StreamEnabled: api.Ptr(true), StreamViewType: api.Ptr(api.StreamViewType("NEW_AND_OLD_IMAGES"))}
	case t.Stream.Enabled:
		in.StreamSpecification = &api.StreamSpecification{StreamEnabled: api.Ptr(true), StreamViewType: api.Ptr(api.StreamViewType(t.Stream.ViewType))}
	}
	if t.TableClass != "" {
		in.TableClass = api.Ptr(api.TableClass(t.TableClass))
	}
	return in
}
