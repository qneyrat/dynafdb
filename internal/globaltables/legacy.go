package globaltables

import (
	"context"
	"errors"
	"sort"
	"strconv"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Global tables version 2017.11.29 (docs/global-tables.md §7): a group of
// existing, empty tables of the same name, one per region, joined by
// CreateGlobalTable. Every member keeps its own copy of the State
// (Version 2017), pushed by the region that changes the group. Items are
// replicated by the Replicator like MREC (NoReplication: not at all); the
// aws:rep:* attributes are not written (open: the replicator's business).

func msgGlobalTableNotFound(name string) string {
	return "Global table not found: Global table with name: " + name + " does not exist."
}

func msgGlobalTableExists(name string) string {
	return "Global table already exists: " + name
}

func msgTableNotFoundIn(name, region string) string {
	return "Table: " + name + " not found in Region " + region
}

const (
	msgSameKeys       = invalid + "Replica tables must have the same key schema"
	msgStreamRequired = invalid + "Replica tables must have streams enabled with the stream view type NEW_AND_OLD_IMAGES"
	msgEmpty          = invalid + "Replica tables must be empty"
	msgSameGSIs       = invalid + "Replica tables must have the same global secondary indexes"
	msgSameLSIs       = invalid + "Replica tables must have the same local secondary indexes"
	msgSameWrite      = invalid + "Replica tables must have the same write capacity settings"
	msgGroupLocal     = invalid + "The replication group must include the Region of the request"
)

// member of a 2017 group, as described by its region.
type legacyMember struct {
	region string
	desc   *describeResponse
}

func (s *Service) describeIn(ctx context.Context, c *cell, region, name string) (*describeResponse, error) {
	if region == s.cfg.Region {
		t, items, size, err := lookup(ctx, c.cat, name)
		if err != nil {
			return nil, err
		}
		if t == nil || t.Status == catalog.StatusDeleting || (c.role == Strong && !Get(t).VisibleTo(s.cfg.Region)) {
			return &describeResponse{}, nil
		}
		return &describeResponse{Exists: true, ID: t.ID, Status: t.Status, Items: items, State: Get(t), Desc: c.cat.Describe(t, items, size)}, nil
	}
	var out describeResponse
	if err := s.peers.call(ctx, region, opDescribe, describeRequest{Table: name}, &out); err != nil {
		var pe *peerError
		if asPeerError(err, &pe) && pe.Code != "" {
			return nil, protocol.NewInternalServerError("")
		}
		return nil, protocol.NewServiceUnavailable(msgPeerDown(region))
	}
	return &out, nil
}

func keysOf(d *api.TableDescription) string {
	types := map[string]string{}
	for _, a := range d.AttributeDefinitions {
		types[str(a.AttributeName)] = string(*a.AttributeType)
	}
	k := ""
	for _, e := range d.KeySchema {
		k += str(e.AttributeName) + ":" + string(*e.KeyType) + ":" + types[str(e.AttributeName)] + ";"
	}
	return k
}

func indexesOf(d *api.TableDescription, global bool) string {
	var out []string
	if global {
		for _, g := range d.GlobalSecondaryIndexes {
			x := str(g.IndexName) + "("
			for _, e := range g.KeySchema {
				x += str(e.AttributeName) + ":" + string(*e.KeyType) + ","
			}
			out = append(out, x+")")
		}
	} else {
		for _, l := range d.LocalSecondaryIndexes {
			x := str(l.IndexName) + "("
			for _, e := range l.KeySchema {
				x += str(e.AttributeName) + ":" + string(*e.KeyType) + ","
			}
			out = append(out, x+")")
		}
	}
	sort.Strings(out)
	return strconvJoin(out)
}

func strconvJoin(s []string) string {
	r := ""
	for _, x := range s {
		r += x + "|"
	}
	return r
}

func writeOf(d *api.TableDescription) string {
	mode := catalog.BillingProvisioned
	if d.BillingModeSummary != nil && d.BillingModeSummary.BillingMode != nil {
		mode = string(*d.BillingModeSummary.BillingMode)
	}
	if mode == catalog.BillingPayPerRequest {
		return mode
	}
	var w int64
	if d.ProvisionedThroughput != nil && d.ProvisionedThroughput.WriteCapacityUnits != nil {
		w = *d.ProvisionedThroughput.WriteCapacityUnits
	}
	return mode + ":" + strconv.FormatInt(w, 10)
}

// checkMembers applies the 2017 preconditions to the members, in the order
// of the developer guide (globaltables_reqs_bestpractices).
func checkMembers(ms []legacyMember) error {
	ref := ms[0].desc.Desc
	for _, m := range ms {
		if keysOf(m.desc.Desc) != keysOf(ref) {
			return validation(msgSameKeys)
		}
	}
	for _, m := range ms {
		ss := m.desc.Desc.StreamSpecification
		if ss == nil || ss.StreamEnabled == nil || !*ss.StreamEnabled || ss.StreamViewType == nil || *ss.StreamViewType != "NEW_AND_OLD_IMAGES" {
			return validation(msgStreamRequired)
		}
	}
	for _, m := range ms {
		if m.desc.Items > 0 {
			return validation(msgEmpty)
		}
	}
	for _, m := range ms {
		if indexesOf(m.desc.Desc, true) != indexesOf(ref, true) {
			return validation(msgSameGSIs)
		}
	}
	for _, m := range ms {
		if indexesOf(m.desc.Desc, false) != indexesOf(ref, false) {
			return validation(msgSameLSIs)
		}
	}
	for _, m := range ms {
		if writeOf(m.desc.Desc) != writeOf(ref) {
			return validation(msgSameWrite)
		}
	}
	return nil
}

func (s *Service) globalTableDescription(name string, st *State) *api.GlobalTableDescription {
	d := &api.GlobalTableDescription{
		GlobalTableName:   api.Ptr(name),
		GlobalTableArn:    api.Ptr(api.GlobalTableARN("aws", s.cfg.Account, name)),
		CreationDateTime:  api.NewTimestamp(st.Created),
		GlobalTableStatus: api.Ptr(api.GlobalTableStatus(st.GlobalStatus)),
		ReplicationGroup:  []api.ReplicaDescription{},
	}
	for _, r := range st.Replicas {
		d.ReplicationGroup = append(d.ReplicationGroup, api.ReplicaDescription{RegionName: api.Ptr(r.Region), ReplicaStatus: api.Ptr(api.ReplicaStatus(r.Status))})
	}
	return d
}

func (s *Service) createGlobalTable(ctx context.Context, c *cell, in *api.CreateGlobalTableInput) (*api.CreateGlobalTableOutput, error) {
	var cs constraints
	cs.tableName(in.GlobalTableName, "globalTableName")
	if in.ReplicationGroup == nil {
		cs.null("replicationGroup")
	}
	for i, r := range in.ReplicationGroup {
		cs.requireStr(r.RegionName, "replicationGroup."+strconv.Itoa(i+1)+".member.regionName")
	}
	if err := cs.err(); err != nil {
		return nil, err
	}
	name := *in.GlobalTableName
	seen := map[string]bool{}
	var regions []string
	for _, r := range in.ReplicationGroup {
		region := *r.RegionName
		if !s.cfg.known(region) || (region != s.cfg.Region && s.cfg.Peers[region] == "") {
			return nil, validation(msgUnknownRegion(region))
		}
		if seen[region] {
			return nil, validation(MsgOnePerRegion)
		}
		seen[region] = true
		regions = append(regions, region)
	}
	if !seen[s.cfg.Region] {
		return nil, validation(msgGroupLocal + " (" + s.cfg.Region + ")")
	}
	sort.Strings(regions)
	var ms []legacyMember
	for _, r := range regions {
		d, err := s.describeIn(ctx, c, r, name)
		if err != nil {
			return nil, err
		}
		if d.Exists && d.State.Global() {
			return nil, protocol.NewGlobalTableAlreadyExistsException(msgGlobalTableExists(name))
		}
		ms = append(ms, legacyMember{region: r, desc: d})
	}
	for _, m := range ms {
		if !m.desc.Exists {
			return nil, protocol.NewTableNotFoundException(msgTableNotFoundIn(name, m.region))
		}
	}
	if err := checkMembers(ms); err != nil {
		return nil, err
	}
	now := s.cfg.Now()
	st := &State{Group: protocol.NewUUID(), Version: api.GlobalTableVersion2017, GlobalStatus: StatusCreating, Created: now}
	for i, r := range regions {
		rep := newReplica(r, now.UnixMilli(), StatusActive)
		rep.TableID = ms[i].desc.ID
		st.Replicas = append(st.Replicas, rep)
	}
	if err := s.legacyCommit(ctx, c, name, ms[indexOf(regions, s.cfg.Region)].desc.ID, st, ""); err != nil {
		return nil, err
	}
	return &api.CreateGlobalTableOutput{GlobalTableDescription: s.globalTableDescription(name, st)}, nil
}

func indexOf(xs []string, x string) int {
	for i, y := range xs {
		if y == x {
			return i
		}
	}
	return -1
}

// legacyCommit saves st on the local table (whose state must still be
// prev's group, "" for none) and enqueues the job that pushes it to the
// members and sets the group ACTIVE.
func (s *Service) legacyCommit(ctx context.Context, c *cell, name, id string, st *State, prevGroup string) error {
	t0, _, _, err := lookup(ctx, c.cat, name)
	if err != nil {
		return err
	}
	if t0 == nil || t0.ID != id {
		return protocol.NewTableNotFoundException(msgTableNotFoundIn(name, s.cfg.Region))
	}
	_, err = catalog.RunMarked(ctx, c.cat, t0, func(tr fdb.Transaction) (struct{}, error) {
		cur, err := c.cat.ReadForUpdate(tr, name)
		if err != nil {
			return struct{}{}, err
		}
		if cur == nil || cur.ID != id || cur.Status == catalog.StatusDeleting {
			return struct{}{}, protocol.NewTableNotFoundException(msgTableNotFoundIn(name, s.cfg.Region))
		}
		cs := Get(cur)
		if prevGroup == "" && cs.Global() {
			return struct{}{}, protocol.NewGlobalTableAlreadyExistsException(msgGlobalTableExists(name))
		}
		if prevGroup != "" && (cs == nil || cs.Group != prevGroup || cs.Pending()) {
			return struct{}{}, protocol.NewResourceInUseException(MsgBusy + name)
		}
		t := cur.Clone()
		if err := Put(t, clone(st)); err != nil {
			return struct{}{}, err
		}
		if err := c.cat.Save(tr, t); err != nil {
			return struct{}{}, err
		}
		_, err = c.cat.Jobs.EnqueueTx(tr, KindReplica, replicaParams{Action: actLegacy, Table: name, ID: id, Group: st.Group, Region: s.cfg.Region}, nil)
		return struct{}{}, err
	})
	return err
}

func (s *Service) legacyState(ctx context.Context, c *cell, name string) (*catalog.Table, *State, error) {
	t, _, _, err := lookup(ctx, c.cat, name)
	if err != nil {
		return nil, nil, err
	}
	if t == nil || t.Status == catalog.StatusDeleting {
		return nil, nil, protocol.NewGlobalTableNotFoundException(msgGlobalTableNotFound(name))
	}
	st := Get(t)
	if !st.Legacy() {
		return nil, nil, protocol.NewGlobalTableNotFoundException(msgGlobalTableNotFound(name))
	}
	return t, st, nil
}

func (s *Service) describeGlobalTable(ctx context.Context, c *cell, in *api.DescribeGlobalTableInput) (*api.DescribeGlobalTableOutput, error) {
	var cs constraints
	cs.tableName(in.GlobalTableName, "globalTableName")
	if err := cs.err(); err != nil {
		return nil, err
	}
	_, st, err := s.legacyState(ctx, c, *in.GlobalTableName)
	if err != nil {
		return nil, err
	}
	return &api.DescribeGlobalTableOutput{GlobalTableDescription: s.globalTableDescription(*in.GlobalTableName, st)}, nil
}

func (s *Service) updateGlobalTable(ctx context.Context, c *cell, in *api.UpdateGlobalTableInput) (*api.UpdateGlobalTableOutput, error) {
	var cs constraints
	cs.tableName(in.GlobalTableName, "globalTableName")
	if in.ReplicaUpdates == nil {
		cs.null("replicaUpdates")
	}
	for i, u := range in.ReplicaUpdates {
		p := "replicaUpdates." + strconv.Itoa(i+1) + ".member."
		if u.Create != nil {
			cs.requireStr(u.Create.RegionName, p+"create.regionName")
		}
		if u.Delete != nil {
			cs.requireStr(u.Delete.RegionName, p+"delete.regionName")
		}
	}
	if err := cs.err(); err != nil {
		return nil, err
	}
	for _, u := range in.ReplicaUpdates {
		if len(u.Actions()) != 1 {
			return nil, validation(MsgOneAction)
		}
	}
	name := *in.GlobalTableName
	t, st, err := s.legacyState(ctx, c, name)
	if err != nil {
		return nil, err
	}
	if st.Pending() {
		return nil, protocol.NewResourceInUseException(MsgBusy + name)
	}
	ns := clone(st)
	now := s.now()
	var added []string
	for _, u := range in.ReplicaUpdates {
		if u.Create != nil {
			r := *u.Create.RegionName
			if !s.cfg.known(r) || (r != s.cfg.Region && s.cfg.Peers[r] == "") {
				return nil, validation(msgUnknownRegion(r))
			}
			if ns.Replica(r) != nil {
				return nil, protocol.NewReplicaAlreadyExistsException("Replica already exists in Region " + r)
			}
			ns.Replicas = append(ns.Replicas, newReplica(r, now, StatusActive))
			added = append(added, r)
		} else {
			r := *u.Delete.RegionName
			if ns.Replica(r) == nil {
				return nil, protocol.NewReplicaNotFoundException("Replica not found in Region " + r)
			}
			if r == s.cfg.Region {
				return nil, validation(MsgLocalDelete)
			}
			ns.RemoveReplica(r)
		}
	}
	if len(added) > 0 {
		var ms []legacyMember
		for _, r := range append(st.Regions(), added...) {
			d, err := s.describeIn(ctx, c, r, name)
			if err != nil {
				return nil, err
			}
			if !d.Exists {
				return nil, protocol.NewTableNotFoundException(msgTableNotFoundIn(name, r))
			}
			if indexOf(added, r) >= 0 && d.State.Global() {
				return nil, protocol.NewGlobalTableAlreadyExistsException(msgGlobalTableExists(name))
			}
			ms = append(ms, legacyMember{region: r, desc: d})
		}
		if err := checkMembers(ms); err != nil {
			return nil, err
		}
		for _, m := range ms {
			if r := ns.Replica(m.region); r != nil {
				r.TableID = m.desc.ID
			}
		}
	}
	// Regions removed: told to leave (their tables stay, regional).
	for _, r := range st.Regions() {
		if ns.Replica(r) == nil && s.cfg.Peers[r] != "" {
			// A region with no table of the group left is out already.
			if err := s.putState(ctx, r, st.tableID(r), t, ns, false); err != nil && !errors.Is(err, errNoReplica) {
				return nil, protocol.NewServiceUnavailable(msgPeerDown(r))
			}
		}
	}
	ns.GlobalStatus = StatusUpdating
	if err := s.legacyCommit(ctx, c, name, t.ID, ns, st.Group); err != nil {
		return nil, err
	}
	return &api.UpdateGlobalTableOutput{GlobalTableDescription: s.globalTableDescription(name, ns)}, nil
}

func (s *Service) listGlobalTables(ctx context.Context, c *cell, in *api.ListGlobalTablesInput) (*api.ListGlobalTablesOutput, error) {
	var cs constraints
	if in.Limit != nil && *in.Limit < api.MinListGlobalTablesLimit {
		cs.add(strconv.Itoa(int(*in.Limit)), "limit", consMinValue+"1")
	}
	if in.ExclusiveStartGlobalTableName != nil {
		cs.tableName(in.ExclusiveStartGlobalTableName, "exclusiveStartGlobalTableName")
	}
	if err := cs.err(); err != nil {
		return nil, err
	}
	limit := api.DefaultListGlobalTablesLimit
	if in.Limit != nil && int(*in.Limit) < limit {
		limit = int(*in.Limit)
	}
	out := &api.ListGlobalTablesOutput{GlobalTables: []api.GlobalTable{}}
	if c.role == Strong {
		return out, nil // STRONG tables are version 2019
	}
	start := str(in.ExclusiveStartGlobalTableName)
	for {
		type page struct {
			names []string
			more  bool
			ts    []*catalog.Table
		}
		p, err := fdbx.Read(ctx, c.cat.DB(), func(tr fdb.ReadTransaction) (page, error) {
			names, more, err := c.cat.ListNames(tr, start, 100)
			if err != nil {
				return page{}, err
			}
			pg := page{names: names, more: more}
			for _, n := range names {
				t, err := c.cat.Lookup(tr, n)
				if err != nil {
					return page{}, err
				}
				pg.ts = append(pg.ts, t)
			}
			return pg, nil
		})
		if err != nil {
			return nil, err
		}
		for i, t := range p.ts {
			st := (*State)(nil)
			if t != nil && t.Status != catalog.StatusDeleting {
				st = Get(t)
			}
			if !st.Legacy() || (in.RegionName != nil && st.Replica(*in.RegionName) == nil) {
				continue
			}
			if len(out.GlobalTables) == limit {
				out.LastEvaluatedGlobalTableName = out.GlobalTables[limit-1].GlobalTableName
				return out, nil
			}
			g := api.GlobalTable{GlobalTableName: api.Ptr(p.names[i]), ReplicationGroup: []api.Replica{}}
			for _, r := range st.Regions() {
				g.ReplicationGroup = append(g.ReplicationGroup, api.Replica{RegionName: api.Ptr(r)})
			}
			out.GlobalTables = append(out.GlobalTables, g)
		}
		if !p.more || len(p.names) == 0 {
			return out, nil
		}
		start = p.names[len(p.names)-1]
	}
}

func (s *Service) describeGlobalTableSettings(ctx context.Context, c *cell, in *api.DescribeGlobalTableSettingsInput) (*api.DescribeGlobalTableSettingsOutput, error) {
	var cs constraints
	cs.tableName(in.GlobalTableName, "globalTableName")
	if err := cs.err(); err != nil {
		return nil, err
	}
	name := *in.GlobalTableName
	_, st, err := s.legacyState(ctx, c, name)
	if err != nil {
		return nil, err
	}
	return &api.DescribeGlobalTableSettingsOutput{GlobalTableName: api.Ptr(name), ReplicaSettings: s.replicaSettings(ctx, c, name, st)}, nil
}

func (s *Service) replicaSettings(ctx context.Context, c *cell, name string, st *State) []api.ReplicaSettingsDescription {
	out := []api.ReplicaSettingsDescription{}
	for _, r := range st.Replicas {
		rs := api.ReplicaSettingsDescription{RegionName: api.Ptr(r.Region), ReplicaStatus: api.Ptr(api.ReplicaStatus(r.Status))}
		if d, err := s.describeIn(ctx, c, r.Region, name); err == nil && d.Exists && d.Desc != nil {
			dd := d.Desc
			mode := catalog.BillingProvisioned
			if dd.BillingModeSummary != nil {
				rs.ReplicaBillingModeSummary = dd.BillingModeSummary
				mode = string(*dd.BillingModeSummary.BillingMode)
			}
			var rd, wr int64
			if mode != catalog.BillingPayPerRequest && dd.ProvisionedThroughput != nil {
				rd, wr = *dd.ProvisionedThroughput.ReadCapacityUnits, *dd.ProvisionedThroughput.WriteCapacityUnits
			}
			rs.ReplicaProvisionedReadCapacityUnits, rs.ReplicaProvisionedWriteCapacityUnits = api.Ptr(rd), api.Ptr(wr)
			for _, g := range dd.GlobalSecondaryIndexes {
				gs := api.ReplicaGlobalSecondaryIndexSettingsDescription{IndexName: g.IndexName, IndexStatus: g.IndexStatus}
				var gr, gw int64
				if g.ProvisionedThroughput != nil {
					gr, gw = *g.ProvisionedThroughput.ReadCapacityUnits, *g.ProvisionedThroughput.WriteCapacityUnits
				}
				gs.ProvisionedReadCapacityUnits, gs.ProvisionedWriteCapacityUnits = api.Ptr(gr), api.Ptr(gw)
				rs.ReplicaGlobalSecondaryIndexSettings = append(rs.ReplicaGlobalSecondaryIndexSettings, gs)
			}
			rs.ReplicaTableClassSummary = dd.TableClassSummary
		}
		out = append(out, rs)
	}
	return out
}

// updateGlobalTableSettings applies the write capacity and the billing mode
// to every replica (and their GSIs), the read capacity per replica. The
// autoscaling members are accepted and ignored (nothing is applied:
// docs/global-tables.md §10).
func (s *Service) updateGlobalTableSettings(ctx context.Context, c *cell, in *api.UpdateGlobalTableSettingsInput) (*api.UpdateGlobalTableSettingsOutput, error) {
	var cs constraints
	cs.tableName(in.GlobalTableName, "globalTableName")
	cs.enum((*string)(in.GlobalTableBillingMode), "globalTableBillingMode", catalog.BillingProvisioned, catalog.BillingPayPerRequest)
	cs.minInt(in.GlobalTableProvisionedWriteCapacityUnits, "globalTableProvisionedWriteCapacityUnits", 1)
	if g := in.GlobalTableGlobalSecondaryIndexSettingsUpdate; g != nil {
		if len(g) < api.MinGSISettingsUpdates {
			cs.add("[]", "globalTableGlobalSecondaryIndexSettingsUpdate", consMinLen+"1")
		}
		if len(g) > api.MaxGSISettingsUpdates {
			cs.add("["+strconv.Itoa(len(g))+" members]", "globalTableGlobalSecondaryIndexSettingsUpdate", consMaxLen+"20")
		}
		for i, u := range g {
			p := "globalTableGlobalSecondaryIndexSettingsUpdate." + strconv.Itoa(i+1) + ".member."
			cs.requireStr(u.IndexName, p+"indexName")
			cs.minInt(u.ProvisionedWriteCapacityUnits, p+"provisionedWriteCapacityUnits", 1)
		}
	}
	if r := in.ReplicaSettingsUpdate; r != nil {
		if len(r) < api.MinReplicaSettingsUpdates {
			cs.add("[]", "replicaSettingsUpdate", consMinLen+"1")
		}
		if len(r) > api.MaxReplicaSettingsUpdates {
			cs.add("["+strconv.Itoa(len(r))+" members]", "replicaSettingsUpdate", consMaxLen+"50")
		}
		for i, u := range r {
			p := "replicaSettingsUpdate." + strconv.Itoa(i+1) + ".member."
			cs.requireStr(u.RegionName, p+"regionName")
			cs.minInt(u.ReplicaProvisionedReadCapacityUnits, p+"replicaProvisionedReadCapacityUnits", 1)
			cs.enum((*string)(u.ReplicaTableClass), p+"replicaTableClass", "STANDARD", "STANDARD_INFREQUENT_ACCESS")
		}
	}
	if err := cs.err(); err != nil {
		return nil, err
	}
	name := *in.GlobalTableName
	_, st, err := s.legacyState(ctx, c, name)
	if err != nil {
		return nil, err
	}
	reads := map[string]*api.ReplicaSettingsUpdate{}
	for i, u := range in.ReplicaSettingsUpdate {
		if st.Replica(*u.RegionName) == nil {
			return nil, protocol.NewReplicaNotFoundException("Replica not found in Region " + *u.RegionName)
		}
		reads[*u.RegionName] = &in.ReplicaSettingsUpdate[i]
	}
	local, err := s.describeIn(ctx, c, s.cfg.Region, name)
	if err != nil {
		return nil, err
	}
	gsis := map[string]bool{}
	for _, g := range local.Desc.GlobalSecondaryIndexes {
		gsis[str(g.IndexName)] = true
	}
	for _, g := range in.GlobalTableGlobalSecondaryIndexSettingsUpdate {
		if !gsis[*g.IndexName] {
			return nil, protocol.NewIndexNotFoundException("Index not found: " + *g.IndexName)
		}
	}
	for _, u := range in.ReplicaSettingsUpdate {
		for _, g := range u.ReplicaGlobalSecondaryIndexSettingsUpdate {
			if !gsis[str(g.IndexName)] {
				return nil, protocol.NewIndexNotFoundException("Index not found: " + str(g.IndexName))
			}
		}
	}
	for _, r := range st.Regions() {
		d, err := s.describeIn(ctx, c, r, name)
		if err != nil {
			return nil, err
		}
		if !d.Exists {
			continue
		}
		ut := settingsUpdate(name, d.Desc, in, reads[r])
		if ut == nil {
			continue
		}
		if r == s.cfg.Region {
			_, err = c.cat.UpdateTable(ctx, ut)
		} else {
			err = s.peers.call(ctx, r, opUpdateTable, updateTableRequest{Input: ut, ID: d.ID}, nil)
			var pe *peerError
			if asPeerError(err, &pe) && pe.Code != "" {
				err = &protocol.Error{Type: protocol.NSDynamoDB + pe.Code, Message: pe.Message, Status: 400}
			}
		}
		if err != nil && !protocol.IsError(err, "ValidationException") {
			return nil, err
		}
	}
	return &api.UpdateGlobalTableSettingsOutput{GlobalTableName: api.Ptr(name), ReplicaSettings: s.replicaSettings(ctx, c, name, st)}, nil
}

// settingsUpdate is the UpdateTable of one region for
// UpdateGlobalTableSettings (nil when nothing changes there).
func settingsUpdate(name string, d *api.TableDescription, in *api.UpdateGlobalTableSettingsInput, rs *api.ReplicaSettingsUpdate) *api.UpdateTableInput {
	ut := &api.UpdateTableInput{TableName: api.Ptr(name)}
	changed := false
	mode := catalog.BillingProvisioned
	if d.BillingModeSummary != nil && d.BillingModeSummary.BillingMode != nil {
		mode = string(*d.BillingModeSummary.BillingMode)
	}
	if in.GlobalTableBillingMode != nil && string(*in.GlobalTableBillingMode) != mode {
		ut.BillingMode = in.GlobalTableBillingMode
		mode = string(*in.GlobalTableBillingMode)
		changed = true
	}
	if mode == catalog.BillingProvisioned {
		var rd, wr int64 = 1, 1
		if d.ProvisionedThroughput != nil && d.ProvisionedThroughput.ReadCapacityUnits != nil && *d.ProvisionedThroughput.ReadCapacityUnits > 0 {
			rd, wr = *d.ProvisionedThroughput.ReadCapacityUnits, *d.ProvisionedThroughput.WriteCapacityUnits
		}
		nr, nw := rd, wr
		if in.GlobalTableProvisionedWriteCapacityUnits != nil {
			nw = *in.GlobalTableProvisionedWriteCapacityUnits
		}
		if rs != nil && rs.ReplicaProvisionedReadCapacityUnits != nil {
			nr = *rs.ReplicaProvisionedReadCapacityUnits
		}
		if nr != rd || nw != wr || ut.BillingMode != nil {
			ut.ProvisionedThroughput = &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(nr), WriteCapacityUnits: api.Ptr(nw)}
			changed = true
		}
		for _, g := range d.GlobalSecondaryIndexes {
			gr, gw := int64(1), int64(1)
			if g.ProvisionedThroughput != nil {
				gr, gw = *g.ProvisionedThroughput.ReadCapacityUnits, *g.ProvisionedThroughput.WriteCapacityUnits
			}
			ngr, ngw := gr, gw
			for _, u := range in.GlobalTableGlobalSecondaryIndexSettingsUpdate {
				if str(u.IndexName) == str(g.IndexName) && u.ProvisionedWriteCapacityUnits != nil {
					ngw = *u.ProvisionedWriteCapacityUnits
				}
			}
			if rs != nil {
				for _, u := range rs.ReplicaGlobalSecondaryIndexSettingsUpdate {
					if str(u.IndexName) == str(g.IndexName) && u.ProvisionedReadCapacityUnits != nil {
						ngr = *u.ProvisionedReadCapacityUnits
					}
				}
			}
			if ngr != gr || ngw != gw {
				ut.GlobalSecondaryIndexUpdates = append(ut.GlobalSecondaryIndexUpdates, api.GlobalSecondaryIndexUpdate{Update: &api.UpdateGlobalSecondaryIndexAction{
					IndexName: g.IndexName, ProvisionedThroughput: &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(ngr), WriteCapacityUnits: api.Ptr(ngw)}}})
				changed = true
			}
		}
	}
	if rs != nil && rs.ReplicaTableClass != nil {
		cur := ""
		if d.TableClassSummary != nil && d.TableClassSummary.TableClass != nil {
			cur = string(*d.TableClassSummary.TableClass)
		}
		if string(*rs.ReplicaTableClass) != cur {
			ut.TableClass = rs.ReplicaTableClass
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return ut
}

// stepLegacy pushes a 2017 group's state to its members, then sets it
// ACTIVE (and pushes again).
func (s *Service) stepLegacy(ctx context.Context, c *cell, tr fdb.Transaction, p replicaParams) (bool, error) {
	t, st, err := load(tr, c.cat, p)
	if err != nil || t == nil {
		return true, err
	}
	for _, r := range st.Regions() {
		if r == s.cfg.Region {
			continue
		}
		if err := s.putState(ctx, r, st.tableID(r), t, st, true); err != nil {
			s.cfg.Logger.Warn("globaltables: 2017 group, region unreachable", "table", t.Name, "region", r, "err", err)
			return false, nil
		}
	}
	st.GlobalStatus = StatusActive
	if err := Put(t, st); err != nil {
		return false, err
	}
	if err := c.cat.Save(tr, t); err != nil {
		return false, err
	}
	s.pushState(ctx, t, st, true)
	return true, nil
}
