package globaltables

import (
	"context"
	"encoding/json"
	"strconv"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// DescribeTableReplicaAutoScaling and UpdateTableReplicaAutoScaling
// (docs/global-tables.md §6.4, §6.5): the settings are recorded in
// Ext[ExtAutoScaling] and described back, never applied (no Application
// Auto Scaling; §10).

type autoScaling struct {
	Write    *api.AutoScalingSettingsUpdate                       `json:"write,omitempty"`
	GSIWrite map[string]*api.AutoScalingSettingsUpdate            `json:"gsiWrite,omitempty"`
	Read     map[string]*api.AutoScalingSettingsUpdate            `json:"read,omitempty"`
	GSIRead  map[string]map[string]*api.AutoScalingSettingsUpdate `json:"gsiRead,omitempty"`
}

const (
	msgMinMax     = invalid + "MinimumUnits must be less than or equal to MaximumUnits"
	msgOnDemand   = invalid + "Auto scaling cannot be configured on a table in PAY_PER_REQUEST billing mode"
	msgNoIndex    = invalid + "Index does not exist: "
	consPrintable = "Member must satisfy regular expression pattern: \\p{Print}+"
)

func asConstraints(c *constraints, u *api.AutoScalingSettingsUpdate, p string) {
	if u == nil {
		return
	}
	c.minInt(u.MinimumUnits, p+".minimumUnits", 1)
	c.minInt(u.MaximumUnits, p+".maximumUnits", 1)
	if u.AutoScalingRoleArn != nil {
		if n := utf8.RuneCountInString(*u.AutoScalingRoleArn); n < 1 {
			c.add(*u.AutoScalingRoleArn, p+".autoScalingRoleArn", consMinLen+"1")
		} else if n > api.MaxAutoScalingRoleArn {
			c.add(*u.AutoScalingRoleArn, p+".autoScalingRoleArn", consMaxLen+strconv.Itoa(api.MaxAutoScalingRoleArn))
		}
	}
	if sp := u.ScalingPolicyUpdate; sp != nil {
		if sp.PolicyName != nil {
			if n := utf8.RuneCountInString(*sp.PolicyName); n < 1 {
				c.add(*sp.PolicyName, p+".scalingPolicyUpdate.policyName", consMinLen+"1")
			} else if n > api.MaxAutoScalingPolicyName {
				c.add(*sp.PolicyName, p+".scalingPolicyUpdate.policyName", consMaxLen+strconv.Itoa(api.MaxAutoScalingPolicyName))
			}
		}
		if sp.TargetTrackingScalingPolicyConfiguration == nil {
			c.null(p + ".scalingPolicyUpdate.targetTrackingScalingPolicyConfiguration")
		} else if sp.TargetTrackingScalingPolicyConfiguration.TargetValue == nil {
			c.null(p + ".scalingPolicyUpdate.targetTrackingScalingPolicyConfiguration.targetValue")
		}
	}
}

func minMax(u *api.AutoScalingSettingsUpdate) error {
	if u != nil && u.MinimumUnits != nil && u.MaximumUnits != nil && *u.MinimumUnits > *u.MaximumUnits {
		return validation(msgMinMax)
	}
	return nil
}

// merge applies an update over the recorded settings (members present
// replace).
func merge(cur, u *api.AutoScalingSettingsUpdate) *api.AutoScalingSettingsUpdate {
	if u == nil {
		return cur
	}
	if cur == nil {
		c := *u
		return &c
	}
	c := *cur
	if u.AutoScalingDisabled != nil {
		c.AutoScalingDisabled = u.AutoScalingDisabled
	}
	if u.AutoScalingRoleArn != nil {
		c.AutoScalingRoleArn = u.AutoScalingRoleArn
	}
	if u.MinimumUnits != nil {
		c.MinimumUnits = u.MinimumUnits
	}
	if u.MaximumUnits != nil {
		c.MaximumUnits = u.MaximumUnits
	}
	if u.ScalingPolicyUpdate != nil {
		c.ScalingPolicyUpdate = u.ScalingPolicyUpdate
	}
	return &c
}

func asDescription(u *api.AutoScalingSettingsUpdate) *api.AutoScalingSettingsDescription {
	if u == nil {
		return nil
	}
	d := &api.AutoScalingSettingsDescription{AutoScalingDisabled: u.AutoScalingDisabled, AutoScalingRoleArn: u.AutoScalingRoleArn,
		MinimumUnits: u.MinimumUnits, MaximumUnits: u.MaximumUnits}
	if sp := u.ScalingPolicyUpdate; sp != nil {
		pd := api.AutoScalingPolicyDescription{PolicyName: sp.PolicyName}
		if tc := sp.TargetTrackingScalingPolicyConfiguration; tc != nil {
			pd.TargetTrackingScalingPolicyConfiguration = &api.AutoScalingTargetTrackingScalingPolicyConfigurationDescription{
				TargetValue: tc.TargetValue, DisableScaleIn: tc.DisableScaleIn, ScaleInCooldown: tc.ScaleInCooldown, ScaleOutCooldown: tc.ScaleOutCooldown}
		}
		d.ScalingPolicies = []api.AutoScalingPolicyDescription{pd}
	}
	return d
}

func getAutoScaling(t *catalog.Table) *autoScaling {
	var a autoScaling
	_, _ = t.GetExt(ExtAutoScaling, &a)
	return &a
}

// tableFor reads a table for the autoscaling operations (visible in this
// region, not DELETING).
func (s *Service) tableFor(ctx context.Context, c *cell, name string) (*catalog.Table, error) {
	t, _, _, err := lookup(ctx, c.cat, name)
	if err != nil {
		return nil, err
	}
	if t == nil || t.Status == catalog.StatusDeleting || (c.role == Strong && !Get(t).VisibleTo(s.cfg.Region)) {
		return nil, catalog.TableNotFound(name)
	}
	return t, nil
}

func (s *Service) autoScalingDescription(t *catalog.Table, status string) *api.TableAutoScalingDescription {
	a := getAutoScaling(t)
	st := Get(t)
	regions := []string{s.cfg.Region}
	statuses := map[string]string{s.cfg.Region: StatusActive}
	if st.Global() {
		regions = st.Regions()
		for _, r := range st.Replicas {
			statuses[r.Region] = r.Status
		}
	}
	d := &api.TableAutoScalingDescription{TableName: api.Ptr(t.Name), TableStatus: api.Ptr(api.TableStatus(status)), Replicas: []api.ReplicaAutoScalingDescription{}}
	for _, r := range regions {
		rd := api.ReplicaAutoScalingDescription{
			RegionName:    api.Ptr(r),
			ReplicaStatus: api.Ptr(api.ReplicaStatus(statuses[r])),
			ReplicaProvisionedReadCapacityAutoScalingSettings:  asDescription(a.Read[r]),
			ReplicaProvisionedWriteCapacityAutoScalingSettings: asDescription(a.Write),
		}
		for _, g := range t.GSIs {
			rd.GlobalSecondaryIndexes = append(rd.GlobalSecondaryIndexes, api.ReplicaGlobalSecondaryIndexAutoScalingDescription{
				IndexName:   api.Ptr(g.Name),
				IndexStatus: api.Ptr(api.IndexStatus(g.Status)),
				ProvisionedReadCapacityAutoScalingSettings:  asDescription(a.GSIRead[r][g.Name]),
				ProvisionedWriteCapacityAutoScalingSettings: asDescription(a.GSIWrite[g.Name]),
			})
		}
		d.Replicas = append(d.Replicas, rd)
	}
	return d
}

func (s *Service) describeAutoScaling(ctx context.Context, c *cell, in *api.DescribeTableReplicaAutoScalingInput) (*api.DescribeTableReplicaAutoScalingOutput, error) {
	if err := catalog.CheckTableName(in.TableName); err != nil {
		return nil, err
	}
	t, err := s.tableFor(ctx, c, *in.TableName)
	if err != nil {
		return nil, err
	}
	return &api.DescribeTableReplicaAutoScalingOutput{TableAutoScalingDescription: s.autoScalingDescription(t, t.Status)}, nil
}

func (s *Service) updateAutoScaling(ctx context.Context, c *cell, in *api.UpdateTableReplicaAutoScalingInput) (*api.UpdateTableReplicaAutoScalingOutput, error) {
	var cs constraints
	if in.TableName == nil {
		cs.null("tableName")
	}
	if in.GlobalSecondaryIndexUpdates != nil {
		cs.listMin(len(in.GlobalSecondaryIndexUpdates), api.MinAutoScalingUpdates, "globalSecondaryIndexUpdates", "[]")
		for i, g := range in.GlobalSecondaryIndexUpdates {
			asConstraints(&cs, g.ProvisionedWriteCapacityAutoScalingUpdate, "globalSecondaryIndexUpdates."+strconv.Itoa(i+1)+".member.provisionedWriteCapacityAutoScalingUpdate")
		}
	}
	asConstraints(&cs, in.ProvisionedWriteCapacityAutoScalingUpdate, "provisionedWriteCapacityAutoScalingUpdate")
	if in.ReplicaUpdates != nil {
		cs.listMin(len(in.ReplicaUpdates), api.MinAutoScalingUpdates, "replicaUpdates", "[]")
		for i, r := range in.ReplicaUpdates {
			p := "replicaUpdates." + strconv.Itoa(i+1) + ".member."
			cs.requireStr(r.RegionName, p+"regionName")
			asConstraints(&cs, r.ReplicaProvisionedReadCapacityAutoScalingUpdate, p+"replicaProvisionedReadCapacityAutoScalingUpdate")
			for j, g := range r.ReplicaGlobalSecondaryIndexUpdates {
				asConstraints(&cs, g.ProvisionedReadCapacityAutoScalingUpdate, p+"replicaGlobalSecondaryIndexUpdates."+strconv.Itoa(j+1)+".member.provisionedReadCapacityAutoScalingUpdate")
			}
		}
	}
	if err := cs.err(); err != nil {
		return nil, err
	}
	if err := catalog.CheckTableName(in.TableName); err != nil {
		return nil, err
	}
	name := *in.TableName
	t0, err := s.tableFor(ctx, c, name)
	if err != nil {
		return nil, err
	}
	if t0.Status != catalog.StatusActive {
		return nil, protocol.NewResourceInUseException(MsgBusy + name)
	}
	st := Get(t0)
	hasReplica := func(r string) bool {
		if st.Global() {
			return st.Replica(r) != nil
		}
		return r == s.cfg.Region
	}
	for _, r := range in.ReplicaUpdates {
		if !hasReplica(*r.RegionName) {
			return nil, validation(msgNoReplica(*r.RegionName))
		}
		for _, g := range r.ReplicaGlobalSecondaryIndexUpdates {
			if ix := t0.Index(str(g.IndexName)); ix == nil || !ix.Global {
				return nil, validation(msgNoIndex + str(g.IndexName))
			}
		}
	}
	for _, g := range in.GlobalSecondaryIndexUpdates {
		if ix := t0.Index(str(g.IndexName)); ix == nil || !ix.Global {
			return nil, validation(msgNoIndex + str(g.IndexName))
		}
	}
	checks := []*api.AutoScalingSettingsUpdate{in.ProvisionedWriteCapacityAutoScalingUpdate}
	for _, g := range in.GlobalSecondaryIndexUpdates {
		checks = append(checks, g.ProvisionedWriteCapacityAutoScalingUpdate)
	}
	for _, r := range in.ReplicaUpdates {
		checks = append(checks, r.ReplicaProvisionedReadCapacityAutoScalingUpdate)
		for _, g := range r.ReplicaGlobalSecondaryIndexUpdates {
			checks = append(checks, g.ProvisionedReadCapacityAutoScalingUpdate)
		}
	}
	for _, u := range checks {
		if err := minMax(u); err != nil {
			return nil, err
		}
	}
	if t0.Billing.Mode == catalog.BillingPayPerRequest {
		return nil, validation(msgOnDemand)
	}
	t, err := c.cat.Mutate(ctx, name, func(tr fdb.Transaction, t *catalog.Table) error {
		a := getAutoScaling(t)
		a.Write = merge(a.Write, in.ProvisionedWriteCapacityAutoScalingUpdate)
		for _, g := range in.GlobalSecondaryIndexUpdates {
			if a.GSIWrite == nil {
				a.GSIWrite = map[string]*api.AutoScalingSettingsUpdate{}
			}
			a.GSIWrite[*g.IndexName] = merge(a.GSIWrite[*g.IndexName], g.ProvisionedWriteCapacityAutoScalingUpdate)
		}
		for _, r := range in.ReplicaUpdates {
			if a.Read == nil {
				a.Read = map[string]*api.AutoScalingSettingsUpdate{}
			}
			a.Read[*r.RegionName] = merge(a.Read[*r.RegionName], r.ReplicaProvisionedReadCapacityAutoScalingUpdate)
			for _, g := range r.ReplicaGlobalSecondaryIndexUpdates {
				if a.GSIRead == nil {
					a.GSIRead = map[string]map[string]*api.AutoScalingSettingsUpdate{}
				}
				if a.GSIRead[*r.RegionName] == nil {
					a.GSIRead[*r.RegionName] = map[string]*api.AutoScalingSettingsUpdate{}
				}
				a.GSIRead[*r.RegionName][*g.IndexName] = merge(a.GSIRead[*r.RegionName][*g.IndexName], g.ProvisionedReadCapacityAutoScalingUpdate)
			}
		}
		return t.SetExt(ExtAutoScaling, a)
	})
	if err != nil {
		return nil, err
	}
	return &api.UpdateTableReplicaAutoScalingOutput{TableAutoScalingDescription: s.autoScalingDescription(t, catalog.StatusUpdating)}, nil
}

// admit refuses what a STRONG table does not support, before any read or
// write (docs/global-tables.md §9.6), and multi-account global tables.
func (s *Service) admit(ctx context.Context, c *cell, op string, tables []string, body []byte) error {
	switch op {
	case "CreateTable":
		if c.role == Regional {
			var in struct{ GlobalTableSourceArn json.RawMessage }
			if json.Unmarshal(body, &in) == nil && len(in.GlobalTableSourceArn) > 0 && string(in.GlobalTableSourceArn) != "null" {
				return validation(MsgMultiAccount)
			}
		}
	case "TransactWriteItems", "TransactGetItems":
		if c.role == Strong && s.anyStrong(ctx, c, tables) {
			return validation(MsgStrongTransactions)
		}
	case "ExecuteTransaction":
		if c.role == Strong {
			var in struct{ TransactStatements []struct{ Statement *string } }
			_ = json.Unmarshal(body, &in)
			var names []string
			for _, st := range in.TransactStatements {
				if n := StatementTable(str(st.Statement)); n != "" {
					names = append(names, n)
				}
			}
			if s.anyStrong(ctx, c, names) {
				return validation(MsgStrongTransactions)
			}
		}
	case "UpdateTimeToLive":
		if c.role == Strong {
			var in struct {
				TableName               *string
				TimeToLiveSpecification *struct{ Enabled *bool }
			}
			_ = json.Unmarshal(body, &in)
			if in.TimeToLiveSpecification != nil && in.TimeToLiveSpecification.Enabled != nil && *in.TimeToLiveSpecification.Enabled &&
				s.anyStrong(ctx, c, []string{str(in.TableName)}) {
				return validation(MsgStrongTTLUpdate)
			}
		}
	}
	return nil
}

func (s *Service) anyStrong(ctx context.Context, c *cell, names []string) bool {
	for _, n := range names {
		if n == "" {
			continue
		}
		t, _, _, err := lookup(ctx, c.cat, n)
		if err == nil && t != nil && Get(t).Strong() {
			return true
		}
	}
	return false
}

// StatementTable is the table a PartiQL statement names ("" when it does
// not parse). partiql.Parse bounds its cost: it refuses a statement longer
// than any request can carry (32768 bytes) before lexing it, and nesting
// past its depth limit. A statement past the 8192 characters PartiQL
// operations take but within that bound still names its table: the cell
// it goes to answers DynamoDB's ValidationException.
func StatementTable(s string) string {
	st, err := partiql.Parse(s)
	if err != nil || st == nil {
		return ""
	}
	switch {
	case st.Select != nil && st.Select.From != nil:
		return st.Select.From.Table
	case st.Target != nil:
		return st.Target.Table
	}
	return ""
}
