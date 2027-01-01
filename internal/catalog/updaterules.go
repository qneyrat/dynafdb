package catalog

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

const (
	msgStreamOnView   = "If stream is being enabled then UpdateViewType is required"
	msgStreamOffView  = "If stream is being disabled, then UpdateViewType must not be specified"
	msgOnlyOperation  = " modification must be the only operation in the request"
	msgClassLimit     = "Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s)."
	msgGSILimit       = "Subscriber limit exceeded: Number of global secondary indexes exceeds per-table limit of 20"
	msgIndexAndUnits  = "You cannot create or delete index while updating table IOPS"
	classChangesLimit = 2
	classChangesSpan  = 30 * 24 * time.Hour
)

// checkUpdate makes the checks of UpdateTable that need no table, in the
// service's order (ExtendDB suite: tests/test_update_table_gsi_key_schema_length.py,
// tests/python/test_update_table_sentences.py, test_warm_throughput_updates.py):
// the table class, each member on its own, the bounds of the capacity
// (tests/test_capacity_figure_bounds.py), the billing, the index actions,
// the stream, then the members that go alone.
func checkUpdate(in *api.UpdateTableInput, region string) error {
	if err := checkTableClass(in.TableClass); err != nil {
		return err
	}
	if err := updateMembers(in); err != nil {
		return err
	}
	if err := checkUnitBounds(in.ProvisionedThroughput); err != nil {
		return err
	}
	mode := billingMode(in.BillingMode, in.TableThroughputMode)
	switch {
	case mode == BillingPayPerRequest && in.ProvisionedThroughput != nil:
		return invalid(msgUnitsOnDemand)
	case mode == BillingProvisioned && in.ProvisionedThroughput == nil:
		return invalid("ProvisionedThroughput must be specified when BillingMode is PROVISIONED")
	}
	if err := checkMaxUnits(in.ProvisionedThroughput, region); err != nil {
		return err
	}
	online, deletes, err := checkIndexActions(in, region)
	if err != nil {
		return err
	}
	if s := in.StreamSpecification; s != nil {
		switch {
		case *s.StreamEnabled && s.StreamViewType == nil:
			return invalid(msgStreamOnView)
		case !*s.StreamEnabled && s.StreamViewType != nil:
			return invalid(msgStreamOffView)
		case online:
			return validation(MsgStreamAndIndex)
		}
	}
	if err := checkSSE(in.SSESpecification); err != nil {
		return err
	}
	return checkCompanions(in, mode != "" || in.ProvisionedThroughput != nil, deletes)
}

// checkIndexActions checks GlobalSecondaryIndexUpdates and reports whether
// it creates or deletes an index, and whether it deletes one.
func checkIndexActions(in *api.UpdateTableInput, region string) (online, deletes bool, err error) {
	seen := map[string]bool{}
	for _, u := range in.GlobalSecondaryIndexUpdates {
		var names []string
		if u.Create != nil {
			names, online = append(names, *u.Create.IndexName), true
		}
		if u.Update != nil {
			names = append(names, *u.Update.IndexName)
		}
		if u.Delete != nil {
			names, online, deletes = append(names, *u.Delete.IndexName), true, true
		}
		for _, n := range names {
			if seen[n] {
				return false, false, invalid(MsgGSIOneUpdatePerIndex + " Index: " + n)
			}
			seen[n] = true
		}
		switch {
		case len(names) == 0:
			return false, false, validation(MsgGSIUpdateNull)
		case len(names) > 1:
			return false, false, invalid("Only one global secondary index action is allowed per GlobalSecondaryIndexUpdate object")
		}
	}
	for _, u := range in.GlobalSecondaryIndexUpdates {
		switch {
		case u.Create != nil:
			if in.AttributeDefinitions == nil {
				return false, false, invalid("AttributeDefinitions is not specified for index: " + *u.Create.IndexName)
			}
			if _, err := createdGSI(u.Create, in.AttributeDefinitions); err != nil {
				return false, false, err
			}
			err = checkMaxUnits(u.Create.ProvisionedThroughput, region)
		case u.Update != nil:
			err = checkMaxUnits(u.Update.ProvisionedThroughput, region)
		}
		if err != nil {
			return false, false, err
		}
	}
	return online, deletes, nil
}

func createdGSI(c *api.CreateGlobalSecondaryIndexAction, defs []api.AttributeDefinition) (*Index, error) {
	return newGSI(c.IndexName, c.KeySchema, c.Projection, defs, keyRules{max: MaxGSIHashKeys + MaxGSIRangeKeys, index: true, first: true})
}

// checkCompanions refuses a member beside another it does not go with.
func checkCompanions(in *api.UpdateTableInput, units, deletes bool) error {
	n := 0
	for _, present := range []bool{units, in.SSESpecification != nil, in.TableClass != nil, in.DeletionProtectionEnabled != nil,
		in.OnDemandThroughput != nil, in.StreamSpecification != nil, len(in.GlobalSecondaryIndexUpdates) > 0,
		len(in.VectorIndexUpdates) > 0, in.WarmThroughput != nil} {
		if present {
			n++
		}
	}
	warm := in.WarmThroughput != nil
	indexWarm := slices.ContainsFunc(in.GlobalSecondaryIndexUpdates, func(u api.GlobalSecondaryIndexUpdate) bool {
		return u.Update != nil && u.Update.WarmThroughput != nil
	})
	switch {
	case n < 2:
		return nil
	case in.SSESpecification != nil:
		return invalid("Server-Side Encryption" + msgOnlyOperation)
	case in.TableClass != nil:
		return invalid("TableClass" + msgOnlyOperation)
	case in.DeletionProtectionEnabled != nil:
		return invalid("DeletionProtection" + msgOnlyOperation)
	case warm && in.OnDemandThroughput != nil:
		return invalid("OnDemandThroughput can only be combined with BillingMode in an UpdateTable request")
	case warm && deletes:
		return invalid("Delete global secondary index cannot be specified when updating WarmThroughput")
	case warm && units, (warm || indexWarm) && in.StreamSpecification != nil:
		return invalid("WarmThroughput must be the only operation in the request")
	}
	return nil
}

// updateClass changes the table class. The service allows two changes in 30
// days; the class CreateTable gives and a class already in force do not
// count, but once the limit is reached any class is refused.
func (t *Table) updateClass(class string, now time.Time) error {
	recent := slices.DeleteFunc(slices.Clone(t.ClassChanges), func(at time.Time) bool { return now.Sub(at) >= classChangesSpan })
	if len(recent) >= classChangesLimit {
		return protocol.NewLimitExceededException(msgClassLimit)
	}
	cur := t.TableClass
	if cur == "" {
		cur = string(api.TableClassStandard)
	}
	if class != cur {
		recent = append(recent, now)
	}
	t.TableClass, t.ClassChanges = class, recent
	return nil
}

// updateBilling applies BillingMode and ProvisionedThroughput and reports
// whether the capacity changes.
func (t *Table) updateBilling(mode string, pt *api.ProvisionedThroughput, now time.Time) (bool, error) {
	was := t.Billing
	if mode == "" {
		mode = was.Mode
	}
	if mode == BillingPayPerRequest {
		if pt != nil {
			return false, invalid(msgUnitsOnDemand)
		}
		if was.Mode == mode {
			return false, nil
		}
		t.keepWarm()
		t.Billing.Mode, t.Billing.Read, t.Billing.Write, t.Billing.LastUpdateToPayPerRequest = mode, 0, 0, now
		return true, nil
	}
	if pt == nil {
		return false, nil
	}
	r, w := *pt.ReadCapacityUnits, *pt.WriteCapacityUnits
	if was.Mode == mode && r == was.Read && w == was.Write {
		u := strconv.FormatInt
		return false, validation("The provisioned throughput for the table will not change. The requested value equals the current value. " +
			"Current ReadCapacityUnits provisioned for the table: " + u(was.Read, 10) + ". Requested ReadCapacityUnits: " + u(r, 10) + ". " +
			"Current WriteCapacityUnits provisioned for the table: " + u(was.Write, 10) + ". Requested WriteCapacityUnits: " + u(w, 10) + ". " +
			"Refer to the Amazon DynamoDB Developer Guide for current limits and how to request higher limits.")
	}
	t.keepWarm()
	t.Billing.Mode, t.Billing.Read, t.Billing.Write = mode, r, w
	if was.Mode == mode && (r > was.Read || w > was.Write) {
		t.Billing.LastIncrease = now
	}
	return true, nil
}

// checkRedefined refuses a new index whose key has another type than the
// table gives that attribute. A definition no new index uses changes nothing.
func (t *Table) checkRedefined(ix *Index) error {
	for _, a := range slices.Concat(ix.HashAttrs(), ix.RangeAttrs()) {
		if typ := t.AttributeType(a.Name); typ != "" && types.KindFromString(typ) != a.Kind {
			return invalid(fmt.Sprintf("Attributes cannot be redefined. Please check that your attribute has the same type as previously defined. "+
				"Existing schema: %s New schema: %s", t.schemaOf(a.Name), indexSchema(a, ix)))
		}
	}
	return nil
}

func schemaElement(name, typ, role string) string {
	return "Schema:[SchemaElement: key{" + name + ":" + typ + ":" + role + "}]"
}

// schemaOf prints the first key of the table or of an index that uses name.
func (t *Table) schemaOf(name string) string {
	typ := t.AttributeType(name)
	switch name {
	case t.KeySchema.PartitionKey:
		return schemaElement(name, typ, "HASH")
	case t.KeySchema.SortKey:
		return schemaElement(name, typ, "RANGE")
	}
	for _, ix := range t.Indexes() {
		for _, a := range slices.Concat(ix.HashAttrs(), ix.RangeAttrs()) {
			if a.Name == name {
				return indexSchema(a, ix)
			}
		}
	}
	return schemaElement(name, typ, "HASH")
}

func indexSchema(a types.KeyAttr, ix *Index) string {
	role := "RANGE"
	for _, h := range ix.HashAttrs() {
		if h.Name == a.Name {
			role = "HASH"
		}
	}
	return schemaElement(a.Name, a.Kind.String(), role)
}

// updateAnswer describes the table after an UpdateTable as the service does:
// the change is still going on. Ours is over when the answer leaves, so a
// DescribeTable that follows says ACTIVE.
func (c *Catalog) updateAnswer(in *api.UpdateTableInput, was, t *Table, items, size int64) *api.TableDescription {
	d := c.Describe(t, items, size)
	units := was.Billing.Mode != t.Billing.Mode || was.Billing.Read != t.Billing.Read || was.Billing.Write != t.Billing.Write
	updating := units || was.TableClass != t.TableClass || was.Stream.Enabled != t.Stream.Enabled
	for _, u := range in.GlobalSecondaryIndexUpdates {
		updating = updating || u.Create != nil || u.Delete != nil
	}
	if updating {
		d.TableStatus = api.Ptr(api.TableStatusUpdating)
	}
	if units && was.Billing.Mode == BillingPayPerRequest {
		d.ProvisionedThroughput.LastIncreaseDateTime = api.NewTimestamp(c.cfg.Now())
	}
	// The warm throughput is the one from before the change.
	status := StatusActive
	if in.WarmThroughput != nil {
		status = StatusUpdating
	}
	if t.Status == StatusActive {
		d.WarmThroughput = tableWarmAPI(was.WarmThroughput(), status)
	}
	asked := map[string]bool{}
	for _, u := range in.GlobalSecondaryIndexUpdates {
		if u.Update != nil && u.Update.WarmThroughput != nil {
			asked[*u.Update.IndexName] = true
		}
	}
	for i := range d.GlobalSecondaryIndexes {
		g := &d.GlobalSecondaryIndexes[i]
		ix := was.Index(*g.IndexName)
		if ix == nil || *g.IndexStatus != api.IndexStatusActive {
			continue
		}
		status := StatusActive
		if asked[ix.Name] {
			status = StatusUpdating
		}
		g.WarmThroughput = indexWarmAPI(was.IndexWarmThroughput(ix), status)
	}
	sort.SliceStable(d.AttributeDefinitions, func(i, j int) bool {
		return *d.AttributeDefinitions[i].AttributeName < *d.AttributeDefinitions[j].AttributeName
	})
	return d
}
