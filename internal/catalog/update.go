package catalog

import (
	"context"
	"slices"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// IndexHooks lets the index package take over online index changes. Both
// run inside the UpdateTable transaction, on the descriptor about to be
// saved.
type IndexHooks struct {
	// OnCreate is called for a GSI added by UpdateTable, in status CREATING
	// (every write maintains it from this commit on). It typically enqueues
	// the backfill job, which sets the index ACTIVE at the end (Mutate).
	// Without it the index stays CREATING.
	OnCreate func(tr fdb.Transaction, t *Table, ix *Index) error
	// OnDelete is called for a GSI removed by UpdateTable, after the
	// catalog cleared its key space (keys.GSISpace) with one ClearRange.
	OnDelete func(tr fdb.Transaction, t *Table, ix *Index) error
}

// SetIndexHooks installs the index hooks (call before serving).
func (c *Catalog) SetIndexHooks(h IndexHooks) { c.indexHooks = h }

// UpdateTable changes capacity, streams, deletion protection, table class
// and global secondary indexes. The change carries an idempotency marker
// (RunMarked): replayed after an unknown commit result, it answers the
// first description instead of "Table already has an enabled stream" or
// "Index is being created".
func (c *Catalog) UpdateTable(ctx context.Context, in *api.UpdateTableInput) (*api.UpdateTableOutput, error) {
	return c.updateTable(ctx, in, "", nil)
}

// UpdateTableID is UpdateTable for the table whose ID is id only: another
// table of that name (the table dropped and created again since the
// caller read id) answers ResourceNotFoundException and is not changed.
// check, when not nil, runs on the current descriptor in the update's
// transaction (and before it, on the descriptor looked up first); its
// error is answered and nothing is changed. The ID and check bind the
// catalog's own update: an update the update hook takes over (global
// tables members) is not bound (callers send none).
func (c *Catalog) UpdateTableID(ctx context.Context, in *api.UpdateTableInput, id string, check func(t *Table) error) (*api.UpdateTableOutput, error) {
	if id == "" {
		return nil, NotFound()
	}
	return c.updateTable(ctx, in, id, check)
}

func (c *Catalog) updateTable(ctx context.Context, in *api.UpdateTableInput, id string, check func(t *Table) error) (*api.UpdateTableOutput, error) {
	name, err := c.ControlTableName(in.TableName)
	if err != nil {
		return nil, err
	}
	if name != *in.TableName {
		byName := *in
		byName.TableName, in = &name, &byName
	}
	if err := checkUpdate(in, c.cfg.Region); err != nil {
		return nil, err
	}
	if c.updateHook != nil { // globaltables.go
		if out, handled, err := c.updateHook(ctx, in); handled {
			return out, err
		}
	}
	t0, err := c.lookup(ctx, name)
	if err != nil {
		return nil, err
	}
	if t0 == nil || t0.Status == StatusDeleting || (id != "" && t0.ID != id) {
		return nil, TableNotFound(name)
	}
	if check != nil {
		if err := check(t0); err != nil {
			return nil, err
		}
	}
	type res struct{ Answer *api.TableDescription }
	r, err := RunMarked(ctx, c, t0, func(tr fdb.Transaction) (res, error) {
		cur, err := c.ReadForUpdate(tr, name)
		if err != nil {
			return res{}, err
		}
		if cur == nil || cur.Status == StatusDeleting || cur.ID != t0.ID {
			return res{}, TableNotFound(name)
		}
		if check != nil {
			if err := check(cur); err != nil {
				return res{}, err
			}
		}
		if cur.Status == StatusCreating { // a restore target (package backup)
			return res{}, protocol.NewResourceInUseException(MsgTableBeingCreated(cur.Name))
		}
		items, size, err := c.Stats(tr, cur)
		if err != nil {
			return res{}, err
		}
		t := cur.Clone()
		if err := c.applyUpdate(tr, t, in); err != nil {
			return res{}, err
		}
		if err := c.Save(tr, t); err != nil {
			return res{}, err
		}
		return res{c.updateAnswer(in, cur, t, items, size)}, nil
	})
	if err != nil {
		return nil, err
	}
	return &api.UpdateTableOutput{TableDescription: r.Answer}, nil
}

// applyUpdate changes t as a checked request (checkUpdate) asks.
func (c *Catalog) applyUpdate(tr fdb.Transaction, t *Table, in *api.UpdateTableInput) error {
	if len(in.VectorIndexUpdates) > 0 {
		return validation(MsgNoVectorIndex)
	}
	if err := CheckKMSKey(in.SSESpecification); err != nil {
		return err
	}
	now := c.cfg.Now()
	mode := billingMode(in.BillingMode, in.TableThroughputMode)
	if in.ProvisionedThroughput != nil {
		for _, u := range in.GlobalSecondaryIndexUpdates {
			if u.Create != nil || u.Delete != nil {
				return invalid(msgIndexAndUnits)
			}
		}
	}
	// A capacity change beside a stream change (checked once the stream
	// change itself is valid).
	capacityChange, err := t.updateBilling(mode, in.ProvisionedThroughput, now)
	if err != nil {
		return err
	}
	changed := mode != "" || in.ProvisionedThroughput != nil
	if in.OnDemandThroughput != nil {
		t.OnDemand = onDemand(in.OnDemandThroughput)
		changed = true
	}
	if in.WarmThroughput != nil {
		w, err := updateWarm(in.WarmThroughput, "table", t.WarmThroughput())
		if err != nil {
			return err
		}
		if w != nil {
			t.Warm = w
		}
		changed = true
	}
	if in.SSESpecification != nil {
		t.SSE = sseType(in.SSESpecification)
		changed = true
	}

	// Streams.
	if in.StreamSpecification != nil {
		prevStream := t.Stream
		s := Stream{Enabled: *in.StreamSpecification.StreamEnabled}
		if s.Enabled {
			s.ViewType = string(*in.StreamSpecification.StreamViewType)
		}
		switch {
		case s.Enabled && t.Stream.Enabled:
			return validation(MsgStreamAlreadyEnabled + ": TableName: " + t.Name)
		case !s.Enabled && !t.Stream.Enabled:
			return validation(MsgStreamNotEnabled + ": TableName: " + t.Name)
		case capacityChange:
			return validation(MsgStreamAndCapacity)
		case s.Enabled:
			t.Stream = Stream{Enabled: true, ViewType: s.ViewType, Label: StreamLabel(now)}
		default:
			t.Stream.Enabled, t.Stream.ViewType = false, ""
		}
		if err := c.onStreamChange(tr, prevStream, t); err != nil {
			return err
		}
		changed = true
	}

	if in.DeletionProtectionEnabled != nil {
		t.DeletionProtection = *in.DeletionProtectionEnabled
		changed = true
	}
	if in.TableClass != nil {
		if err := t.updateClass(string(*in.TableClass), now); err != nil {
			return err
		}
		changed = true
	}
	if len(in.GlobalSecondaryIndexUpdates) > 0 {
		if err := c.applyGSIUpdates(tr, t, in); err != nil {
			return err
		}
		changed = true
	}
	if !changed {
		return validation(MsgNothingToUpdate)
	}
	return nil
}

func (c *Catalog) applyGSIUpdates(tr fdb.Transaction, t *Table, in *api.UpdateTableInput) error {
	seen := map[string]bool{}
	online := 0
	for _, u := range in.GlobalSecondaryIndexUpdates {
		var name string
		switch {
		case u.Create != nil:
			name = *u.Create.IndexName
			online++
		case u.Delete != nil:
			name = *u.Delete.IndexName
			online++
		default:
			name = *u.Update.IndexName
		}
		seen[name] = true
	}
	for _, ix := range t.GSIs {
		if ix.Status == StatusCreating || ix.Status == StatusDeleting {
			if seen[ix.Name] {
				for _, u := range in.GlobalSecondaryIndexUpdates {
					if u.Update != nil && str(u.Update.IndexName) == ix.Name && !ix.Backfilling {
						return protocol.NewResourceInUseException(MsgIndexNotBackfilling)
					}
				}
				return protocol.NewResourceInUseException(MsgIndexBeingCreated)
			}
			if online > 0 {
				return protocol.NewLimitExceededException(MsgGSIOneOnline)
			}
		}
	}
	if online > 1 {
		return protocol.NewLimitExceededException(MsgGSIOneOnline)
	}
	for _, u := range in.GlobalSecondaryIndexUpdates {
		switch {
		case u.Update != nil:
			ix := t.Index(str(u.Update.IndexName))
			if ix == nil || !ix.Global {
				return validation(MsgGSIInvalidName)
			}
			if onDemand := t.Billing.Mode == BillingPayPerRequest; onDemand && (u.Update.ProvisionedThroughput != nil ||
				u.Update.OnDemandThroughput == nil && u.Update.WarmThroughput == nil) {
				return invalid("The only Updates for index: " + ix.Name + " when TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput")
			}
			if u.Update.ProvisionedThroughput != nil {
				w := t.IndexWarmThroughput(ix)
				ix.Warm = &w
			}
			ix.setUnits(u.Update.ProvisionedThroughput, u.Update.OnDemandThroughput)
			w, err := updateWarm(u.Update.WarmThroughput, "index "+ix.Name, t.IndexWarmThroughput(ix))
			if err != nil {
				return err
			}
			if w != nil {
				ix.Warm = w
			}
		case u.Delete != nil:
			name := str(u.Delete.IndexName)
			ix := t.Index(name)
			if ix == nil || !ix.Global {
				return protocol.NewResourceNotFoundException("Requested resource not found: Index " + name + " for table " + t.Name)
			}
			sb, se := gsiRange(t.Prefix, ix.Num)
			tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(sb), End: fdb.Key(se)})
			place := slices.Index(t.GSIs, ix)
			t.GSIs = slices.Delete(slices.Clone(t.GSIs), place, place+1)
			left := len(t.GSIs)
			pruneAttributeDefinitions(t)
			if c.indexHooks.OnDelete != nil {
				if err := c.indexHooks.OnDelete(tr, t, ix); err != nil {
					return err
				}
			}
			if len(t.GSIs) > left { // kept as DELETING: in its place
				deleted := t.GSIs[left]
				t.GSIs = slices.Insert(t.GSIs[:left:left], place, deleted)
			}
		case u.Create != nil:
			name := *u.Create.IndexName
			if t.Index(name) != nil {
				return validation(MsgIndexExists)
			}
			ix, err := createdGSI(u.Create, in.AttributeDefinitions)
			if err != nil {
				return err
			}
			if err := t.checkRedefined(ix); err != nil {
				return err
			}
			if len(t.GSIs) >= MaxGSI {
				return protocol.NewLimitExceededException(msgGSILimit)
			}
			switch provisioned := t.Billing.Mode == BillingProvisioned; {
			case provisioned && u.Create.ProvisionedThroughput == nil:
				return invalid("ProvisionedThroughput is not specified for index: " + name)
			case !provisioned && u.Create.ProvisionedThroughput != nil:
				return invalid("ProvisionedThroughput should not be specified for index: " + name + " when BillingMode is PAY_PER_REQUEST")
			}
			ix.setUnits(u.Create.ProvisionedThroughput, u.Create.OnDemandThroughput)
			if ix.Warm, err = createWarm(u.Create.WarmThroughput, "index "+name, t.Billing.Mode, ix.Read, ix.Write); err != nil {
				return err
			}
			ix.Status = StatusCreating
			ix.Num = t.NextIndexNum
			ix.CreatedAt = c.cfg.Now()
			t.NextIndexNum++
			for _, d := range in.AttributeDefinitions {
				if t.AttributeType(*d.AttributeName) == "" {
					t.AttributeDefinitions = append(t.AttributeDefinitions, AttributeDefinition{Name: *d.AttributeName, Type: string(*d.AttributeType)})
				}
			}
			t.GSIs = append(t.GSIs, ix)
			if err := projectedBudget(t); err != nil {
				return err
			}
			pruneAttributeDefinitions(t)
			if c.indexHooks.OnCreate != nil {
				if err := c.indexHooks.OnCreate(tr, t, ix); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func gsiRange(prefix []byte, num uint64) ([]byte, []byte) {
	return keys.ComponentRange(keys.GSISpace(prefix, num))
}

// pruneAttributeDefinitions keeps only the attributes used by a key schema.
func pruneAttributeDefinitions(t *Table) {
	used := map[string]bool{t.KeySchema.PartitionKey: true, t.KeySchema.SortKey: true}
	for _, ix := range t.Indexes() {
		for _, n := range ix.KeyNames() {
			used[n] = true
		}
	}
	out := t.AttributeDefinitions[:0]
	for _, a := range t.AttributeDefinitions {
		if used[a.Name] {
			out = append(out, a)
		}
	}
	t.AttributeDefinitions = out
}
