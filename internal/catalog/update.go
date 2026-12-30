package catalog

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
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
	if err := CheckTableName(in.TableName); err != nil {
		return nil, err
	}
	if c.updateHook != nil { // globaltables.go
		if out, handled, err := c.updateHook(ctx, in); handled {
			return out, err
		}
	}
	if in.BillingMode != nil {
		if _, err := parseBillingMode(in.BillingMode); err != nil {
			return nil, err
		}
	}
	t0, err := c.lookup(ctx, *in.TableName)
	if err != nil {
		return nil, err
	}
	if t0 == nil || t0.Status == StatusDeleting || (id != "" && t0.ID != id) {
		return nil, TableNotFound(*in.TableName)
	}
	if check != nil {
		if err := check(t0); err != nil {
			return nil, err
		}
	}
	type res struct {
		T           *Table
		Items, Size int64
	}
	r, err := RunMarked(ctx, c, t0, func(tr fdb.Transaction) (res, error) {
		cur, err := c.ReadForUpdate(tr, *in.TableName)
		if err != nil {
			return res{}, err
		}
		if cur == nil || cur.Status == StatusDeleting || cur.ID != t0.ID {
			return res{}, TableNotFound(*in.TableName)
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
		return res{t, items, size}, nil
	})
	if err != nil {
		return nil, err
	}
	return &api.UpdateTableOutput{TableDescription: c.Describe(r.T, r.Items, r.Size)}, nil
}

func (c *Catalog) applyUpdate(tr fdb.Transaction, t *Table, in *api.UpdateTableInput) error {
	changed := false
	now := c.cfg.Now()
	// A capacity change beside a stream change (checked once the stream
	// change itself is valid).
	capacityChange := in.ProvisionedThroughput != nil || in.BillingMode != nil && string(*in.BillingMode) != t.Billing.Mode

	// Capacity.
	mode := t.Billing.Mode
	if in.BillingMode != nil {
		mode = string(*in.BillingMode)
	}
	switch {
	case mode == BillingPayPerRequest && (in.BillingMode != nil || in.ProvisionedThroughput != nil):
		// DynamoDB Local ignores ProvisionedThroughput here.
		if t.Billing.Mode != BillingPayPerRequest {
			t.Billing.LastUpdateToPayPerRequest = now
		}
		t.Billing.Mode, t.Billing.Read, t.Billing.Write = BillingPayPerRequest, 0, 0
		changed = true
	case mode == BillingProvisioned && (in.BillingMode != nil || in.ProvisionedThroughput != nil):
		if in.ProvisionedThroughput == nil {
			if t.Billing.Mode != BillingProvisioned {
				return validation(MsgNoProvisioned)
			}
			break
		}
		r, w, err := checkThroughput(in.ProvisionedThroughput)
		if err != nil {
			return err
		}
		if t.Billing.Mode == BillingProvisioned && r == t.Billing.Read && w == t.Billing.Write {
			return validation(MsgThroughputUnchanged)
		}
		t.Billing.Mode, t.Billing.Read, t.Billing.Write = BillingProvisioned, r, w
		changed = true
	}
	if in.OnDemandThroughput != nil {
		t.OnDemand = onDemand(in.OnDemandThroughput)
		changed = true
	}

	// Streams.
	if in.StreamSpecification != nil {
		prevStream := t.Stream
		s, err := parseStreamSpec(in.StreamSpecification)
		if err != nil {
			return err
		}
		switch {
		case s.Enabled && t.Stream.Enabled:
			return validation(MsgStreamAlreadyEnabled)
		case !s.Enabled && !t.Stream.Enabled:
			return validation(MsgStreamNotEnabled)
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
		switch cl := string(*in.TableClass); cl {
		case "STANDARD", "STANDARD_INFREQUENT_ACCESS":
			t.TableClass = cl
			changed = true
		default:
			return enumErr(cl, "tableClass", "STANDARD, STANDARD_INFREQUENT_ACCESS")
		}
	}

	if len(in.GlobalSecondaryIndexUpdates) > 0 {
		if err := c.applyGSIUpdates(tr, t, in); err != nil {
			return err
		}
		if in.StreamSpecification != nil {
			for _, u := range in.GlobalSecondaryIndexUpdates {
				if u.Create != nil || u.Delete != nil {
					// After the index checks: the whole update is refused
					// (the transaction is not committed).
					return validation(MsgStreamAndIndex)
				}
			}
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
			name = str(u.Create.IndexName)
			online++
		case u.Delete != nil:
			name = str(u.Delete.IndexName)
			online++
		case u.Update != nil:
			name = str(u.Update.IndexName)
		default:
			return validation(MsgGSIUpdateNull)
		}
		if seen[name] {
			return validation(MsgGSIOneUpdatePerIndex)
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
			if u.Update.ProvisionedThroughput != nil {
				r, w, err := checkThroughput(u.Update.ProvisionedThroughput)
				if err != nil {
					return err
				}
				ix.Read, ix.Write = r, w
			}
			if u.Update.OnDemandThroughput != nil {
				ix.OnDemand = onDemand(u.Update.OnDemandThroughput)
			}
		case u.Delete != nil:
			name := str(u.Delete.IndexName)
			ix := t.Index(name)
			if ix == nil || !ix.Global {
				return protocol.NewResourceNotFoundException("Requested resource not found: Index: " + name + " not found")
			}
			sb, se := gsiRange(t.Prefix, ix.Num)
			tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(sb), End: fdb.Key(se)})
			out := t.GSIs[:0]
			for _, g := range t.GSIs {
				if g != ix {
					out = append(out, g)
				}
			}
			t.GSIs = out
			pruneAttributeDefinitions(t)
			if c.indexHooks.OnDelete != nil {
				if err := c.indexHooks.OnDelete(tr, t, ix); err != nil {
					return err
				}
			}
		case u.Create != nil:
			if len(in.AttributeDefinitions) == 0 {
				return validation(MsgNoAttributes)
			}
			defs, kinds, err := parseAttributeDefinitions(in.AttributeDefinitions)
			if err != nil {
				return err
			}
			for _, a := range t.AttributeDefinitions {
				if k, ok := kinds[a.Name]; ok && k.String() != a.Type {
					return validation(MsgAttrRedefined)
				}
				kinds[a.Name] = types.KindFromString(a.Type)
			}
			ix, err := parseGSI(u.Create.IndexName, u.Create.KeySchema, u.Create.Projection, kinds)
			if err != nil {
				return err
			}
			if t.Index(ix.Name) != nil {
				return validation(MsgIndexExists)
			}
			if len(t.GSIs) >= MaxGSI {
				return validation(MsgTooManyGSI)
			}
			if t.Billing.Mode == BillingProvisioned {
				if u.Create.ProvisionedThroughput == nil {
					return validation(MsgNoProvisionedGSI)
				}
				if ix.Read, ix.Write, err = checkThroughput(u.Create.ProvisionedThroughput); err != nil {
					return err
				}
			}
			ix.OnDemand = onDemand(u.Create.OnDemandThroughput)
			ix.Status = StatusCreating
			ix.Num = t.NextIndexNum
			ix.CreatedAt = c.cfg.Now()
			t.NextIndexNum++
			for _, d := range defs {
				if t.AttributeType(d.Name) == "" {
					t.AttributeDefinitions = append(t.AttributeDefinitions, d)
				}
			}
			t.GSIs = append(t.GSIs, ix)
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
