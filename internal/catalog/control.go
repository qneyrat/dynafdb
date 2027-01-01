package catalog

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// NewID returns a random UUID (version 4), the format of TableId.
func NewID() string { return protocol.NewUUID() }

// TableARN returns arn:aws:dynamodb:<region>:<account>:table/<name>.
func (c *Catalog) TableARN(name string) string {
	return "arn:aws:dynamodb:" + c.cfg.Region + ":" + c.cfg.Account + ":table/" + name
}

// StreamLabel formats a stream creation time as DynamoDB does
// ("2026-12-21T10:43:13.599", UTC).
func StreamLabel(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000") }

// StreamARN returns the ARN of the table's latest stream, or "".
func (c *Catalog) StreamARN(t *Table) string {
	if t.Stream.Label == "" {
		return ""
	}
	return c.TableARN(t.Name) + "/stream/" + t.Stream.Label
}

// resolveCreate returns in with the table's name in the place of an ARN.
func (c *Catalog) resolveCreate(in *api.CreateTableInput) (*api.CreateTableInput, error) {
	name, err := c.ControlTableName(in.TableName)
	if err != nil || name == *in.TableName {
		return in, err
	}
	out := *in
	out.TableName = &name
	return &out, nil
}

// CreateTable creates a table. It is ACTIVE at once, as with DynamoDB
// Local (the directory layer allocates its prefix in the same transaction).
func (c *Catalog) CreateTable(ctx context.Context, in *api.CreateTableInput) (*api.CreateTableOutput, error) {
	in, err := c.resolveCreate(in)
	if err != nil {
		return nil, err
	}
	t, err := validateCreate(in, c.cfg.Region)
	if err != nil {
		return nil, err
	}
	now := c.cfg.Now()
	t.ID = NewID()
	t.CreatedAt = now
	if t.Billing.Mode == BillingPayPerRequest {
		t.Billing.LastUpdateToPayPerRequest = now
	}
	for _, ix := range t.Indexes() {
		ix.CreatedAt = now
	}
	if t.Stream.Enabled {
		t.Stream.Label = StreamLabel(now)
	}
	// The marker answers a retry whose commit had an unknown result: by then
	// the table may be there, or deleted again by another client.
	var mine *Table
	created, err := fdbx.RunIdempotent(ctx, c.db, ownMarker(c, &mine), func(tr fdb.Transaction) (*Table, error) {
		cur, err := c.ReadForUpdate(tr, t.Name)
		if err != nil {
			return nil, err
		}
		if cur != nil {
			return nil, TableExists(t.Name)
		}
		nt := t.Clone()
		if err := c.guardCreate(tr, nt); err != nil { // placement.go
			return nil, err
		}
		dir, err := c.tables.Create(tr, []string{nt.ID}, nil)
		if err != nil {
			return nil, fmt.Errorf("catalog: allocate prefix: %w", err)
		}
		nt.Prefix = dir.Bytes()
		if nt.Stream.Enabled {
			if err := c.onStreamChange(tr, Stream{}, nt); err != nil {
				return nil, err
			}
		}
		tr.Set(c.idKey(nt.ID), []byte(nt.Name))
		if err := c.Save(tr, nt); err != nil {
			return nil, err
		}
		mine = nt
		return nt, nil
	})
	if err != nil {
		return nil, err
	}
	return &api.CreateTableOutput{TableDescription: c.Describe(created, 0, 0)}, nil
}

// DescribeTable describes an existing table (in any status).
func (c *Catalog) DescribeTable(ctx context.Context, in *api.DescribeTableInput) (*api.DescribeTableOutput, error) {
	name, err := c.ControlTableName(in.TableName)
	if err != nil {
		return nil, err
	}
	type res struct {
		t           *Table
		items, size int64
	}
	r, err := fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (res, error) {
		t, err := c.Lookup(tr, name)
		if err != nil || t == nil {
			return res{}, err
		}
		items, size, err := c.Stats(tr, t)
		return res{t, items, size}, err
	})
	if err != nil {
		return nil, err
	}
	if r.t == nil {
		return nil, TableNotFound(name)
	}
	return &api.DescribeTableOutput{Table: c.Describe(r.t, r.items, r.size)}, nil
}

// ListTables lists table names in order (default and maximum 100 per page).
func (c *Catalog) ListTables(ctx context.Context, in *api.ListTablesInput) (*api.ListTablesOutput, error) {
	limit := 100
	if in.Limit != nil {
		if *in.Limit < 1 {
			return nil, validation(MsgListTablesLimitMin)
		}
		if *in.Limit > 100 {
			return nil, validation(MsgListTablesLimitMax)
		}
		limit = int(*in.Limit)
	}
	start := ""
	if in.ExclusiveStartTableName != nil {
		var cs protocol.Constraints
		AddNameFaults(&cs, *in.ExclusiveStartTableName, "exclusiveStartTableName")
		if err := cs.Err(); err != nil {
			return nil, err
		}
		start = *in.ExclusiveStartTableName
	}
	type page struct {
		names []string
		more  bool
	}
	p, err := fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (page, error) {
		names, more, err := c.ListNames(tr, start, limit)
		return page{names, more}, err
	})
	if err != nil {
		return nil, err
	}
	out := &api.ListTablesOutput{TableNames: p.names}
	if out.TableNames == nil {
		out.TableNames = []string{}
	}
	if p.more {
		out.LastEvaluatedTableName = api.Ptr(p.names[len(p.names)-1])
	}
	return out, nil
}

// DeleteTable marks the table DELETING (and enqueues the drop job when
// Jobs is set), then drops it: one ClearRange of its prefix, then the
// descriptor. The response shows DELETING, as DynamoDB does (DynamoDB
// Local shows ACTIVE).
func (c *Catalog) DeleteTable(ctx context.Context, in *api.DeleteTableInput) (*api.DeleteTableOutput, error) {
	name, err := c.ControlTableName(in.TableName)
	if err != nil {
		return nil, err
	}
	// The marker answers a retry whose commit had an unknown result: by then
	// the table may be dropped, and another one created under its name, which
	// this request must not touch.
	var mine *Table
	marked, err := fdbx.RunIdempotent(ctx, c.db, ownMarker(c, &mine), func(tr fdb.Transaction) (*Table, error) {
		cur, err := c.ReadForUpdate(tr, name)
		if err != nil {
			return nil, err
		}
		if cur == nil {
			return nil, TableNotFound(name)
		}
		if cur.Status == StatusDeleting {
			return nil, protocol.NewResourceInUseException("Attempt to change a resource which is still in use: Table is being deleted: " + name)
		}
		if cur.Status == StatusCreating { // a restore target (package backup)
			return nil, protocol.NewResourceInUseException(MsgTableBeingCreated(name))
		}
		if cur.DeletionProtection {
			return nil, validation(MsgDeletionProtected)
		}
		if err := c.onDelete(tr, cur); err != nil { // globaltables.go
			return nil, err
		}
		t := cur.Clone()
		t.Status = StatusDeleting
		if c.Jobs != nil {
			if _, err := c.Jobs.EnqueueTx(tr, KindDropTable, DropParams{Name: t.Name, ID: t.ID}, nil); err != nil {
				return nil, err
			}
		}
		if err := c.Save(tr, t); err != nil {
			return nil, err
		}
		mine = t
		return t, nil
	})
	if err != nil {
		return nil, err
	}
	desc := c.Describe(marked, 0, 0)
	if err := c.Drop(ctx, marked.Name, marked.ID); err != nil {
		// The job (if any) will finish it.
		slog.Warn("catalog: drop table", "table", marked.Name, "err", err)
	}
	return &api.DeleteTableOutput{TableDescription: desc}, nil
}

// Drop finishes the deletion of a DELETING table: one transaction clears
// the table's whole prefix (directory removal is a ClearRange), its
// counters and its descriptor. It is idempotent: a table already gone or
// recreated (other ID) is left alone.
func (c *Catalog) Drop(ctx context.Context, name, id string) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		return struct{}{}, c.DropTx(tr, name, id)
	})
	return err
}

// DropTx is Drop inside an existing transaction.
func (c *Catalog) DropTx(tr fdb.Transaction, name, id string) error {
	cur, err := c.ReadForUpdate(tr, name)
	if err != nil {
		return err
	}
	if cur == nil || cur.ID != id || cur.Status != StatusDeleting {
		return nil
	}
	if c.dropGuard != nil && c.dropGuard(cur) {
		return nil // kept DELETING; the guard's owner drops it later (restore.go)
	}
	if err := c.onStreamDrop(tr, cur); err != nil {
		return err
	}
	if _, err := c.tables.Remove(tr, []string{id}); err != nil {
		return fmt.Errorf("catalog: remove prefix: %w", err)
	}
	b, e := c.meta.Sub("n", id).FDBRangeKeys()
	tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	tr.Clear(c.idKey(id))
	tr.Clear(c.descKey(name))
	c.bump(tr)
	return nil
}

// Describe renders a descriptor as a TableDescription, shaped like
// DynamoDB Local's (plus TableId, which the real service returns).
func (c *Catalog) Describe(t *Table, items, size int64) *api.TableDescription {
	arn := c.TableARN(t.Name)
	d := &api.TableDescription{
		TableName:        api.Ptr(t.Name),
		TableId:          api.Ptr(t.ID),
		TableArn:         api.Ptr(arn),
		TableStatus:      api.Ptr(api.TableStatus(t.Status)),
		CreationDateTime: api.NewTimestamp(t.CreatedAt),
		KeySchema:        keySchemaAPI(t.KeySchema),
		ItemCount:        api.Ptr(items),
		TableSizeBytes:   api.Ptr(size),
		ProvisionedThroughput: &api.ProvisionedThroughputDescription{
			NumberOfDecreasesToday: api.Ptr(t.Billing.DecreasesToday),
			ReadCapacityUnits:      api.Ptr(t.Billing.Read),
			WriteCapacityUnits:     api.Ptr(t.Billing.Write),
		},
		DeletionProtectionEnabled: api.Ptr(t.DeletionProtection),
	}
	if !t.Billing.LastIncrease.IsZero() && t.Status != StatusDeleting {
		d.ProvisionedThroughput.LastIncreaseDateTime = api.NewTimestamp(t.Billing.LastIncrease)
	}
	for _, a := range t.AttributeDefinitions {
		d.AttributeDefinitions = append(d.AttributeDefinitions, api.AttributeDefinition{AttributeName: api.Ptr(a.Name), AttributeType: api.Ptr(api.ScalarAttributeType(a.Type))})
	}
	if t.Billing.Mode == BillingPayPerRequest || !t.Billing.LastUpdateToPayPerRequest.IsZero() {
		d.BillingModeSummary = &api.BillingModeSummary{
			BillingMode:                       api.Ptr(api.BillingMode(t.Billing.Mode)),
			LastUpdateToPayPerRequestDateTime: api.NewTimestamp(t.Billing.LastUpdateToPayPerRequest),
		}
	}
	if s := d.BillingModeSummary; s != nil {
		d.TableThroughputModeSummary = &api.TableThroughputModeSummary{TableThroughputMode: s.BillingMode, LastUpdateToPayPerRequestDateTime: s.LastUpdateToPayPerRequestDateTime}
	}
	if t.Status != StatusCreating {
		d.WarmThroughput = tableWarmAPI(t.WarmThroughput(), StatusActive)
	}
	if t.SSE != "" {
		d.SSEDescription = &api.SSEDescription{Status: api.Ptr(api.SSEStatusEnabled), SSEType: api.Ptr(api.SSEType(t.SSE))}
	}
	if t.OnDemand != nil {
		d.OnDemandThroughput = &api.OnDemandThroughput{MaxReadRequestUnits: api.Ptr(t.OnDemand.MaxRead), MaxWriteRequestUnits: api.Ptr(t.OnDemand.MaxWrite)}
	}
	for _, ix := range t.LSIs {
		d.LocalSecondaryIndexes = append(d.LocalSecondaryIndexes, api.LocalSecondaryIndexDescription{
			IndexName:      api.Ptr(ix.Name),
			KeySchema:      keySchemaAPI(ix.KeySchema),
			Projection:     projectionAPI(ix.Projection),
			IndexSizeBytes: api.Ptr(int64(0)),
			ItemCount:      api.Ptr(int64(0)),
			IndexArn:       api.Ptr(arn + "/index/" + ix.Name),
		})
	}
	for _, ix := range t.GSIs {
		g := api.GlobalSecondaryIndexDescription{
			IndexName:      api.Ptr(ix.Name),
			KeySchema:      indexKeySchemaAPI(ix),
			Projection:     projectionAPI(ix.Projection),
			IndexStatus:    api.Ptr(api.IndexStatus(ix.Status)),
			IndexSizeBytes: api.Ptr(int64(0)),
			ItemCount:      api.Ptr(int64(0)),
			IndexArn:       api.Ptr(arn + "/index/" + ix.Name),
		}
		if ix.Status == StatusCreating {
			g.Backfilling = api.Ptr(ix.Backfilling)
			g.IndexSizeBytes, g.ItemCount = nil, nil
		}
		g.ProvisionedThroughput = &api.ProvisionedThroughputDescription{NumberOfDecreasesToday: api.Ptr(int64(0)), ReadCapacityUnits: api.Ptr(int64(0)), WriteCapacityUnits: api.Ptr(int64(0))}
		if t.Billing.Mode == BillingProvisioned { // on demand, ix keeps the units from before
			*g.ProvisionedThroughput.ReadCapacityUnits, *g.ProvisionedThroughput.WriteCapacityUnits = ix.Read, ix.Write
		}
		switch {
		case ix.Status == StatusDeleting:
			g.KeySchema, g.Projection = nil, nil
			d.GlobalSecondaryIndexes = append(d.GlobalSecondaryIndexes, g)
			continue
		case t.Status == StatusCreating:
		case ix.Status == StatusActive:
			g.WarmThroughput = indexWarmAPI(t.IndexWarmThroughput(ix), StatusActive)
		case ix.Warm != nil:
			g.WarmThroughput = indexWarmAPI(t.IndexWarmThroughput(ix), StatusUpdating)
		}
		if ix.OnDemand != nil {
			g.OnDemandThroughput = &api.OnDemandThroughput{MaxReadRequestUnits: api.Ptr(ix.OnDemand.MaxRead), MaxWriteRequestUnits: api.Ptr(ix.OnDemand.MaxWrite)}
		}
		d.GlobalSecondaryIndexes = append(d.GlobalSecondaryIndexes, g)
	}
	if t.Stream.Enabled {
		d.StreamSpecification = &api.StreamSpecification{StreamEnabled: api.Ptr(true), StreamViewType: api.Ptr(api.StreamViewType(t.Stream.ViewType))}
	}
	if t.Stream.Label != "" {
		d.LatestStreamLabel = api.Ptr(t.Stream.Label)
		d.LatestStreamArn = api.Ptr(c.StreamARN(t))
	}
	if t.TableClass != "" {
		d.TableClassSummary = &api.TableClassSummary{TableClass: api.Ptr(api.TableClass(t.TableClass))}
	}
	for _, h := range c.describeHooks {
		h(t, d)
	}
	if t.Status == StatusActive && slices.ContainsFunc(t.GSIs, func(ix *Index) bool {
		return ix.Status == StatusDeleting || ix.Status == StatusCreating && !ix.Backfilling
	}) {
		d.TableStatus = api.Ptr(api.TableStatusUpdating)
	}
	if t.Status == StatusDeleting { // what the service no longer tells
		d.AttributeDefinitions, d.KeySchema, d.CreationDateTime, d.WarmThroughput = nil, nil, nil, nil
		d.LocalSecondaryIndexes, d.GlobalSecondaryIndexes, d.VectorIndexes = nil, nil, nil
	}
	return d
}

func projectionAPI(p Projection) *api.Projection {
	out := &api.Projection{ProjectionType: api.Ptr(api.ProjectionType(p.Type))}
	if len(p.NonKey) > 0 {
		out.NonKeyAttributes = append([]string(nil), p.NonKey...)
	}
	return out
}

// DescribeLimits answers the account limits (DynamoDB Local's values).
func (c *Catalog) DescribeLimits(context.Context, *api.DescribeLimitsInput) (*api.DescribeLimitsOutput, error) {
	return &api.DescribeLimitsOutput{
		AccountMaxReadCapacityUnits:  api.Ptr(int64(MaxAccountThroughput)),
		AccountMaxWriteCapacityUnits: api.Ptr(int64(MaxAccountThroughput)),
		TableMaxReadCapacityUnits:    api.Ptr(int64(MaxTableThroughput)),
		TableMaxWriteCapacityUnits:   api.Ptr(int64(MaxTableThroughput)),
	}, nil
}

// DescribeEndpoints answers the configured endpoint, by default the address
// the client used: a client that discovers its endpoint must stay here.
// Cached for a day as the real service says (DynamoDB Local does not
// implement it).
func (c *Catalog) DescribeEndpoints(ctx context.Context, _ *api.DescribeEndpointsInput) (*api.DescribeEndpointsOutput, error) {
	addr := c.cfg.Endpoint
	if r, ok := protocol.RequestFromContext(ctx); ok && addr == "" {
		addr = r.Host
	}
	return &api.DescribeEndpointsOutput{Endpoints: []api.Endpoint{{Address: &addr, CachePeriodInMinutes: 1440}}}, nil
}
