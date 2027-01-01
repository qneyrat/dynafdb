package catalog

import (
	"context"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// Support for global tables (package globaltables, P6). Nothing here is
// used unless a deployment configures peer regions: without hooks the
// catalog behaves exactly as before.

// UpdateHook may take over an UpdateTable request (package globaltables:
// ReplicaUpdates, MultiRegionConsistency, GlobalTableWitnessUpdates,
// DisassociationProtectionEnabled). It is called after the TableName
// check, before anything else; handled false lets the catalog serve the
// request as usual. No hook (the default) changes nothing.
type UpdateHook func(ctx context.Context, in *api.UpdateTableInput) (out *api.UpdateTableOutput, handled bool, err error)

// SetUpdateHook installs the UpdateTable hook (call before serving).
func (c *Catalog) SetUpdateHook(h UpdateHook) { c.updateHook = h }

// DeleteHook runs in the DeleteTable transaction on the current
// descriptor (not DELETING, not CREATING, deletion protection checked),
// before it is marked DELETING. It may refuse the deletion (its error is
// sent) or write in tr (enqueue a job).
type DeleteHook func(tr fdb.Transaction, t *Table) error

// SetDeleteHook installs the DeleteTable hook (call before serving).
func (c *Catalog) SetDeleteHook(h DeleteHook) { c.deleteHook = h }

func (c *Catalog) onDelete(tr fdb.Transaction, t *Table) error {
	if c.deleteHook == nil {
		return nil
	}
	return c.deleteHook(tr, t)
}

// CreateTableAs is CreateTable with a table ID chosen by the caller (a job
// replaying a creation gets its own table back instead of "Table already
// exists") and prep, called in the creating transaction on the descriptor
// about to be saved (it may set Status, Ext, ...). The stream hooks and the
// create guard run as in CreateTable. It returns the saved descriptor.
func (c *Catalog) CreateTableAs(ctx context.Context, in *api.CreateTableInput, id string, prep func(tr fdb.Transaction, t *Table) error) (*Table, error) {
	in, err := c.resolveCreate(in)
	if err != nil {
		return nil, err
	}
	t, err := validateCreate(in, c.cfg.Region)
	if err != nil {
		return nil, err
	}
	now := c.cfg.Now()
	t.ID = id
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
	return fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (*Table, error) {
		cur, err := c.ReadForUpdate(tr, t.Name)
		if err != nil {
			return nil, err
		}
		if cur != nil {
			if cur.ID == t.ID {
				return cur, nil
			}
			return nil, TableExists(t.Name)
		}
		nt := t.Clone()
		if prep != nil {
			if err := prep(tr, nt); err != nil {
				return nil, err
			}
		}
		if err := c.guardCreate(tr, nt); err != nil {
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
		return nt, nil
	})
}

// EnableStreamTx enables the stream of t (a copy about to be saved, as in
// MutateTx) with viewType, as UpdateTable does, stream hooks included. A
// stream already enabled is left alone.
func (c *Catalog) EnableStreamTx(tr fdb.Transaction, t *Table, viewType string) error {
	if t.Stream.Enabled {
		return nil
	}
	prev := t.Stream
	t.Stream = Stream{Enabled: true, ViewType: viewType, Label: StreamLabel(c.cfg.Now())}
	return c.onStreamChange(tr, prev, t)
}
