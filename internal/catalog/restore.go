package catalog

import (
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Support for tables created by another package than the control plane
// (package backup: RestoreTableFromBackup, RestoreTableToPointInTime).

// ValidateCreate checks a CreateTable request in DynamoDB's order and
// returns the descriptor it describes, without identity, prefix nor dates
// (status ACTIVE). Restores build a CreateTableInput from a backup and its
// overrides and validate it with the same rules as CreateTable.
func ValidateCreate(in *api.CreateTableInput) (*Table, error) { return validateCreate(in) }

// CreateTx creates table t (ID, name, status and dates set by the caller,
// any status) in tr: its prefix is allocated by the directory layer and the
// descriptor saved. A table of the same name is ResourceInUseException
// MsgTableExists, except one with t's ID (our own commit replayed after an
// unknown result), which is returned as it is. Do not read the metadata
// version in tr afterwards (Save).
func (c *Catalog) CreateTx(tr fdb.Transaction, t *Table) (*Table, error) {
	cur, err := c.ReadForUpdate(tr, t.Name)
	if err != nil {
		return nil, err
	}
	if cur != nil {
		if cur.ID == t.ID {
			return cur, nil
		}
		return nil, protocol.NewResourceInUseException(MsgTableExists)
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
	if nt.Format == 0 {
		nt.Format = DescriptorFormat
	}
	tr.Set(c.idKey(nt.ID), []byte(nt.Name))
	if err := c.Save(tr, nt); err != nil {
		return nil, err
	}
	return nt, nil
}

// DescribeHook completes a TableDescription from a descriptor (package
// backup adds RestoreSummary and SSEDescription). It must not modify t.
type DescribeHook func(t *Table, d *api.TableDescription)

// AddDescribeHook registers a hook called by Describe (call before
// serving).
func (c *Catalog) AddDescribeHook(h DescribeHook) { c.describeHooks = append(c.describeHooks, h) }

// MsgTableBeingCreated is the ResourceInUseException of a change to a table
// still CREATING (a restore target). Wording not verified: DynamoDB Local
// has no restore; built like Local's "Table is being deleted".
func MsgTableBeingCreated(name string) string {
	return "Attempt to change a resource which is still in use: Table is being created: " + name
}

// DropGuard reports whether a DELETING table must keep its data for now
// (package backup: an on-demand backup of it is still being copied, and
// the backup is the table as it was when requested). DropTx then leaves
// the table DELETING (invisible to the data plane, its name taken); the
// guard's owner calls DropTx again once done.
type DropGuard func(t *Table) bool

// SetDropGuard installs the drop guard (call before serving).
func (c *Catalog) SetDropGuard(g DropGuard) { c.dropGuard = g }
