package catalog

import (
	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// Support for several cells (package placement, P6).

// CreateGuard is called in the transaction that creates a table
// (CreateTable, and CreateTx for restores and imports), once the name is
// known to be free in this cell and before the descriptor is saved. It may
// refuse the creation (the transaction then fails with its error, nothing
// is written) or stamp t, the descriptor about to be saved (Table.SetExt).
// Package placement installs one in every cell of a multi-cell process: a
// table is created only under a live binding of its name to this cell,
// read in the same transaction, so that a binding released concurrently
// can never leave a table behind (see the protocol in placement's doc.go).
// No guard (the default, one cell) changes nothing.
type CreateGuard func(tr fdb.Transaction, t *Table) error

// SetCreateGuard installs the create guard (call before serving; nil
// removes it).
func (c *Catalog) SetCreateGuard(g CreateGuard) { c.createGuard = g }

func (c *Catalog) guardCreate(tr fdb.Transaction, t *Table) error {
	if c.createGuard == nil {
		return nil
	}
	return c.createGuard(tr, t)
}
