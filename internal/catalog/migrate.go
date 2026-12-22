package catalog

import (
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Support for moving a table between cells (package migrate, P6). None of
// this runs in a single-cell deployment.

// AllocPrefixTx allocates the key prefix of table id in this cell (the
// directory tables/<id>, as CreateTx does) without saving a descriptor: a
// table being moved here fills it while invisible to requests. An existing
// directory (a remnant of an earlier stay of the same table) is an error:
// ClearMovedTx it first.
func (c *Catalog) AllocPrefixTx(tr fdb.Transaction, id string) ([]byte, error) {
	dir, err := c.tables.Create(tr, []string{id}, nil)
	if err != nil {
		return nil, fmt.Errorf("catalog: allocate prefix of %s: %w", id, err)
	}
	return dir.Bytes(), nil
}

// PublishTx saves t, whose prefix was allocated by AllocPrefixTx (or kept by
// FenceTx), under its name: the create guard runs (placement stamps the
// epoch), the ID is recorded and every descriptor cache is invalidated. A
// table of that name with another ID is ResourceInUseException
// MsgTableExists; one with t's ID is returned as it is (our own commit
// replayed). Do not read the metadata version in tr afterwards (Save).
func (c *Catalog) PublishTx(tr fdb.Transaction, t *Table) (*Table, error) {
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
	if err := c.guardCreate(tr, nt); err != nil {
		return nil, err
	}
	if nt.Format == 0 {
		nt.Format = DescriptorFormat
	}
	tr.Set(c.idKey(nt.ID), []byte(nt.Name))
	if err := c.Save(tr, nt); err != nil {
		return nil, err
	}
	return nt, nil
}

// FenceTx takes table name (ID id) out of ('t', name), in tr: from this
// commit no request of any process sees it (every data plane transaction
// reads the descriptor with a read conflict, and the catalog and metadata
// versions change, so cached descriptors are dropped). The prefix, the
// item counters and the ID record stay: the table's data is kept for the
// move. It returns the descriptor taken out, or nil when name is absent or
// is another table.
func (c *Catalog) FenceTx(tr fdb.Transaction, name, id string) (*Table, error) {
	cur, err := c.ReadForUpdate(tr, name)
	if err != nil || cur == nil || cur.ID != id {
		return nil, err
	}
	tr.Clear(c.descKey(name))
	c.bump(tr)
	return cur, nil
}

// ClearMovedTx removes what is left in this cell of table id once it moved
// away (or of an aborted copy): its prefix directory with every key under
// it, its item counters, and its ID record when it still names name. A
// live descriptor of id under name is left alone (nothing is removed).
func (c *Catalog) ClearMovedTx(tr fdb.Transaction, name, id string) error {
	cur, err := c.ReadForUpdate(tr, name)
	if err != nil {
		return err
	}
	if cur != nil && cur.ID == id {
		return nil
	}
	if _, err := c.tables.Remove(tr, []string{id}); err != nil {
		return fmt.Errorf("catalog: remove prefix of %s: %w", id, err)
	}
	b, e := c.meta.Sub("n", id).FDBRangeKeys()
	tr.ClearRange(fdb.KeyRange{Begin: b, End: e})
	if n, err := c.TableByID(tr, id); err != nil {
		return err
	} else if n == name {
		tr.Clear(c.idKey(id))
	}
	return nil
}

// PrefixExists reports whether the prefix directory of table id exists in
// this cell (a table, or a remnant of one that moved away).
func (c *Catalog) PrefixExists(tr fdb.ReadTransaction, id string) (bool, error) {
	return c.tables.Exists(tr, []string{id})
}
