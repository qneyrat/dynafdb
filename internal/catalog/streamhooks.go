package catalog

import "github.com/apple/foundationdb/bindings/go/src/fdb"

// StreamHooks lets the streams package follow stream changes (shard
// generations, sequence number boundaries). Without hooks, enabling or
// disabling a stream only changes Table.Stream.
type StreamHooks struct {
	// OnChange runs in the CreateTable transaction (table created with a
	// stream; prev is the zero Stream) and in the UpdateTable transaction
	// that enables or disables the stream, on the descriptor about to be
	// saved, whose Stream is already updated. It may change t (the stream
	// label, Ext) and write in tr; an error aborts the operation.
	OnChange func(tr fdb.Transaction, prev Stream, t *Table) error
	// OnDrop runs in the transaction that drops a table (DropTx: after
	// DeleteTable, or from the catalog.drop-table job), before its key
	// space and descriptor are cleared; t is the DELETING descriptor.
	// The streams package keeps the table's streams readable there.
	OnDrop func(tr fdb.Transaction, t *Table) error
}

// SetStreamHooks installs the stream hooks (call before serving).
func (c *Catalog) SetStreamHooks(h StreamHooks) { c.streamHooks = h }

func (c *Catalog) onStreamChange(tr fdb.Transaction, prev Stream, t *Table) error {
	if c.streamHooks.OnChange == nil {
		return nil
	}
	return c.streamHooks.OnChange(tr, prev, t)
}

func (c *Catalog) onStreamDrop(tr fdb.Transaction, t *Table) error {
	if c.streamHooks.OnDrop == nil {
		return nil
	}
	return c.streamHooks.OnDrop(tr, t)
}
