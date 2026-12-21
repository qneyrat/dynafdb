package catalog

import (
	"context"
	"encoding/json"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// RunMarked runs a control plane change of the table t0 (looked up before)
// in a transaction with an idempotency marker (decision D11): replayed
// after commit_unknown_result or a timeout while committing, the loop
// finds the marker and returns the first answer instead of running fn
// again (which would answer "Table already has an enabled stream", "Index
// is being created", or split a stream twice). The result is stored as
// JSON, so T must round-trip through encoding/json.
//
// The marker lives in the table's key space (keys.MarkerKey(t0.Prefix,
// fresh UUID)), like the item markers, and the engine's marker GC job
// clears it after engine.MarkerTTL; it goes with the table when the table
// is dropped. fn must check that the table it reads is still t0 (same ID):
// a table dropped and recreated meanwhile has another prefix.
func RunMarked[T any](ctx context.Context, c *Catalog, t0 *Table, fn func(tr fdb.Transaction) (T, error)) (T, error) {
	m := fdbx.Marker[T]{
		Key:    keys.MarkerKey(t0.Prefix, []byte(protocol.NewUUID())),
		Encode: func(v T) ([]byte, error) { return json.Marshal(v) },
		Decode: func(b []byte) (T, error) {
			var v T
			err := json.Unmarshal(b, &v)
			return v, err
		},
	}
	return fdbx.RunIdempotent(ctx, c.db, m, fn)
}

// lookup returns the descriptor of name in any status (nil when absent),
// in its own read transaction.
func (c *Catalog) lookup(ctx context.Context, name string) (*Table, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (*Table, error) { return c.Lookup(tr, name) })
}
