package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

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

// A marker kept in a table's key space goes with the table, and a retry that
// finds none takes its own committed transaction for one that never was. So
// a transaction that outlives a table keeps its marker in the cell's
// "markers" directory instead: CreateTable, DeleteTable, and the groups of
// BatchWriteItem, which may write several tables.

// cellMarkerShards spreads the cell's markers, whose IDs are ordered by
// time, over as many places of the key space.
const cellMarkerShards = 16

// CellMarkerKey returns a fresh idempotency marker key that no table's
// deletion clears. ClearCellMarkers collects it.
func (c *Catalog) CellMarkerKey() []byte {
	id := MarkerID(time.Now())
	return keys.MarkerKey(c.markerShard(int(id[len(id)-1])%cellMarkerShards), []byte(id))
}

func (c *Catalog) markerShard(n int) []byte {
	return append(append([]byte(nil), c.markers...), byte(n))
}

// ClearCellMarkers clears the cell's markers made before cutoff.
func (c *Catalog) ClearCellMarkers(tr fdb.Transaction, cutoff time.Time) {
	for n := range cellMarkerShards {
		b, e := TimedMarkerRange(c.markerShard(n), cutoff)
		tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	}
}

// ownMarker is the marker of a control plane change whose answer only its
// own retry loop needs: *v, which fn sets, stays in memory.
func ownMarker(c *Catalog, v **Table) fdbx.Marker[*Table] {
	return fdbx.Marker[*Table]{
		Key:    c.CellMarkerKey(),
		Encode: func(*Table) ([]byte, error) { return nil, nil },
		Decode: func([]byte) (*Table, error) { return *v, nil },
	}
}

// markerTimePrefix starts the time-ordered marker IDs (MarkerID). UUID IDs
// begin with a hexadecimal digit and sort before it.
const markerTimePrefix = "t"

// MarkerID returns a fresh idempotency marker ID for a write made at now:
// "t" + 16 hexadecimal digits of now in Unix milliseconds + "-" + a UUID.
// Markers sort by time within their space, so the GC clears the expired
// ones with one ClearRange.
func MarkerID(now time.Time) string {
	return fmt.Sprintf("%s%016x-%s", markerTimePrefix, now.UnixMilli(), protocol.NewUUID())
}

// TimedMarkerRange is the range of the time-ordered markers of a space (a
// table's prefix), from the first to the first made at or after cutoff.
func TimedMarkerRange(prefix []byte, cutoff time.Time) (begin, end []byte) {
	base := append(append([]byte(nil), prefix...), keys.TagMarker)
	begin = keys.AppendBPrefix(append([]byte(nil), base...), []byte(markerTimePrefix))
	end = keys.AppendBPrefix(append([]byte(nil), base...), fmt.Appendf(nil, "%s%016x", markerTimePrefix, max(cutoff.UnixMilli(), 0)))
	return begin, end
}

// lookup returns the descriptor of name in any status (nil when absent),
// in its own read transaction.
func (c *Catalog) lookup(ctx context.Context, name string) (*Table, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (*Table, error) { return c.Lookup(tr, name) })
}
