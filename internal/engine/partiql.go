package engine

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Read paths for PartiQL SELECT (package partiql/exec), which builds its
// conditions as trees: one page of a key read or of a scan, on the table
// or an index, through the same readSpec as Query and Scan; and point reads
// of several keys in one snapshot.

// RangeRead is one page of a PartiQL read.
type RangeRead struct {
	Table *catalog.Table
	Index *catalog.Index // nil: the table
	// Key is the key condition (partition value and optional sort key
	// condition, on the index keys for an index); nil reads every item.
	Key        *expr.KeyCondition
	Filter     expr.Condition
	Reverse    bool
	Limit      int // 0: none
	Consistent bool
	// Start is the key the read resumes after (LastEvaluatedKey).
	Start types.Item
	// Fetch returns the base items of a local secondary index read (the
	// read reaches back to the table for attributes the index does not
	// project; the table is charged for the fetches).
	Fetch bool
}

// RangePage is the outcome of a RangeRead page.
type RangePage struct {
	// Items are the items that passed the filter (index projection applied
	// on an index).
	Items []types.Item
	// Scanned is the number of items read.
	Scanned int
	// LastKey is the key to resume from (nil: the range is done).
	LastKey  types.Item
	Consumed capacity.Consumed
}

// ReadRange reads one page (1 MB, Limit) of r. The consumed capacity is
// recorded in ctx and returned.
func (e *Engine) ReadRange(ctx context.Context, r *RangeRead) (*RangePage, error) {
	t, ix := r.Table, r.Index
	s := &readSpec{t: t, ix: ix, consistent: r.Consistent, filter: r.Filter, reverse: r.Reverse,
		limit: r.Limit, ixPaths: indexPaths(t, ix), fetch: r.Fetch && ix != nil && !ix.Global}
	var err error
	if r.Key != nil {
		if s.begin, s.end, err = queryRange(t, ix, r.Key); err != nil {
			return nil, clientError(err)
		}
		kc := r.Key
		switch {
		case ix == nil && !t.KeySchema.HasSortKey():
			s.lastInRange = func(types.Item) bool { return true }
		case ix == nil:
			s.lastInRange = func(key types.Item) bool { return atFarBound(kc, s.reverse, key) }
		}
	} else if s.begin, s.end, err = keys.SpaceSegmentRange(scanSpace(t, ix), 0, 1); err != nil {
		return nil, err
	}
	if r.Start != nil {
		// A NextToken's key gets the ExclusiveStartKey checks (DynamoDB
		// Local answers a forged one with Query's messages).
		if err := startKey(r.Start, t, ix); err != nil {
			return nil, err
		}
		if err := applyStart(s, r.Start); err != nil {
			return nil, clientError(err)
		}
	}
	pg, err := e.readPage(ctx, s)
	if err != nil {
		return nil, err
	}
	capacity.Record(ctx, capacity.Read, pg.consumed)
	return &RangePage{Items: pg.items, Scanned: pg.scanned, LastKey: pg.lek, Consumed: pg.consumed}, nil
}

// PointReads reads items by primary key in one snapshot transaction
// (parallel reads) and charges each read (absent items included, rounded
// per item as GetItem does). The consumed capacity is recorded in ctx.
func (e *Engine) PointReads(ctx context.Context, t *catalog.Table, keyList []types.Item, consistent bool) ([]Stored, capacity.Consumed, error) {
	st, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) ([]Stored, error) {
		cur, err := e.Catalog.Table(tr, t.Name)
		if err != nil {
			return nil, err
		}
		if cur.ID != t.ID {
			return nil, catalog.NotFound()
		}
		return ReadItems(tr.Snapshot(), cur, keyList)
	})
	c := capacity.Consumed{TableName: t.Name}
	if err != nil {
		return nil, c, err
	}
	for _, s := range st {
		c.AddTable(capacity.ReadUnits(s.Size, consistent))
	}
	capacity.Record(ctx, capacity.Read, c)
	return st, c, nil
}

// CheckTrees runs on a WriteOp whose Cond and Update trees were built
// directly (PartiQL) the checks PrepareUpdate makes after parsing: the
// statement size limit (statementSize, computed by the caller), nested paths into table and index keys, and an
// update of a key attribute (WriteOp.KeyUpdateErr, reported after the
// condition as for UpdateItem).
func CheckTrees(t *catalog.Table, op *WriteOp, statementSize int) error {
	if statementSize > types.MaxItemSize {
		return validation(types.MsgUpdateItemTooLarge)
	}
	if op.Cond != nil {
		if err := checkKeyPaths(op.Cond, t, allIndexKeySchemas(t)); err != nil {
			return clientError(err)
		}
	}
	if op.Update != nil {
		if err := expr.CheckUpdateKeys(op.Update, t.KeySchema); err != nil {
			op.KeyUpdateErr = clientError(err)
		}
		if err := expr.CheckKeyPaths(op.Update, t.KeySchema); err != nil {
			return clientError(err)
		}
		if err := checkKeyPaths(op.Update, t, allIndexKeySchemas(t)); err != nil {
			return clientError(err)
		}
	}
	return nil
}

// CheckFilterProjected refuses a filter of a read by key on an index that
// names attributes the index does not project.
func CheckFilterProjected(t *catalog.Table, ix *catalog.Index, filter expr.Condition) error {
	return checkFilterProjected(t, ix, filter)
}

// CheckReadKeyPaths refuses a nested path into a key attribute of the
// table, then of its indexes (or of the index read), in a read's condition
// ("Key attributes must be scalars ...: Key: pk").
func CheckReadKeyPaths(t *catalog.Table, ix *catalog.Index, c expr.Condition) error {
	ks := allIndexKeySchemas(t)
	if ix != nil {
		ks = indexKeySchemas(ix)
	}
	return clientError(checkKeyPaths(c, t, ks))
}

// CheckStartKey runs the ExclusiveStartKey checks of Query and Scan on a
// resume key.
func CheckStartKey(t *catalog.Table, ix *catalog.Index, k types.Item) error {
	return startKey(k, t, ix)
}
