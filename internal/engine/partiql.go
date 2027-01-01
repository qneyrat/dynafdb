package engine

import (
	"context"
	"fmt"
	"strings"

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
	// Bytes is what is left of the page's 1 MB (0: all of it): the read
	// stops after the item that takes it past.
	Bytes int
}

// RangePage is the outcome of a RangeRead page.
type RangePage struct {
	// Items are the items that passed the filter (index projection applied
	// on an index).
	Items []types.Item
	// Scanned is the number of items read.
	Scanned int
	// LastKey is the key to resume from (nil: the range is done).
	LastKey types.Item
	// LastRead is the key of the last item read (nil: none).
	LastRead types.Item
	// Bytes is the size read, as the 1 MB of a page counts it.
	Bytes    int
	Consumed capacity.Consumed
}

// ReadRange reads one page (1 MB, Limit) of r. An index read without Fetch
// filters the attributes the index holds, and a read of a partition costs a
// minimum read when it is empty (ExtendDB suite). The consumed capacity is
// recorded in ctx and returned.
func (e *Engine) ReadRange(ctx context.Context, r *RangeRead) (*RangePage, error) {
	t, ix := r.Table, r.Index
	s := &readSpec{t: t, ix: ix, consistent: r.Consistent, filter: r.Filter, reverse: r.Reverse,
		limit: r.Limit, ixPaths: indexPaths(t, ix), fetch: r.Fetch && ix != nil && !ix.Global,
		pageBytes: r.Bytes, chargeEmpty: r.Key != nil}
	s.filterVisible = !s.fetch
	var err error
	if r.Key != nil {
		if s.begin, s.end, err = queryRange(t, ix, r.Key); err != nil {
			return nil, clientError(err)
		}
		if ix == nil {
			s.lastInRange = lastInRange(t, r.Key, r.Reverse)
		}
	} else if s.begin, s.end, err = keys.SpaceSegmentRange(scanSpace(t, ix), 0, 1); err != nil {
		return nil, err
	}
	if r.Start != nil {
		// A NextToken's key gets the ExclusiveStartKey checks (DynamoDB
		// Local answers a forged one with Query's messages).
		if err := startKey(r.Start, t, ix, false); err != nil {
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
	return &RangePage{Items: pg.items, Scanned: pg.scanned, LastKey: pg.lek, LastRead: pg.last, Bytes: pg.bytes, Consumed: pg.consumed}, nil
}

// PointReads reads items by primary key in one snapshot transaction
// (parallel reads) and charges each read (absent items included, rounded
// per item as GetItem does). It stops before the item that would take the
// total past bytes (0: no limit), so the answer may be shorter than keyList.
// The consumed capacity is recorded in ctx.
func (e *Engine) PointReads(ctx context.Context, t *catalog.Table, keyList []types.Item, consistent bool, bytes int) ([]Stored, capacity.Consumed, error) {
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
	total := 0
	for i, s := range st {
		if total += s.Size; bytes > 0 && total > bytes {
			st = st[:i]
			break
		}
		c.AddTable(capacity.ReadUnits(s.Size, consistent))
	}
	capacity.Record(ctx, capacity.Read, c)
	return st, c, nil
}

// CheckTrees runs on a WriteOp whose Cond and Update trees were built
// directly (PartiQL) the checks PrepareUpdate makes after parsing, in its
// order: the statement size limit (statementSize, computed by the caller), an
// update of a key attribute, an index key given a value of the wrong type,
// then paths into table and index keys, in the condition (the sort key's
// first: ExtendDB suite) and in the update.
func CheckTrees(t *catalog.Table, op *WriteOp, statementSize int) error {
	if statementSize > types.MaxItemSize {
		return validation(types.MsgUpdateItemTooLarge)
	}
	if op.Update != nil {
		if err := expr.CheckUpdateKeys(op.Update, t.KeySchema); err != nil {
			return clientError(err)
		}
		if err := checkIndexKeyTypes(op.Update, t); err != nil {
			return err
		}
	}
	if op.Cond != nil {
		if ks := t.KeySchema; ks.HasSortKey() {
			if err := keyPathError(expr.NestedKey(op.Cond, func(n string) bool { return n == ks.SortKey })); err != nil {
				return err
			}
		}
		if err := checkWritePaths(op.Cond, t); err != nil {
			return clientError(err)
		}
	}
	if op.Update != nil {
		return checkUpdatePaths(op.Update, t)
	}
	return nil
}

// CheckFilterProjected refuses a filter of a read by key on an index that
// names attributes the index does not project, listed in the order of the
// text (Query sorts them).
func CheckFilterProjected(t *catalog.Table, ix *catalog.Index, filter expr.Condition) error {
	if ix == nil || filter == nil {
		return nil
	}
	missing := unprojected(t, ix, filter)
	if len(missing) == 0 {
		return nil
	}
	return validation(fmt.Sprintf(msgFilterNotProjected, ix.Name, strings.Join(missing, ", ")))
}

func unprojected(t *catalog.Table, ix *catalog.Index, filter expr.Condition) []string {
	var out []string
	for _, n := range conditionNames(filter) {
		if !ix.Projects(t, n) {
			out = append(out, n)
		}
	}
	return out
}

// CheckReadKeyPaths refuses a nested path into a key attribute of the
// table, then of its indexes (or of the index read), in a read's condition
// ("Key attributes must be scalars ...: Key: pk").
func CheckReadKeyPaths(t *catalog.Table, ix *catalog.Index, c expr.Condition) error {
	if ix == nil {
		return checkWritePaths(c, t)
	}
	return checkReadPaths(c, t, ix)
}

// CheckStartKey runs the ExclusiveStartKey checks of Query and Scan on a
// resume key.
func CheckStartKey(t *catalog.Table, ix *catalog.Index, k types.Item) error {
	return startKey(k, t, ix, false)
}
