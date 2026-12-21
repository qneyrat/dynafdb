package index

import (
	"fmt"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of index reads (Query and Scan with IndexName), from DynamoDB
// Local except MsgBackfilling (see Lookup).
const (
	MsgNoSuchIndex        = "The table does not have the specified index: "
	MsgConsistentGSI      = "Consistent reads are not supported on global secondary indexes"
	MsgBackfilling        = "Cannot read from backfilling global secondary index: "
	msgInvalid            = "One or more parameter values were invalid: "
	msgSelectAllPrefix    = msgInvalid + "Select type ALL_ATTRIBUTES is not supported for global secondary index "
	msgSelectAllSuffix    = " because its projection type is not ALL"
	msgNotProjectedPrefix = msgInvalid + "Global secondary index "
	msgFilterPrefix       = msgInvalid + "Secondary index "
)

// Select values (api.Select).
const (
	SelectAllAttributes      = "ALL_ATTRIBUTES"
	SelectAllProjected       = "ALL_PROJECTED_ATTRIBUTES"
	SelectSpecificAttributes = "SPECIFIC_ATTRIBUTES"
	SelectCount              = "COUNT"
)

// Lookup returns the index a Query or Scan names. A missing or DELETING
// index is "The table does not have the specified index: <name>"; a GSI
// still CREATING (its backfill has not finished, its entries are
// incomplete) is refused with MsgBackfilling + name. DynamoDB Local
// answers 500 for both of the latter: the wording comes from the real
// service's documented error, unverified.
func Lookup(t *catalog.Table, name string) (*catalog.Index, error) {
	ix := t.Index(name)
	if ix == nil || ix.Status == catalog.StatusDeleting {
		return nil, protocol.NewValidationException(MsgNoSuchIndex + name)
	}
	if ix.Status == catalog.StatusCreating {
		return nil, protocol.NewValidationException(MsgBackfilling + name)
	}
	return ix, nil
}

// ReadRequest is what CheckRead validates of a Query or Scan on an index.
type ReadRequest struct {
	// Scan is true for a Scan: DynamoDB Local does not check the filter
	// attributes of a Scan on an index.
	Scan       bool
	Consistent bool
	// Select is the request's Select ("" when absent).
	Select string
	// Projection holds the ProjectionExpression paths, or one path per
	// AttributesToGet name; nil when there is none.
	Projection []expr.Path
	// Filter is the FilterExpression, or the QueryFilter translated to a
	// condition; nil when there is none.
	Filter expr.Condition
}

// Plan is a validated read of an index.
type Plan struct {
	Table *catalog.Table
	Index *catalog.Index
	// Fetch is true when the read needs attributes the LSI does not
	// project (Select ALL_ATTRIBUTES, or a projection naming them):
	// DynamoDB then reads the base item, and charges it to the table
	// (capacity.ReadUnits of the whole item, rounded per item) on top of
	// the index read. A GSI never fetches.
	Fetch bool
}

// CheckRead validates a read of ix, in DynamoDB Local's order (after the
// request's own checks: Select with ProjectionExpression,
// AttributesToGet, ...):
//
//  1. ConsistentRead on a GSI: MsgConsistentGSI;
//  2. Query only: filter attributes the index does not project
//     ("Secondary index <ix> does not project one or more filter
//     attributes: [a, b]", sorted), for an LSI as well;
//  3. projection attributes a GSI does not project ("Global secondary
//     index <ix> does not project [a, b]", top-level names in
//     java.util.HashSet order); on an LSI they make the read fetch the
//     base item;
//  4. Select ALL_ATTRIBUTES on a GSI whose projection is not ALL ("Select
//     type ALL_ATTRIBUTES is not supported for global secondary index <ix>
//     because its projection type is not ALL"); on such an LSI it fetches.
func CheckRead(t *catalog.Table, ix *catalog.Index, r ReadRequest) (*Plan, error) {
	p := &Plan{Table: t, Index: ix}
	if ix.Global && r.Consistent {
		return nil, protocol.NewValidationException(MsgConsistentGSI)
	}
	if r.Filter != nil && !r.Scan {
		if missing := p.missing(conditionNames(r.Filter, nil)); len(missing) > 0 {
			sort.Strings(missing)
			return nil, protocol.NewValidationException(msgFilterPrefix + ix.Name + " does not project one or more filter attributes: [" + strings.Join(missing, ", ") + "]")
		}
	}
	if r.Projection != nil {
		var names []string
		for _, path := range r.Projection {
			names = append(names, path[0].Name)
		}
		if missing := p.missing(names); len(missing) > 0 {
			if ix.Global {
				return nil, protocol.NewValidationException(msgNotProjectedPrefix + ix.Name + " does not project [" + strings.Join(javaOrder(missing), ", ") + "]")
			}
			p.Fetch = true
		}
	}
	if r.Select == SelectAllAttributes && ix.Projection.Type != catalog.ProjectAll {
		if ix.Global {
			return nil, protocol.NewValidationException(msgSelectAllPrefix + ix.Name + msgSelectAllSuffix)
		}
		p.Fetch = true
	}
	return p, nil
}

// missing returns the distinct names, in order of first appearance, that
// the index does not project.
func (p *Plan) missing(names []string) []string {
	var out []string
	seen := map[string]bool{}
	for _, n := range names {
		if seen[n] {
			continue
		}
		seen[n] = true
		if !p.Index.Projects(p.Table, n) {
			out = append(out, n)
		}
	}
	return out
}

// conditionNames appends the top-level attribute names a condition reads.
func conditionNames(c expr.Condition, out []string) []string {
	switch c := c.(type) {
	case *expr.AndCondition:
		return conditionNames(c.Right, conditionNames(c.Left, out))
	case *expr.OrCondition:
		return conditionNames(c.Right, conditionNames(c.Left, out))
	case *expr.NotCondition:
		return conditionNames(c.Cond, out)
	case *expr.CompareCondition:
		return operandNames(c.Right, operandNames(c.Left, out))
	case *expr.BetweenCondition:
		return operandNames(c.High, operandNames(c.Low, operandNames(c.Value, out)))
	case *expr.InCondition:
		out = operandNames(c.Value, out)
		for _, o := range c.List {
			out = operandNames(o, out)
		}
		return out
	case *expr.FuncCondition:
		for _, o := range c.Args {
			out = operandNames(o, out)
		}
		return out
	}
	return out
}

func operandNames(o expr.Operand, out []string) []string {
	switch o := o.(type) {
	case *expr.PathOperand:
		return append(out, o.Path[0].Name)
	case *expr.FuncOperand:
		for _, a := range o.Args {
			out = operandNames(a, out)
		}
	case *expr.ArithOperand:
		out = operandNames(o.Right, operandNames(o.Left, out))
	}
	return out
}

// Entry returns what the index holds for item: its projected attributes.
func (p *Plan) Entry(item types.Item) types.Item { return Project(p.Table, p.Index, item) }

// Record is one entry read by Plan.Scan.
type Record struct {
	// Entry is the raw entry key: keys.ComponentRange(Entry) resumes
	// after it (end going forward, begin going backward).
	Entry []byte
	// Key holds the index key and table key attributes: the
	// LastEvaluatedKey of a page that ends on this record.
	Key types.Item
	// Item is the item as the read sees it: the projected entry, or the
	// whole base item when the plan fetches. Apply the request's filter
	// and projection to it.
	Item types.Item
	// Size is the size of the projected entry (types.ItemSize): what the
	// index read is charged (capacity.ReadUnits of the sum, like the items
	// of a table Query) and what counts toward the 1 MB page.
	Size int
	// ItemSize is the size of the base item, charged to the table when the
	// plan fetches.
	ItemSize int
}

// Scan reads the entries of the plan's index in [o.Begin, o.End) (from
// keys.GSIPartitionRange, keys.LSIPartitionRange, keys.SortKeyRange on
// their prefixes, keys.SpaceSegmentRange(keys.GSISpace(...)) or
// keys.LSISpace for a parallel Scan, or a resume range), fetching the base
// items in the same transaction by parallel reads (engine.ScanIndex,
// decision D6: entries are pointers). o.Limit counts entries and
// o.MaxBytes their projected sizes (Record.Size); the entry that crosses
// MaxBytes is returned. The result's Bytes is the sum of Record.Size.
func (p *Plan) Scan(tr fdb.ReadTransaction, o engine.RangeOptions, fn func(Record) (bool, error)) (engine.ScanResult, error) {
	maxBytes := o.MaxBytes
	o.MaxBytes = 0
	bytes := 0
	res, err := engine.ScanIndex(tr, p.Table, p.Index, o, func(r engine.IndexRecord) (bool, error) {
		entry := p.Entry(r.Item)
		rec := Record{Entry: r.Entry, Key: r.Key, Item: entry, Size: types.ItemSize(entry), ItemSize: r.Size}
		if p.Fetch {
			rec.Item = r.Item
		}
		bytes += rec.Size
		cont, err := fn(rec)
		if err != nil || !cont {
			return false, err
		}
		return maxBytes <= 0 || bytes < maxBytes, nil
	})
	res.Bytes = bytes
	return res, err
}

// StartKey returns the raw entry key of an ExclusiveStartKey (index key
// and table key attributes, already validated by the caller): reads
// resume at the end of keys.ComponentRange of it going forward, and end at
// it going backward.
func StartKey(t *catalog.Table, ix *catalog.Index, esk types.Item) ([]byte, error) {
	var (
		k   []byte
		ok  bool
		err error
	)
	if ix.Global {
		k, ok, err = keys.GSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, esk)
	} else {
		k, ok, err = keys.LSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, esk)
	}
	if err == nil && !ok {
		err = fmt.Errorf("%w: start key lacks the key of index %s", keys.ErrKeySchema, ix.Name)
	}
	return k, err
}
