package exec

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/types"
)

func sprintf(format string, a ...any) string { return fmt.Sprintf(format, a...) }

// selected is one page of a SELECT.
type selected struct {
	items    []types.Item
	next     *string
	consumed capacity.Consumed
}

// readKeys names the key of the target of a SELECT.
func readKeys(t *catalog.Table, ix *catalog.Index) partiql.ReadKeys {
	if ix == nil {
		ks := t.KeySchema
		return partiql.ReadKeys{Partition: ks.PartitionKey, Sort: ks.SortKey, PKind: ks.PartitionKind, SKind: ks.SortKind}
	}
	k := partiql.ReadKeys{Global: ix.Global}
	if h := ix.HashAttrs(); len(h) > 0 {
		k.Partition, k.PKind = h[0].Name, h[0].Kind
	}
	if r := ix.RangeAttrs(); len(r) > 0 {
		k.Sort, k.SKind = r[0].Name, r[0].Kind
	}
	return k
}

// pageToken is the NextToken of a SELECT: the read (disjunct) to resume and
// the key it resumes after. Its encoding follows DynamoDB Local's (base64
// JSON); clients must treat it as opaque.
type pageToken struct {
	CreationTime float64                    `json:"creationTime"`
	Keys         map[string]json.RawMessage `json:"opIndexToExclusiveNextKey"`
	Version      string                     `json:"version"`
}

func encodeToken(i int, key types.Item) (*string, error) {
	var raw json.RawMessage = []byte("null")
	if key != nil {
		b, err := json.Marshal(key)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	b, err := json.Marshal(pageToken{CreationTime: float64(time.Now().UnixMilli()) / 1000, Keys: map[string]json.RawMessage{strconv.Itoa(i): raw}, Version: "V1"})
	if err != nil {
		return nil, err
	}
	s := base64.StdEncoding.EncodeToString(b)
	return &s, nil
}

func decodeToken(s string) (int, types.Item, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return 0, nil, validation(MsgInvalidToken)
	}
	var tok pageToken
	if err := json.Unmarshal(b, &tok); err != nil || tok.Version != "V1" || len(tok.Keys) != 1 {
		return 0, nil, validation(MsgInvalidToken)
	}
	for k, raw := range tok.Keys {
		i, err := strconv.Atoi(k)
		if err != nil || i < 0 {
			return 0, nil, validation(MsgInvalidToken)
		}
		if string(raw) == "null" {
			return i, nil, nil
		}
		it, err := types.ParseItem(raw)
		if err != nil {
			return 0, nil, validation(MsgInvalidToken)
		}
		return i, it, nil
	}
	return 0, nil, validation(MsgInvalidToken)
}

// orderReads checks ORDER BY and orders the key reads: the partitions by
// the partition key when it is a term, the sort key direction otherwise.
func orderReads(p *partiql.Plan, rp *partiql.ReadPlan, k partiql.ReadKeys) (bool, error) {
	if len(p.OrderBy) == 0 {
		return false, nil
	}
	if p.Cond == nil {
		return false, validation(partiql.MsgOrderByWhere)
	}
	for _, o := range p.OrderBy {
		if o.Name == "" {
			return false, validation(sprintf("%s at %s", partiql.MsgOrderByPath, o.Node.Pos))
		}
		if o.Name != k.Partition && o.Name != k.Sort {
			// "Attribute": ExtendDB suite, measured on Amazon DynamoDB
			// (DynamoDB Local: "Variable reference").
			return false, validation(sprintf("Attribute %s in ORDER BY clause must be part of the primary key", o.Name))
		}
	}
	if rp.Scan {
		return false, validation(partiql.MsgOrderByHash)
	}
	// Without a sort key term, the items of a partition come in
	// descending sort key order, whatever the direction of the partition
	// key term (ExtendDB suite, measured on Amazon DynamoDB; DynamoDB
	// Local reads them ascending).
	reverse := k.Sort != ""
	for _, o := range p.OrderBy {
		if o.Name == k.Sort && k.Sort != "" {
			reverse = false
		}
	}
	for _, o := range p.OrderBy {
		switch o.Name {
		case k.Partition:
			desc := o.Desc
			sort.SliceStable(rp.Disjuncts, func(i, j int) bool {
				c := compareAV(rp.Disjuncts[i].Key.PartitionValue, rp.Disjuncts[j].Key.PartitionValue)
				if desc {
					return c > 0
				}
				return c < 0
			})
		case k.Sort:
			reverse = o.Desc
		}
	}
	return reverse, nil
}

func compareAV(a, b types.AV) int {
	if a.Kind != b.Kind {
		return int(a.Kind) - int(b.Kind)
	}
	return expr.CompareScalars(a, b)
}

// pageVisits is the most key reads one page of a SELECT makes (DynamoDB
// Local: pk IN [...] with 11 values gives 10 items, then 1).
const pageVisits = 10

// selectPage reads one page of a SELECT.
func (x *Executor) selectPage(ctx context.Context, c *compiled, consistent bool, limit int, token *string) (*selected, error) {
	t, ix, p := c.t, c.ix, c.plan
	if ix != nil && ix.Global && consistent {
		return nil, validation(msgGSIConsistent)
	}
	k := readKeys(t, ix)
	rp, err := partiql.PlanRead(p.Cond, k)
	if err != nil {
		return nil, clientError(err)
	}
	if p.Cond != nil {
		if err := engine.CheckReadKeyPaths(t, ix, p.Cond); err != nil {
			return nil, err
		}
	}
	reverse, err := orderReads(p, rp, k)
	if err != nil {
		return nil, err
	}
	fetch := false
	if ix != nil && ix.Projection.Type != catalog.ProjectAll {
		// DynamoDB Local refuses a filter on unprojected attributes of a
		// read by key only beside a select list; SELECT * filters.
		if !rp.Scan && p.Projection != nil {
			for _, d := range rp.Disjuncts {
				if d.Filter != nil {
					if err := engine.CheckFilterProjected(t, ix, d.Filter); err != nil {
						return nil, err
					}
				}
			}
		}
		var missing []string
		seen := map[string]bool{}
		for _, pr := range p.Projection {
			n := pr.Path[0].Name
			if !seen[n] && !ix.Projects(t, n) {
				missing = append(missing, n)
			}
			seen[n] = true
		}
		if rp.Scan && rp.Filter != nil && !ix.Global {
			for _, n := range filterNames(rp.Filter) {
				if !ix.Projects(t, n) {
					fetch = true
				}
			}
		}
		if len(missing) > 0 {
			if ix.Global {
				return nil, validation(sprintf("One or more parameter values were invalid: Global secondary index %s does not project [%s]", ix.Name, strings.Join(missing, ", ")))
			}
			fetch = true
		}
	}
	start, startKey := 0, types.Item(nil)
	if token != nil {
		if start, startKey, err = decodeToken(*token); err != nil {
			return nil, err
		}
	}
	out := &selected{items: []types.Item{}, consumed: capacity.Consumed{TableName: t.Name}}
	reads := []engine.RangeRead{}
	if rp.Scan {
		reads = append(reads, engine.RangeRead{Table: t, Index: ix, Filter: rp.Filter, Consistent: consistent, Fetch: fetch})
	} else {
		for _, d := range rp.Disjuncts {
			reads = append(reads, engine.RangeRead{Table: t, Index: ix, Key: d.Key, Filter: d.Filter, Reverse: reverse, Consistent: consistent, Fetch: fetch})
		}
	}
	if start > len(reads) {
		return nil, validation(MsgInvalidToken)
	}
	left := limit
	visits := 0
	for i := start; i < len(reads); i++ {
		if visits == pageVisits {
			if out.next, err = encodeToken(i, nil); err != nil {
				return nil, err
			}
			return out, nil
		}
		visits++
		r := reads[i]
		if i == start {
			r.Start = startKey
		}
		r.Limit = left
		if r.Start != nil && r.Key != nil && !sameKeyValue(r.Start[r.Key.PartitionKey], r.Key.PartitionValue) {
			// A NextToken key of another partition: this read is done
			// (DynamoDB Local answers an empty page).
			if err := x.checkStart(&r); err != nil {
				return nil, err
			}
			continue
		}
		pg, err := x.Engine.ReadRange(ctx, &r)
		if err != nil {
			return nil, err
		}
		sumConsumed(&out.consumed, pg.Consumed)
		for _, it := range pg.Items {
			out.items = append(out.items, project(it, p.Projection))
		}
		if limit > 0 {
			left -= pg.Scanned
		}
		if pg.LastKey != nil {
			if out.next, err = encodeToken(i, pg.LastKey); err != nil {
				return nil, err
			}
			return out, nil
		}
		if limit > 0 && left <= 0 {
			if i+1 < len(reads) {
				if out.next, err = encodeToken(i+1, nil); err != nil {
					return nil, err
				}
			}
			return out, nil
		}
	}
	return out, nil
}

// project applies a SELECT list: each path's value under its key.
func project(it types.Item, ps []partiql.Proj) types.Item {
	if ps == nil {
		return it
	}
	out := types.Item{}
	for _, p := range ps {
		if v, ok := resolve(it, p.Path); ok {
			out[p.Key] = v
		}
	}
	return out
}

// projectNested applies a SELECT list as a ProjectionExpression does: the
// paths keep their place in the item (ExecuteTransaction reads).
func projectNested(it types.Item, ps []partiql.Proj) types.Item {
	if ps == nil {
		return it
	}
	paths := make([]expr.Path, len(ps))
	for i, p := range ps {
		paths[i] = p.Path
	}
	out := expr.Project(it, paths)
	if out == nil {
		out = types.Item{}
	}
	return out
}

func resolve(it types.Item, p expr.Path) (types.AV, bool) {
	v, ok := it[p[0].Name]
	if !ok {
		return types.AV{}, false
	}
	for _, e := range p[1:] {
		switch {
		case e.IsIndex:
			if v.Kind != types.KindL || e.Index >= len(v.L) {
				return types.AV{}, false
			}
			v = v.L[e.Index]
		default:
			if v.Kind != types.KindM {
				return types.AV{}, false
			}
			w, ok := v.M[e.Name]
			if !ok {
				return types.AV{}, false
			}
			v = w
		}
	}
	return v, true
}

// filterNames lists the top-level attributes a condition reads.
func filterNames(c expr.Condition) []string {
	var out []string
	var op func(o expr.Operand)
	var cond func(c expr.Condition)
	op = func(o expr.Operand) {
		switch o := o.(type) {
		case *expr.PathOperand:
			out = append(out, o.Path[0].Name)
		case *expr.FuncOperand:
			for _, x := range o.Args {
				op(x)
			}
		case *expr.CondOperand:
			cond(o.Cond)
		}
	}
	cond = func(c expr.Condition) {
		switch c := c.(type) {
		case *expr.AndCondition:
			cond(c.Left)
			cond(c.Right)
		case *expr.OrCondition:
			cond(c.Left)
			cond(c.Right)
		case *expr.NotCondition:
			cond(c.Cond)
		case *expr.CompareCondition:
			op(c.Left)
			op(c.Right)
		case *expr.BetweenCondition:
			op(c.Value)
			op(c.Low)
			op(c.High)
		case *expr.InCondition:
			op(c.Value)
			for _, x := range c.List {
				op(x)
			}
		case *expr.FuncCondition:
			for _, x := range c.Args {
				op(x)
			}
		}
	}
	cond(c)
	return out
}

func sameKeyValue(a, b types.AV) bool { return types.Equal(a, b) }

// checkStart validates a NextToken key without reading.
func (x *Executor) checkStart(r *engine.RangeRead) error {
	return engine.CheckStartKey(r.Table, r.Index, r.Start)
}
