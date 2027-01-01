package partiql

import (
	"sort"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of the key analysis (DynamoDB Local; msgOrderByKey: ExtendDB
// suite, measured on Amazon DynamoDB, where Local says "Variable reference").
const (
	MsgMandatoryKey    = "Where clause does not contain a mandatory equality on all key attributes"
	MsgOverlap         = "Overlapping conditions with range keys are not supported in where clause"
	MsgOrderByWhere    = "Must have WHERE clause in the statement when using ORDER BY clause."
	MsgOrderByHash     = "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause."
	MsgOrderByPath     = "Argument to ORDER BY must be of type VariableReference. Type: PATH"
	msgOrderByKey      = "Attribute %s in ORDER BY clause must be part of the primary key"
	msgMultipleOnKey   = "Multiple conditions on same key %s. Only single item Update/Insert/Delete are supported"
	msgKeyTypeMismatch = "Key attribute's data type should match its data type in table's schema: Key %s"
	msgKeyMissing      = "Key attribute should be present in the item: Key %s"
)

// conjuncts flattens the top-level ANDs of c, in written order.
func conjuncts(c expr.Condition) []expr.Condition {
	if a, ok := c.(*expr.AndCondition); ok {
		return append(conjuncts(a.Left), conjuncts(a.Right)...)
	}
	return []expr.Condition{c}
}

// and joins conditions with AND (nil for none).
func and(cs []expr.Condition) expr.Condition {
	var out expr.Condition
	for _, c := range cs {
		if out == nil {
			out = c
		} else {
			out = &expr.AndCondition{Left: out, Right: c}
		}
	}
	return out
}

// keyEquality returns the attribute and value of "name = value" (either
// side) when name is a top-level attribute.
func keyEquality(c expr.Condition) (string, types.AV, bool) {
	cc, ok := c.(*expr.CompareCondition)
	if !ok || cc.Op != expr.CmpEQ || IsConstant(cc) {
		return "", types.AV{}, false
	}
	if p, ok := cc.Left.(*expr.PathOperand); ok && len(p.Path) == 1 {
		if v, ok := cc.Right.(*expr.ValueOperand); ok {
			return p.Path[0].Name, v.Value, true
		}
	}
	if p, ok := cc.Right.(*expr.PathOperand); ok && len(p.Path) == 1 {
		if v, ok := cc.Left.(*expr.ValueOperand); ok {
			return p.Path[0].Name, v.Value, true
		}
	}
	return "", types.AV{}, false
}

// MsgKeyScalar is the refusal of a path into a key attribute in the WHERE
// clause of a write.
const msgKeyScalar = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key %s"

// keyPathTested returns the key attribute a WHERE term tests through a
// path into it against values only (pk.x = 'a', sk[0] BETWEEN 1 AND 2,
// begins_with(pk.x, 'a'), pk.x IS NULL), "" otherwise. Other paths into a
// key are refused later, by the condition checks ("Key: pk").
func keyPathTested(t expr.Condition, ks types.KeySchema, folded map[expr.Condition]Fold) string {
	if n, ok := t.(*expr.NotCondition); ok && folded[t].Negated {
		t = n.Cond
	}
	var ops []expr.Operand
	switch c := t.(type) {
	case *expr.CompareCondition:
		ops = []expr.Operand{c.Left, c.Right}
	case *expr.BetweenCondition:
		ops = []expr.Operand{c.Value, c.Low, c.High}
	case *expr.InCondition:
		ops = append([]expr.Operand{c.Value}, c.List...)
	case *expr.FuncCondition:
		if c.Func == expr.FuncAttributeExists || c.Func == expr.FuncAttributeNotExists {
			return ""
		}
		ops = c.Args
	default:
		return ""
	}
	found := ""
	for _, o := range ops {
		switch o := o.(type) {
		case *expr.PathOperand:
			if len(o.Path) > 1 && (o.Path[0].Name == ks.PartitionKey || (ks.HasSortKey() && o.Path[0].Name == ks.SortKey)) && found == "" {
				found = o.Path[0].Name
				continue
			}
			return ""
		case *expr.ValueOperand:
		default:
			return ""
		}
	}
	return found
}

// WriteKey reads the item key of an UPDATE, DELETE or EXISTS from its
// WHERE condition: one equality with a value on every key attribute among
// the top-level AND terms. The other terms are the condition on the item.
// With firstWins (EXISTS), a second equality on a key attribute is part of
// the condition instead of a refusal. The condition keeps the nesting of the
// others as written: a ClientRequestToken compares it (package txn).
func WriteKey(c expr.Condition, ks types.KeySchema, firstWins bool, folded map[expr.Condition]Fold) (types.Item, expr.Condition, error) {
	if c == nil {
		return nil, nil, errf(MsgMandatoryKey)
	}
	key := types.Item{}
	taken := map[expr.Condition]bool{} // the equalities that give the key
	for _, t := range conjuncts(c) {
		if k := keyPathTested(t, ks, folded); k != "" {
			return nil, nil, errf(msgKeyScalar, k)
		}
		name, v, ok := keyEquality(t)
		if ok && (name == ks.PartitionKey || (ks.HasSortKey() && name == ks.SortKey)) {
			if _, dup := key[name]; dup {
				if firstWins {
					continue
				}
				return nil, nil, errf(msgMultipleOnKey, name)
			}
			key[name] = v
			taken[t] = true
		}
	}
	if _, ok := key[ks.PartitionKey]; !ok {
		return nil, nil, errf(MsgMandatoryKey)
	}
	if ks.HasSortKey() {
		if _, ok := key[ks.SortKey]; !ok {
			return nil, nil, errf(MsgMandatoryKey)
		}
	}
	if err := checkKeyTypes(key, ks); err != nil {
		return nil, nil, err
	}
	return key, without(c, taken, folded), nil
}

// without is c without the terms taken out of its top-level ANDs, nil when
// none is left.
func without(c expr.Condition, taken map[expr.Condition]bool, folded map[expr.Condition]Fold) expr.Condition {
	if taken[c] {
		return nil
	}
	a, ok := c.(*expr.AndCondition)
	if !ok {
		return c
	}
	l, r := without(a.Left, taken, folded), without(a.Right, taken, folded)
	switch {
	case l == nil:
		return r
	case r == nil:
		return l
	case l == a.Left && r == a.Right:
		return c
	}
	n := &expr.AndCondition{Left: l, Right: r}
	if f, ok := folded[c]; ok {
		folded[n] = f
	}
	return n
}

// checkKeyTypes checks the key values of a key: the sort key first.
func checkKeyTypes(key types.Item, ks types.KeySchema) error {
	if ks.HasSortKey() {
		if v, ok := key[ks.SortKey]; ok && v.Kind != ks.SortKind {
			return errf(msgKeyTypeMismatch, ks.SortKey)
		}
	}
	if v, ok := key[ks.PartitionKey]; ok && v.Kind != ks.PartitionKind {
		return errf(msgKeyTypeMismatch, ks.PartitionKey)
	}
	return nil
}

// checkItemKey checks the key attributes of an INSERT item.
func checkItemKey(item types.Item, ks types.KeySchema) error {
	if _, ok := item[ks.PartitionKey]; !ok {
		return errf(msgKeyMissing, ks.PartitionKey)
	}
	if ks.HasSortKey() {
		if _, ok := item[ks.SortKey]; !ok {
			return errf(msgKeyMissing, ks.SortKey)
		}
	}
	return checkKeyTypes(item, ks)
}

// InsertKey checks the key attributes of an INSERT item.
func InsertKey(item types.Item, ks types.KeySchema) error { return checkItemKey(item, ks) }

// ReadKeys names the key attributes of the target of a SELECT.
type ReadKeys struct {
	// Global is true for a global secondary index.
	Global    bool
	Partition string
	Sort      string // "" without sort key
	PKind     types.Kind
	SKind     types.Kind
}

// Disjunct is one key read of a SELECT: a partition and an optional sort
// key condition, with the filter of the other terms.
type Disjunct struct {
	Key    *expr.KeyCondition
	Filter expr.Condition
	// FilterKey is the key attribute Filter names ("" none): the read is
	// refused when it is made (FilterKeyError), after the other disjuncts.
	FilterKey string
}

// FilterKeyError refuses a read by key whose filter names key attribute n.
func FilterKeyError(n string) error { return errf(msgFilterKey, n) }

// ReadPlan is how a SELECT reads: Scan with Filter, or the key reads in
// Disjuncts.
type ReadPlan struct {
	Scan   bool
	Filter expr.Condition
	// Disjuncts are in read order: by partition key value, then by the low
	// bound of their sort key condition, or the order ORDER BY gives.
	Disjuncts []Disjunct
	// Reverse reads the items of each partition in descending sort key order.
	Reverse bool
}

// maxDisjuncts bounds the split of a WHERE clause into key reads; maxListed
// bounds the disjuncts looked at, in written order, in a clause that splits
// into more.
const (
	maxDisjuncts = 50
	maxListed    = 1024
)

// MsgTooManyReads refuses a SELECT that reads by key in more than
// maxDisjuncts parts.
const MsgTooManyReads = "Too many decomposed read operations for a given query."

// MsgOrderByPartition refuses an ORDER BY without the partition key over
// several partitions.
const MsgOrderByPartition = "Must have hash key in ORDER BY clause when more than one hash key condition specified in WHERE clause."

// PlanRead decides how a WHERE clause reads its target: by key (one
// Disjunct per OR branch or IN value on a key attribute) or by scan. The
// refusals come in the service's order: a path into a key attribute tested
// against values, the ORDER BY terms, the key value types of the disjuncts
// read by key before the first that is a scan, ORDER BY against the reads,
// overlapping disjuncts, their number.
func PlanRead(c expr.Condition, k ReadKeys, order []Order, folded map[expr.Condition]Fold) (*ReadPlan, error) {
	if c == nil {
		if len(order) > 0 {
			return nil, errf(MsgOrderByWhere)
		}
		return &ReadPlan{Scan: true}, nil
	}
	pl := &planner{k: k, folded: folded}
	if n := pl.keyPath(c); n != "" {
		return nil, errf(msgKeyScalar, n)
	}
	for _, o := range order {
		if o.Name == "" {
			return nil, errf("%s at %s", MsgOrderByPath, o.Node.Pos)
		}
		if o.Name != k.Partition && (k.Sort == "" || o.Name != k.Sort) {
			return nil, errf(msgOrderByKey, o.Name)
		}
	}
	list, more := pl.expand(c)
	rp := &ReadPlan{}
	for _, t := range list {
		d, ok := pl.read(t.leaves(nil))
		if !ok {
			rp = &ReadPlan{Scan: true, Filter: c}
			break
		}
		if err := keyTypes(d.Key, k); err != nil {
			return nil, err
		}
		rp.Disjuncts = append(rp.Disjuncts, d)
	}
	if more && !rp.Scan && pl.hasScanTerm(c) {
		rp = &ReadPlan{Scan: true, Filter: c}
	}
	if rp.Scan {
		if len(order) > 0 {
			return nil, errf(MsgOrderByHash)
		}
		return rp, nil
	}
	if err := rp.order(order, k); err != nil {
		return nil, err
	}
	if rp.overlap() {
		return nil, errf(MsgOverlap)
	}
	if more || len(rp.Disjuncts) > maxDisjuncts {
		return nil, errf(MsgTooManyReads)
	}
	for i := range rp.Disjuncts {
		if d := &rp.Disjuncts[i]; d.Filter != nil {
			d.FilterKey = filterKey(d.Filter, k, k.Global)
		}
	}
	return rp, nil
}

// order puts the disjuncts in read order. Without a sort key term, ORDER BY
// reads the items of a partition in descending sort key order, whatever the
// direction of the partition key term (ExtendDB suite, measured on Amazon
// DynamoDB; DynamoDB Local reads them ascending).
func (rp *ReadPlan) order(order []Order, k ReadKeys) error {
	byPartition, desc, bySort := false, false, false
	for _, o := range order {
		if o.Name == k.Partition {
			byPartition, desc = true, o.Desc
		} else {
			bySort, rp.Reverse = true, o.Desc
		}
	}
	if len(order) > 0 && !bySort && k.Sort != "" {
		rp.Reverse = true
	}
	if len(order) > 0 && !byPartition {
		for _, d := range rp.Disjuncts {
			if !types.Equal(d.Key.PartitionValue, rp.Disjuncts[0].Key.PartitionValue) {
				return errf(MsgOrderByPartition)
			}
		}
	}
	ranges := make(map[*expr.KeyCondition]sortRange, len(rp.Disjuncts))
	for _, d := range rp.Disjuncts {
		ranges[d.Key] = rangeOf(d.Key.Sort)
	}
	sort.SliceStable(rp.Disjuncts, func(i, j int) bool {
		a, b := rp.Disjuncts[i].Key, rp.Disjuncts[j].Key
		if c := expr.CompareScalars(a.PartitionValue, b.PartitionValue); c != 0 {
			return c < 0 != desc
		}
		if rp.Reverse {
			a, b = b, a
		}
		return ranges[a].lowBefore(ranges[b])
	})
	return nil
}

// overlap reports whether two disjuncts, in read order, share a key.
func (rp *ReadPlan) overlap() bool {
	for i := 1; i < len(rp.Disjuncts); i++ {
		a, b := rp.Disjuncts[i-1].Key, rp.Disjuncts[i].Key
		if !types.Equal(a.PartitionValue, b.PartitionValue) {
			continue
		}
		if rp.Reverse {
			a, b = b, a
		}
		if rangeOf(a.Sort).meets(rangeOf(b.Sort)) {
			return true
		}
	}
	return false
}

// sortRange is the sort key interval of a key condition; a nil bound is
// open on that side.
type sortRange struct {
	low, high         *types.AV
	lowOpen, highOpen bool // the bound itself is out
}

func rangeOf(c *expr.SortKeyCondition) sortRange {
	if c == nil {
		return sortRange{}
	}
	v := &c.Values[0]
	switch c.Op {
	case expr.KeyLT:
		return sortRange{high: v, highOpen: true}
	case expr.KeyLE:
		return sortRange{high: v}
	case expr.KeyGT:
		return sortRange{low: v, lowOpen: true}
	case expr.KeyGE:
		return sortRange{low: v}
	case expr.KeyBetween:
		return sortRange{low: v, high: &c.Values[1]}
	case expr.KeyBeginsWith:
		return sortRange{low: v, high: afterPrefix(*v), highOpen: true}
	}
	return sortRange{low: v, high: v}
}

// afterPrefix is the first value after those that start with v (nil when
// there is none).
func afterPrefix(v types.AV) *types.AV {
	b := []byte(v.S)
	if v.Kind == types.KindB {
		b = append([]byte(nil), v.B...)
	}
	for len(b) > 0 && b[len(b)-1] == 0xff {
		b = b[:len(b)-1]
	}
	if len(b) == 0 {
		return nil
	}
	b[len(b)-1]++
	if v.Kind == types.KindB {
		return &types.AV{Kind: types.KindB, B: b}
	}
	return &types.AV{Kind: types.KindS, S: string(b)}
}

// lowBefore orders ranges by their low bound.
func (r sortRange) lowBefore(o sortRange) bool {
	switch {
	case r.low == nil || o.low == nil:
		return r.low == nil && o.low != nil
	}
	if c := expr.CompareScalars(*r.low, *o.low); c != 0 {
		return c < 0
	}
	return !r.lowOpen && o.lowOpen
}

// meets reports whether r, which starts first, reaches into o.
func (r sortRange) meets(o sortRange) bool {
	if r.high == nil || o.low == nil {
		return true
	}
	c := expr.CompareScalars(*r.high, *o.low)
	return c > 0 || c == 0 && !r.highOpen && !o.lowOpen
}

// keyTypes checks the values of a key read against the key types: the sort
// key first.
func keyTypes(kc *expr.KeyCondition, k ReadKeys) error {
	if sk := kc.Sort; sk != nil {
		if sk.Op == expr.KeyBeginsWith && k.SKind == types.KindN {
			return errf(msgKeyTypeMismatch, k.Sort)
		}
		for _, v := range sk.Values {
			if v.Kind != k.SKind {
				return errf(msgKeyTypeMismatch, k.Sort)
			}
		}
	}
	if kc.PartitionValue.Kind != k.PKind {
		return errf(msgKeyTypeMismatch, k.Partition)
	}
	return nil
}

// planner splits a WHERE clause into key reads.
type planner struct {
	k      ReadKeys
	folded map[expr.Condition]Fold
}

// terms is one disjunct: the AND terms of its leaves, in written order. The
// disjuncts of a clause share them.
type terms struct {
	term        expr.Condition // a leaf
	left, right *terms
}

func (t *terms) leaves(out []expr.Condition) []expr.Condition {
	if t.left == nil {
		return append(out, t.term)
	}
	return t.right.leaves(t.left.leaves(out))
}

// expand turns c into an OR of AND terms, splitting at the ORs that hold a
// predicate on a key attribute and at the INs on one, in written order; more
// tells the list stops at maxListed.
func (pl *planner) expand(c expr.Condition) (list []*terms, more bool) {
	_, isFolded := pl.folded[c]
	if _, isAnd := c.(*expr.AndCondition); !isAnd || isFolded {
		if _, _, _, ok := pl.keyTerm(c); ok {
			return []*terms{{term: c}}, false
		}
	}
	switch x := c.(type) {
	case *expr.AndCondition:
		l, lm := pl.expand(x.Left)
		r, rm := pl.expand(x.Right)
		for _, a := range l {
			for _, b := range r {
				if len(list) == maxListed {
					return list, true
				}
				list = append(list, &terms{left: a, right: b})
			}
		}
		return list, lm || rm
	case *expr.OrCondition:
		if !pl.splits(x.Left) && !pl.splits(x.Right) {
			break
		}
		l, lm := pl.expand(x.Left)
		if lm {
			return l, true
		}
		r, rm := pl.expand(x.Right)
		list = append(l, r...)
		if len(list) > maxListed {
			return list[:maxListed], true
		}
		return list, rm
	case *expr.InCondition:
		if _, ok := pl.k.keyName(x.Value); !ok || !allValues(x.List) {
			break
		}
		for _, o := range x.List {
			list = append(list, &terms{term: &expr.CompareCondition{Op: expr.CmpEQ, Left: x.Value, Right: o}})
		}
		return list, false
	}
	return []*terms{{term: c}}, false
}

func allValues(ops []expr.Operand) bool {
	for _, o := range ops {
		if !isValue(o) {
			return false
		}
	}
	return true
}

// splits reports whether c holds a predicate on a key attribute, which
// splits the OR it is in: a key condition; a key attribute at the left of an
// operator or first in a function, or after a value or a function; any key
// attribute under a NOT over one condition. A key attribute after another
// attribute (a = sk, contains(a, sk)) and a NOT over an AND or an OR do not
// split (ExtendDB suite, measured on Amazon DynamoDB).
func (pl *planner) splits(c expr.Condition) bool {
	if _, _, _, ok := pl.keyTerm(c); ok {
		return true
	}
	first := func(ops ...expr.Operand) bool {
		if pl.k.names(ops[0]) {
			return true
		}
		if isPathOp(ops[0]) {
			return false
		}
		for _, o := range ops[1:] {
			if pl.k.names(o) {
				return true
			}
		}
		return false
	}
	switch c := c.(type) {
	case *expr.AndCondition:
		return pl.splits(c.Left) || pl.splits(c.Right)
	case *expr.OrCondition:
		return pl.splits(c.Left) || pl.splits(c.Right)
	case *expr.NotCondition:
		switch c.Cond.(type) {
		case *expr.AndCondition, *expr.OrCondition:
			return false
		}
		return pl.k.mentions(c.Cond)
	case *expr.CompareCondition:
		return first(c.Left, c.Right)
	case *expr.BetweenCondition:
		return first(c.Value, c.Low, c.High)
	case *expr.InCondition:
		return first(append([]expr.Operand{c.Value}, c.List...)...)
	case *expr.FuncCondition:
		return first(c.Args...)
	}
	return false
}

// names reports whether o is a key attribute, or a function of one.
func (k ReadKeys) names(o expr.Operand) bool {
	_, ok := k.keyName(o)
	return ok || k.funcOfKey(o)
}

// mentions reports whether a key attribute is an operand of c.
func (k ReadKeys) mentions(c expr.Condition) bool {
	any := func(ops ...expr.Operand) bool {
		for _, o := range ops {
			if k.names(o) {
				return true
			}
		}
		return false
	}
	switch c := c.(type) {
	case *expr.AndCondition:
		return k.mentions(c.Left) || k.mentions(c.Right)
	case *expr.OrCondition:
		return k.mentions(c.Left) || k.mentions(c.Right)
	case *expr.NotCondition:
		return k.mentions(c.Cond)
	case *expr.CompareCondition:
		return any(c.Left, c.Right)
	case *expr.BetweenCondition:
		return any(c.Value, c.Low, c.High)
	case *expr.InCondition:
		return any(c.Value) || any(c.List...)
	case *expr.FuncCondition:
		return any(c.Args...)
	}
	return false
}

// keyTerm reads a term made of key conditions only: the partition key
// values, the sort key conditions, and what is left to filter on. Compared
// with a boolean, a key condition (or an AND of them) still reads by key,
// and the literal alone decides, whatever the operator: true keeps every
// item read, false none; any other operand keeps the items where it is true
// (ExtendDB suite, measured on Amazon DynamoDB).
func (pl *planner) keyTerm(c expr.Condition) (pks []types.AV, sks []*expr.SortKeyCondition, rest []expr.Condition, ok bool) {
	f, isFolded := pl.folded[c]
	if n, isNot := c.(*expr.NotCondition); isNot && isFolded && f.Negated {
		pks, sks, rest, ok = pl.keyTerm(n.Cond)
	} else {
		pks, sks, rest, ok = pl.keyTerms(c)
	}
	if ok && isFolded && !f.Literal {
		rest = append(rest, condFalse)
	}
	return pks, sks, rest, ok
}

func (pl *planner) keyTerms(c expr.Condition) (pks []types.AV, sks []*expr.SortKeyCondition, rest []expr.Condition, ok bool) {
	if name, v, ok := keyEquality(c); ok && name == pl.k.Partition {
		return []types.AV{v}, nil, nil, true
	}
	if pl.k.Sort != "" {
		if s, ok := sortCondition(c, pl.k.Sort); ok {
			return nil, []*expr.SortKeyCondition{s}, nil, true
		}
	}
	switch c := c.(type) {
	case *expr.AndCondition:
		p, s, r, ok := pl.keyTerm(c.Left)
		if !ok {
			break
		}
		p2, s2, r2, ok := pl.keyTerm(c.Right)
		if !ok {
			break
		}
		return append(p, p2...), append(s, s2...), append(r, r2...), true
	case *expr.CompareCondition:
		if IsConstant(c) || c.Op != expr.CmpEQ && c.Op != expr.CmpNE {
			break
		}
		cond, other := c.Left, c.Right
		if _, ok := cond.(*expr.CondOperand); !ok {
			cond, other = other, cond
		}
		co, ok := cond.(*expr.CondOperand)
		if !ok {
			break
		}
		p, s, r, ok := pl.keyTerm(co.Cond)
		if !ok {
			break
		}
		holds := &expr.CompareCondition{Op: expr.CmpEQ, Left: other, Right: &expr.ValueOperand{Value: types.Bool(true)}}
		return p, s, append(r, holds), true
	}
	return nil, nil, nil, false
}

// keyPath returns the key attribute that a term of c, in any of its ANDs
// and ORs, tests against values through a path into it ("" none): "Key sk"
// (ExtendDB suite, measured on Amazon DynamoDB; DynamoDB Local answers "Key:
// sk", as the engine does for the other paths into a key attribute).
func (pl *planner) keyPath(c expr.Condition) string {
	switch x := c.(type) {
	case *expr.AndCondition:
		if n := pl.keyPath(x.Left); n != "" {
			return n
		}
		return pl.keyPath(x.Right)
	case *expr.OrCondition:
		if n := pl.keyPath(x.Left); n != "" {
			return n
		}
		return pl.keyPath(x.Right)
	}
	return keyPathTested(c, types.KeySchema{PartitionKey: pl.k.Partition, SortKey: pl.k.Sort}, pl.folded)
}

// read reads one disjunct by key: one equality of the partition key with a
// value and no other predicate on it, at most one key condition on the sort
// key and nothing else on it (the same one twice is one), the other terms in
// the filter. Not ok: the disjunct is a scan.
func (pl *planner) read(ts []expr.Condition) (Disjunct, bool) {
	var pk *types.AV
	var sk *expr.SortKeyCondition
	var rest []expr.Condition
	for _, t := range ts {
		pks, sks, r, ok := pl.keyTerm(t)
		if !ok {
			if pl.scanTerm(t) {
				return Disjunct{}, false
			}
			rest = append(rest, t)
			continue
		}
		rest = append(rest, r...)
		for i := range pks {
			if pk != nil && !types.Equal(*pk, pks[i]) {
				return Disjunct{}, false
			}
			pk = &pks[i]
		}
		for _, s := range sks {
			if sk != nil && !sameSort(sk, s) {
				return Disjunct{}, false
			}
			sk = s
		}
	}
	if pk == nil {
		return Disjunct{}, false
	}
	return Disjunct{Key: &expr.KeyCondition{PartitionKey: pl.k.Partition, PartitionValue: *pk, Sort: sk}, Filter: and(rest)}, true
}

func sameSort(a, b *expr.SortKeyCondition) bool {
	if a.Op != b.Op || len(a.Values) != len(b.Values) {
		return false
	}
	for i := range a.Values {
		if !types.Equal(a.Values[i], b.Values[i]) {
			return false
		}
	}
	return true
}

// sortCondition reads a key condition on the sort key from one term.
func sortCondition(c expr.Condition, name string) (*expr.SortKeyCondition, bool) {
	isName := func(o expr.Operand) bool {
		p, ok := o.(*expr.PathOperand)
		return ok && len(p.Path) == 1 && p.Path[0].Name == name
	}
	value := func(o expr.Operand) (types.AV, bool) {
		v, ok := o.(*expr.ValueOperand)
		if !ok {
			return types.AV{}, false
		}
		return v.Value, true
	}
	switch x := c.(type) {
	case *expr.CompareCondition:
		if IsConstant(x) || x.Op == expr.CmpNE {
			return nil, false
		}
		ops := map[expr.CompareOp]expr.KeyOp{expr.CmpEQ: expr.KeyEQ, expr.CmpLT: expr.KeyLT, expr.CmpLE: expr.KeyLE, expr.CmpGT: expr.KeyGT, expr.CmpGE: expr.KeyGE}
		mirror := map[expr.CompareOp]expr.KeyOp{expr.CmpEQ: expr.KeyEQ, expr.CmpLT: expr.KeyGT, expr.CmpLE: expr.KeyGE, expr.CmpGT: expr.KeyLT, expr.CmpGE: expr.KeyLE}
		if isName(x.Left) {
			if v, ok := value(x.Right); ok {
				return &expr.SortKeyCondition{Name: name, Op: ops[x.Op], Values: []types.AV{v}}, true
			}
		}
		if isName(x.Right) {
			if v, ok := value(x.Left); ok {
				return &expr.SortKeyCondition{Name: name, Op: mirror[x.Op], Values: []types.AV{v}}, true
			}
		}
	case *expr.BetweenCondition:
		if isName(x.Value) {
			lo, ok1 := value(x.Low)
			hi, ok2 := value(x.High)
			if ok1 && ok2 {
				return &expr.SortKeyCondition{Name: name, Op: expr.KeyBetween, Values: []types.AV{lo, hi}}, true
			}
		}
	case *expr.FuncCondition:
		if x.Func == expr.FuncBeginsWith && len(x.Args) == 2 && isName(x.Args[0]) {
			if v, ok := value(x.Args[1]); ok {
				return &expr.SortKeyCondition{Name: name, Op: expr.KeyBeginsWith, Values: []types.AV{v}}, true
			}
		}
	}
	return nil, false
}

// keyName reports whether o is a key attribute of the target by itself.
func (k ReadKeys) keyName(o expr.Operand) (string, bool) {
	p, ok := o.(*expr.PathOperand)
	if !ok || len(p.Path) != 1 {
		return "", false
	}
	n := p.Path[0].Name
	if n == k.Partition || (k.Sort != "" && n == k.Sort) {
		return n, true
	}
	return "", false
}

// funcOfKey reports whether o is a function of a key attribute (size(sk)).
func (k ReadKeys) funcOfKey(o expr.Operand) bool {
	f, ok := o.(*expr.FuncOperand)
	if !ok {
		return false
	}
	for _, x := range f.Args {
		if _, ok := k.keyName(x); ok || k.funcOfKey(x) {
			return true
		}
	}
	return false
}

func isValue(o expr.Operand) bool {
	_, ok := o.(*expr.ValueOperand)
	return ok
}

// keyOp reports whether a comparison of key attribute n with a value
// would be a key condition (= on the partition key; =, <, <=, >, >= on the
// sort key).
func (k ReadKeys) keyOp(n string, op expr.CompareOp) bool {
	if n == k.Partition {
		return op == expr.CmpEQ
	}
	return op != expr.CmpNE
}

// scanTerm reports whether a term of a disjunct (not a key condition) is a
// predicate on a key attribute that makes the read a scan: a key on the
// left with an operator that would make no key condition (<>, an ordering
// operator on the partition key) against a value or an attribute, a key on
// the right of a value with such an operator, BETWEEN on the partition key
// with a value bound, NOT over one condition on a key, a function of a key,
// a key as the first argument of a function or after a value, IN on a key.
// A key compared by an operator of a key condition, a key on the left of a
// function of other attributes (sk <> size(a)), a key on the right of
// another attribute (samesk <> sk), a key after another attribute in a
// function (contains(samesk, sk)), a path into a key attribute and a NOT
// over AND or OR stay in the filter (ExtendDB suite, measured on Amazon
// DynamoDB; DynamoDB Local fails with an internal error on several of
// these).
func (pl *planner) scanTerm(t expr.Condition) bool {
	if _, _, _, ok := pl.keyTerm(t); ok {
		return false
	}
	k := pl.k
	switch c := t.(type) {
	case *expr.CompareCondition:
		ln, lk := k.keyName(c.Left)
		rn, rk := k.keyName(c.Right)
		if k.funcOfKey(c.Left) || k.funcOfKey(c.Right) {
			return true
		}
		switch {
		case lk:
			// Against a function of other attributes, the term stays
			// in the filter (sk <> size(a)).
			if _, f := c.Right.(*expr.FuncOperand); f {
				return false
			}
			return !k.keyOp(ln, c.Op)
		case rk:
			// After another attribute, the term stays in the filter
			// (samesk <> sk, samesk > pk).
			if !isValue(c.Left) {
				return false
			}
			return !k.keyOp(rn, mirror(c.Op))
		}
	case *expr.BetweenCondition:
		if n, ok := k.keyName(c.Value); ok {
			return n == k.Partition && (isValue(c.Low) || isValue(c.High))
		}
	case *expr.InCondition:
		if _, ok := k.keyName(c.Value); ok {
			return true
		}
	case *expr.FuncCondition:
		for i, x := range c.Args {
			if n, ok := k.keyName(x); ok {
				if i == 0 && c.Func == expr.FuncBeginsWith && n == k.Sort {
					continue
				}
				// A key after another attribute or a function of one
				// stays in the filter (contains(samesk, sk)); after a
				// value it makes a scan (contains('x', sk)).
				if i > 0 && !isValue(c.Args[0]) {
					continue
				}
				return true
			}
			if k.funcOfKey(x) {
				return true
			}
		}
	case *expr.NotCondition:
		switch c.Cond.(type) {
		case *expr.AndCondition, *expr.OrCondition:
			return false
		}
		return k.mentions(c.Cond)
	case *expr.AndCondition:
		return pl.scanTerm(c.Left) || pl.scanTerm(c.Right)
	case *expr.OrCondition:
		return pl.scanTerm(c.Left) || pl.scanTerm(c.Right)
	}
	return false
}

func mirror(op expr.CompareOp) expr.CompareOp {
	switch op {
	case expr.CmpLT:
		return expr.CmpGT
	case expr.CmpLE:
		return expr.CmpGE
	case expr.CmpGT:
		return expr.CmpLT
	case expr.CmpGE:
		return expr.CmpLE
	}
	return op
}

// hasScanTerm reports whether any term of c makes a read a scan.
func (pl *planner) hasScanTerm(c expr.Condition) bool {
	switch x := c.(type) {
	case *expr.AndCondition:
		return pl.hasScanTerm(x.Left) || pl.hasScanTerm(x.Right)
	case *expr.OrCondition:
		return pl.hasScanTerm(x.Left) || pl.hasScanTerm(x.Right)
	case *expr.InCondition:
		if _, ok := pl.k.keyName(x.Value); ok {
			return !allValues(x.List)
		}
	}
	return pl.scanTerm(c)
}

// MsgFilterKey refuses a key attribute in the filter of a read by key.
const msgFilterKey = "Filter Expression can only contain non-primary key attributes: Primary key attribute: %s"

// filterKey returns the key attribute a filter names, as the refusal names
// it: the partition key of a global index, else the sort key, when it is
// named, else the first named.
func filterKey(f expr.Condition, k ReadKeys, global bool) string {
	var names []string
	var op func(o expr.Operand)
	var cond func(c expr.Condition)
	// grouped: under a NOT over AND or OR, where a path into a key
	// attribute names it too (ExtendDB suite, measured on Amazon DynamoDB);
	// elsewhere such a path gets the engine's refusal ("Key: sk", DynamoDB
	// Local).
	grouped := 0
	op = func(o expr.Operand) {
		switch o := o.(type) {
		case *expr.PathOperand:
			if n, ok := k.keyName(o); ok {
				names = append(names, n)
			} else if n := o.Path[0].Name; grouped > 0 && (n == k.Partition || (k.Sort != "" && n == k.Sort)) {
				names = append(names, n)
			}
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
			switch c.Cond.(type) {
			case *expr.AndCondition, *expr.OrCondition:
				grouped++
				cond(c.Cond)
				grouped--
			default:
				cond(c.Cond)
			}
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
	cond(f)
	if len(names) == 0 {
		return ""
	}
	first := k.Sort
	if global || first == "" {
		first = k.Partition
	}
	for _, n := range names {
		if n == first {
			return n
		}
	}
	return names[0]
}

// UpdateSize is the statement size of the SET actions of an UPDATE, which
// may not exceed an item: the names of each target path and the values the
// actions use, without the fallback of an if_not_exists (DynamoDB Local
// counts what may be stored).
func UpdateSize(u *expr.Update) int {
	if u == nil {
		return 0
	}
	n := 0
	for _, a := range u.Actions {
		if a.Kind != expr.ActionSet && a.Kind != expr.ActionAdd {
			continue
		}
		n += expr.PathNamesSize(a.Path) + valuesSize(a.Value)
	}
	return n
}

func valuesSize(o expr.Operand) int {
	switch o := o.(type) {
	case *expr.ValueOperand:
		return types.ValueSize(o.Value)
	case *expr.FuncOperand:
		if o.Func == expr.FuncIfNotExists {
			return 0
		}
		n := 0
		for _, a := range o.Args {
			n += valuesSize(a)
		}
		return n
	case *expr.ArithOperand:
		return valuesSize(o.Left) + valuesSize(o.Right)
	}
	return 0
}
