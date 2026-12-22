package partiql

import (
	"sort"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of the key analysis (DynamoDB Local).
const (
	MsgMandatoryKey    = "Where clause does not contain a mandatory equality on all key attributes"
	MsgOverlap         = "Overlapping conditions with range keys are not supported in where clause"
	MsgOrderByWhere    = "Must have WHERE clause in the statement when using ORDER BY clause."
	MsgOrderByHash     = "Must have at least one non-optional hash key condition in WHERE clause when using ORDER BY clause."
	MsgOrderByPath     = "Argument to ORDER BY must be of type VariableReference. Type: PATH"
	msgOrderByKey      = "Variable reference %s in ORDER BY clause must be part of the primary key"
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
func keyPathTested(t expr.Condition, ks types.KeySchema, folded map[*expr.NotCondition]bool) string {
	if n, ok := t.(*expr.NotCondition); ok && folded[n] {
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
// the condition instead of a refusal.
func WriteKey(c expr.Condition, ks types.KeySchema, firstWins bool, folded map[*expr.NotCondition]bool) (types.Item, expr.Condition, error) {
	if c == nil {
		return nil, nil, errf(MsgMandatoryKey)
	}
	key := types.Item{}
	var rest []expr.Condition
	for _, t := range conjuncts(c) {
		if k := keyPathTested(t, ks, folded); k != "" {
			return nil, nil, errf(msgKeyScalar, k)
		}
		name, v, ok := keyEquality(t)
		if ok && (name == ks.PartitionKey || (ks.HasSortKey() && name == ks.SortKey)) {
			if _, dup := key[name]; dup {
				if firstWins {
					rest = append(rest, t)
					continue
				}
				return nil, nil, errf(msgMultipleOnKey, name)
			}
			key[name] = v
			continue
		}
		rest = append(rest, t)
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
	return key, and(rest), nil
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
}

// ReadPlan is how a SELECT reads: Scan with Filter, or the key reads in
// Disjuncts.
type ReadPlan struct {
	Scan      bool
	Filter    expr.Condition
	Disjuncts []Disjunct
}

// maxDisjuncts bounds the split of a WHERE clause into key reads;
// maxSplit bounds the work of splitting.
const (
	maxDisjuncts = 50
	maxSplit     = 1000
)

// MsgTooManyReads refuses a SELECT that reads by key in more than
// maxDisjuncts parts.
const MsgTooManyReads = "Too many decomposed read operations for a given query."

// PlanRead decides how a WHERE clause reads its target: by key (one
// Disjunct per OR branch or IN value on a key attribute) or by scan.
func PlanRead(c expr.Condition, k ReadKeys) (*ReadPlan, error) {
	if c == nil {
		return &ReadPlan{Scan: true}, nil
	}
	ds := split(c, k)
	if ds == nil {
		if hasScanTerm(c, k) {
			return &ReadPlan{Scan: true, Filter: c}, nil
		}
		return nil, errf(MsgTooManyReads)
	}
	rp := &ReadPlan{}
	for _, terms := range ds {
		d, ok, err := keyRead(terms, k)
		if err != nil {
			return nil, err
		}
		if !ok {
			return &ReadPlan{Scan: true, Filter: c}, nil
		}
		rp.Disjuncts = append(rp.Disjuncts, d)
	}
	if len(rp.Disjuncts) > maxDisjuncts {
		return nil, errf(MsgTooManyReads)
	}
	// One key attribute is named for the whole filter, whatever the term
	// order (ExtendDB suite, measured on Amazon DynamoDB).
	var filters []expr.Condition
	for _, d := range rp.Disjuncts {
		if d.Filter != nil {
			filters = append(filters, d.Filter)
		}
	}
	if len(filters) > 0 {
		if n := filterKey(and(filters), k, k.Global); n != "" {
			return nil, errf(msgFilterKey, n)
		}
	}
	return rp, nil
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

// mentionsKey reports whether a condition tests a key attribute directly
// (a top-level path operand naming it).
func mentionsKey(c expr.Condition, k ReadKeys) bool {
	isKey := func(o expr.Operand) bool {
		p, ok := o.(*expr.PathOperand)
		return ok && len(p.Path) == 1 && (p.Path[0].Name == k.Partition || (k.Sort != "" && p.Path[0].Name == k.Sort))
	}
	switch c := c.(type) {
	case *expr.AndCondition:
		return mentionsKey(c.Left, k) || mentionsKey(c.Right, k)
	case *expr.OrCondition:
		return mentionsKey(c.Left, k) || mentionsKey(c.Right, k)
	case *expr.NotCondition:
		return mentionsKey(c.Cond, k)
	case *expr.CompareCondition:
		return isKey(c.Left) || isKey(c.Right)
	case *expr.BetweenCondition:
		return isKey(c.Value)
	case *expr.InCondition:
		return isKey(c.Value)
	case *expr.FuncCondition:
		return len(c.Args) > 0 && isKey(c.Args[0])
	}
	return false
}

// split turns c into an OR of AND term lists, splitting at ORs that test a
// key attribute and at INs on a key attribute. nil when it grows too much.
func split(c expr.Condition, k ReadKeys) [][]expr.Condition {
	switch x := c.(type) {
	case *expr.AndCondition:
		l := split(x.Left, k)
		r := split(x.Right, k)
		if l == nil || r == nil || len(l)*len(r) > maxSplit {
			return nil
		}
		var out [][]expr.Condition
		for _, a := range l {
			for _, b := range r {
				t := append(append([]expr.Condition{}, a...), b...)
				out = append(out, t)
			}
		}
		return out
	case *expr.OrCondition:
		if !mentionsKey(x.Left, k) && !mentionsKey(x.Right, k) {
			return [][]expr.Condition{{c}}
		}
		l := split(x.Left, k)
		r := split(x.Right, k)
		if l == nil || r == nil || len(l)+len(r) > maxSplit {
			return nil
		}
		return append(l, r...)
	case *expr.InCondition:
		p, ok := x.Value.(*expr.PathOperand)
		if !ok || len(p.Path) != 1 || (p.Path[0].Name != k.Partition && (k.Sort == "" || p.Path[0].Name != k.Sort)) {
			break
		}
		var out [][]expr.Condition
		for _, o := range x.List {
			if _, ok := o.(*expr.ValueOperand); !ok {
				return [][]expr.Condition{{c}}
			}
		}
		if len(x.List) > maxSplit {
			return nil
		}
		list := append([]expr.Operand(nil), x.List...)
		sort.SliceStable(list, func(i, j int) bool {
			a, b := list[i].(*expr.ValueOperand).Value, list[j].(*expr.ValueOperand).Value
			if a.Kind != b.Kind {
				return a.Kind < b.Kind
			}
			switch a.Kind {
			case types.KindS, types.KindN, types.KindB:
				return expr.CompareScalars(a, b) < 0
			}
			return false
		})
		for _, o := range list {
			out = append(out, []expr.Condition{&expr.CompareCondition{Op: expr.CmpEQ, Left: x.Value, Right: o}})
		}
		return out
	}
	return [][]expr.Condition{{c}}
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

// keyRead reads one disjunct: exactly one equality of the partition key
// with a value, at most one key condition on the sort key, the other terms
// not testing key attributes.
func keyRead(terms []expr.Condition, k ReadKeys) (Disjunct, bool, error) {
	var pk *types.AV
	var sk *expr.SortKeyCondition
	var rest []expr.Condition
	var pks []types.AV
	var sks []*expr.SortKeyCondition
	keyed, scan := true, false
	keyPath := ""
	for _, t := range terms {
		if name, v, ok := keyEquality(t); ok && name == k.Partition {
			pks = append(pks, v)
			if pk != nil {
				keyed = false
			}
			vv := v
			pk = &vv
			continue
		}
		if k.Sort != "" {
			if c, ok := sortCondition(t, k.Sort); ok {
				sks = append(sks, c)
				if sk != nil {
					keyed = false
				}
				sk = c
				continue
			}
		}
		if scanTerm(t, k) {
			scan = true
		}
		if keyPath == "" {
			keyPath = keyPathTested(t, types.KeySchema{PartitionKey: k.Partition, SortKey: k.Sort}, nil)
		}
		rest = append(rest, t)
	}
	if pk == nil || scan {
		return Disjunct{}, false, nil
	}
	// A path into a key attribute tested against values, in a read by
	// key, is refused as in a write: "Key sk" (ExtendDB suite, measured on
	// Amazon DynamoDB; DynamoDB Local answers "Key: sk" from the engine).
	if keyPath != "" {
		return Disjunct{}, false, errf(msgKeyScalar, keyPath)
	}
	// The values of the key terms are checked when the partition key has
	// an equality and no term makes a scan: the sort key first.
	for _, c := range sks {
		if err := keyTypes(&expr.KeyCondition{PartitionValue: types.AV{Kind: k.PKind}, Sort: c}, k); err != nil {
			return Disjunct{}, false, err
		}
	}
	for _, v := range pks {
		if v.Kind != k.PKind {
			return Disjunct{}, false, errf(msgKeyTypeMismatch, k.Partition)
		}
	}
	if !keyed {
		return Disjunct{}, false, nil
	}
	return Disjunct{Key: &expr.KeyCondition{PartitionKey: k.Partition, PartitionValue: *pk, Sort: sk}, Filter: and(rest)}, true, nil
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
func scanTerm(t expr.Condition, k ReadKeys) bool {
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
		return mentionsKey(c.Cond, k)
	case *expr.AndCondition:
		return scanTerm(c.Left, k) || scanTerm(c.Right, k)
	case *expr.OrCondition:
		return scanTerm(c.Left, k) || scanTerm(c.Right, k)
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
func hasScanTerm(c expr.Condition, k ReadKeys) bool {
	switch x := c.(type) {
	case *expr.AndCondition:
		return hasScanTerm(x.Left, k) || hasScanTerm(x.Right, k)
	case *expr.OrCondition:
		return hasScanTerm(x.Left, k) || hasScanTerm(x.Right, k)
	case *expr.InCondition:
		if _, ok := k.keyName(x.Value); ok {
			for _, o := range x.List {
				if !isValue(o) {
					return true
				}
			}
			return false
		}
	}
	return scanTerm(c, k)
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
