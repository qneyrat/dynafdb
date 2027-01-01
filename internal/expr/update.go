// Package expr: application of an UpdateExpression to an item (SET, REMOVE, ADD,
// DELETE), with DynamoDB's run-time errors in DynamoDB's order.

package expr

import (
	"bytes"
	"sort"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Run-time messages of UpdateItem (ValidationException, no "Invalid UpdateExpression"
// prefix).
const (
	MsgUpdateInvalidPath = "The document path provided in the update expression is invalid for update"
	MsgUpdateBadType     = "An operand in the update expression has an incorrect data type"
	MsgUpdateMissing     = "The provided expression refers to an attribute that does not exist in the item"
)

// setResult is a SET operand computed against the old item.
type setResult struct {
	av      types.AV
	missing bool  // an operand path is absent (MsgUpdateMissing)
	badType bool  // an operand has the wrong type (MsgUpdateBadType)
	arith   error // *number.Error from + or -, reported after the other errors
}

// editOp is what happens at the end of a path once the update is applied.
type editOp uint8

const (
	editNone editOp = iota
	editSet
	editRemove
)

type editNode struct {
	op    editOp
	val   types.AV
	names map[string]*editNode
	idx   map[int]*editNode
}

func (n *editNode) child(e PathElement) *editNode {
	if e.IsIndex {
		if n.idx == nil {
			n.idx = map[int]*editNode{}
		}
		c := n.idx[e.Index]
		if c == nil {
			c = &editNode{}
			n.idx[e.Index] = c
		}
		return c
	}
	if n.names == nil {
		n.names = map[string]*editNode{}
	}
	c := n.names[e.Name]
	if c == nil {
		c = &editNode{}
		n.names[e.Name] = c
	}
	return c
}

// ApplyUpdate applies u to old and returns the new item. old is the stored item, or,
// when no item has this key, the request's Key: DynamoDB creates the item from its key
// attributes, and operands can read them ("SET a = pk" copies the key). The result
// shares no memory with old or with the values of u; old is not modified.
//
// Errors are *Error values with DynamoDB's message. CheckUpdateKeys (an action on a
// key attribute) runs first. Then the actions run one by one, each failing fast, in
// the order DynamoDB Local walks their target paths (actionOrder in paths.go: a
// depth-first walk of the path tree in java.util.HashMap order, so "SET a = :big +
// :big, b = zz" fails on b and "SET a7 = :big + :big, a1 = zz" fails on a7). For one
// action the checks are:
//
//  1. MsgUpdateInvalidPath: the parent of the target path is absent, or is not a map
//     (for a name) or a list (for an index); the last element itself may be absent
//     (SET and ADD create it, a list index past the end appends, REMOVE and DELETE
//     do nothing);
//  2. SET: the operands are read left to right and the first problem met wins:
//     MsgUpdateBadType (+ or - on a non-number, list_append on a non-list) or
//     MsgUpdateMissing (an absent path; if_not_exists falls back); then the number
//     package's precision and range errors of + and -;
//  3. ADD: a number to a number gives the number package's errors; ADD or DELETE on
//     an attribute of another type (or a set of another kind) gives MsgUpdateBadType.
//
// Once every action has run, the new item is checked: types.MsgNestingShort when it
// nests more than types.MaxNesting lists and maps, then types.MsgUpdateItemTooLarge
// when it exceeds types.MaxItemSize.
//
// Every operand is read from old, and list indexes are positions in the old list: a
// list first gets its in-place SET, ADD and DELETE results, then loses its REMOVEd
// elements, then gets the SET and ADD past its end appended in index order. A DELETE
// that empties a set removes the attribute (or the list element, shifting the list).
func (u *Update) ApplyUpdate(old types.Item, ks types.KeySchema) (types.Item, error) {
	if err := CheckUpdateKeys(u, ks); err != nil {
		return nil, err
	}
	n := len(u.Actions)
	results := make([]types.AV, n) // new value of the target
	ops := make([]editOp, n)
	paths := make([]Path, n)
	for i, a := range u.Actions {
		paths[i] = a.Path
	}
	for _, i := range actionOrder(paths) {
		a := u.Actions[i]
		if !validTarget(old, a.Path) {
			return nil, errorf(MsgUpdateInvalidPath)
		}
		switch a.Kind {
		case ActionSet:
			r := evalSet(a.Value, old)
			switch {
			case r.badType:
				return nil, errorf(MsgUpdateBadType)
			case r.missing:
				return nil, errorf(MsgUpdateMissing)
			case r.arith != nil:
				return nil, r.arith
			}
			results[i], ops[i] = r.av, editSet
		case ActionRemove:
			ops[i] = editRemove
		case ActionAdd:
			v := a.Value.(*ValueOperand).Value
			cur, ok := resolve(old, a.Path)
			switch {
			case !ok:
				results[i], ops[i] = types.Clone(v), editSet
			case cur.Kind == types.KindN && v.Kind == types.KindN:
				sum, err := addNumbers(cur.N, v.N, ArithAdd)
				if err != nil {
					return nil, err
				}
				results[i], ops[i] = sum, editSet
			case cur.Kind == v.Kind && isSet(v.Kind):
				results[i], ops[i] = setUnion(cur, v), editSet
			default:
				return nil, errorf(MsgUpdateBadType)
			}
		case ActionDelete:
			v := a.Value.(*ValueOperand).Value
			cur, ok := resolve(old, a.Path)
			switch {
			case !ok:
				// nothing to delete from
			case cur.Kind == v.Kind && isSet(v.Kind):
				if d, empty := setDifference(cur, v); empty {
					ops[i] = editRemove
				} else {
					results[i], ops[i] = d, editSet
				}
			default:
				return nil, errorf(MsgUpdateBadType)
			}
		}
	}
	// Build the new item.
	root := &editNode{}
	for i, a := range u.Actions {
		if ops[i] == editNone {
			continue
		}
		node := root
		for _, e := range a.Path {
			node = node.child(e)
		}
		node.op, node.val = ops[i], results[i]
	}
	out := types.CloneItem(old)
	if out == nil {
		out = types.Item{}
	}
	applyMap(out, root)
	// 7. and 8. limits of the new item.
	for _, v := range out {
		if types.TooDeep(v) {
			return nil, errorf("%s", types.MsgNestingShort)
		}
	}
	if types.ItemSize(out) > types.MaxItemSize {
		return nil, errorf("%s", types.MsgUpdateItemTooLarge)
	}
	return out, nil
}

// validTarget reports whether the parent of p exists in item with the container type
// the last element needs.
func validTarget(item types.Item, p Path) bool {
	if len(p) == 1 {
		return true
	}
	parent, ok := resolve(item, p[:len(p)-1])
	if !ok {
		return false
	}
	if p[len(p)-1].IsIndex {
		return parent.Kind == types.KindL
	}
	return parent.Kind == types.KindM
}

// evalSet computes the value of a SET action from the old item.
func evalSet(o Operand, item types.Item) setResult {
	switch o := o.(type) {
	case *PathOperand:
		v, ok := resolve(item, o.Path)
		if !ok {
			return setResult{missing: true}
		}
		return setResult{av: types.Clone(v)}
	case *ValueOperand:
		return setResult{av: types.Clone(o.Value)}
	case *FuncOperand:
		switch o.Func {
		case FuncIfNotExists:
			if p, ok := o.Args[0].(*PathOperand); ok {
				if v, ok := resolve(item, p.Path); ok {
					return setResult{av: types.Clone(v)}
				}
			}
			return evalSet(o.Args[1], item)
		case FuncListAppend:
			l := evalSet(o.Args[0], item)
			if l.missing || l.badType {
				return l
			}
			if l.av.Kind != types.KindL {
				return setResult{badType: true}
			}
			r := evalSet(o.Args[1], item)
			if r.missing || r.badType {
				return r
			}
			if r.av.Kind != types.KindL {
				return setResult{badType: true}
			}
			arith := l.arith
			if arith == nil {
				arith = r.arith
			}
			out := make([]types.AV, 0, len(l.av.L)+len(r.av.L))
			out = append(append(out, l.av.L...), r.av.L...)
			return setResult{av: types.L(out...), arith: arith}
		}
		return setResult{badType: true}
	case *ArithOperand:
		l := evalSet(o.Left, item)
		if l.missing || l.badType {
			return l
		}
		if l.av.Kind != types.KindN {
			return setResult{badType: true}
		}
		r := evalSet(o.Right, item)
		if r.missing || r.badType {
			return r
		}
		if r.av.Kind != types.KindN {
			return setResult{badType: true}
		}
		if l.arith != nil {
			return l
		}
		if r.arith != nil {
			return r
		}
		v, err := addNumbers(l.av.N, r.av.N, o.Op)
		if err != nil {
			return setResult{arith: err}
		}
		return setResult{av: v}
	}
	return setResult{badType: true}
}

// addNumbers computes a + b or a - b exactly. Errors are *Error with the number
// package's message.
func addNumbers(a, b string, op ArithOp) (types.AV, error) {
	x, err := number.Parse(a)
	if err != nil {
		return types.AV{}, errorf("%s", err.Error())
	}
	y, err := number.Parse(b)
	if err != nil {
		return types.AV{}, errorf("%s", err.Error())
	}
	var r number.Decimal
	if op == ArithSub {
		r, err = x.Sub(y)
	} else {
		r, err = x.Add(y)
	}
	if err != nil {
		return types.AV{}, errorf("%s", err.Error())
	}
	return types.N(r.Canonical()), nil
}

func isSet(k types.Kind) bool {
	return k == types.KindSS || k == types.KindNS || k == types.KindBS
}

// setUnion returns cur with the elements of v it lacks appended (both of the same set
// kind).
func setUnion(cur, v types.AV) types.AV {
	out := types.Clone(cur)
	switch v.Kind {
	case types.KindSS:
		for _, s := range v.SS {
			if !hasString(out.SS, s, false) {
				out.SS = append(out.SS, s)
			}
		}
	case types.KindNS:
		for _, s := range v.NS {
			if !hasString(out.NS, s, true) {
				out.NS = append(out.NS, s)
			}
		}
	case types.KindBS:
		for _, b := range v.BS {
			if !hasBytes(out.BS, b) {
				out.BS = append(out.BS, append([]byte(nil), b...))
			}
		}
	}
	return out
}

// setDifference returns cur without the elements of v, and whether nothing is left.
func setDifference(cur, v types.AV) (types.AV, bool) {
	out := types.AV{Kind: cur.Kind}
	switch v.Kind {
	case types.KindSS:
		for _, s := range cur.SS {
			if !hasString(v.SS, s, false) {
				out.SS = append(out.SS, s)
			}
		}
		return out, len(out.SS) == 0
	case types.KindNS:
		for _, s := range cur.NS {
			if !hasString(v.NS, s, true) {
				out.NS = append(out.NS, s)
			}
		}
		return out, len(out.NS) == 0
	case types.KindBS:
		for _, b := range cur.BS {
			if !hasBytes(v.BS, b) {
				out.BS = append(out.BS, append([]byte(nil), b...))
			}
		}
		return out, len(out.BS) == 0
	}
	return out, true
}

func hasString(set []string, s string, numeric bool) bool {
	for _, x := range set {
		if x == s || numeric && numberEqual(x, s) {
			return true
		}
	}
	return false
}

func hasBytes(set [][]byte, b []byte) bool {
	for _, x := range set {
		if bytes.Equal(x, b) {
			return true
		}
	}
	return false
}

// applyMap applies the edits below node to the map m in place (m belongs to the new
// item).
func applyMap(m map[string]types.AV, node *editNode) {
	for name, c := range node.names {
		switch c.op {
		case editSet:
			m[name] = c.val
		case editRemove:
			delete(m, name)
		default:
			if v, ok := m[name]; ok {
				m[name] = applyValue(v, c)
			}
		}
	}
}

// applyValue applies the edits below node inside v, a map or a list.
func applyValue(v types.AV, node *editNode) types.AV {
	switch v.Kind {
	case types.KindM:
		if v.M == nil {
			v.M = map[string]types.AV{}
		}
		applyMap(v.M, node)
	case types.KindL:
		v.L = applyList(v.L, node)
	}
	return v
}

// applyList returns l with the edits below node: in-place changes, removals, then
// appends past the end in index order.
func applyList(l []types.AV, node *editNode) []types.AV {
	out := make([]types.AV, 0, len(l)+len(node.idx))
	for i, el := range l {
		c := node.idx[i]
		switch {
		case c == nil:
			out = append(out, el)
		case c.op == editSet:
			out = append(out, c.val)
		case c.op == editRemove:
		default:
			out = append(out, applyValue(el, c))
		}
	}
	var extra []int
	for i, c := range node.idx {
		if i >= len(l) && c.op == editSet {
			extra = append(extra, i)
		}
	}
	sort.Ints(extra)
	for _, i := range extra {
		out = append(out, node.idx[i].val)
	}
	return out
}

// OnlyRemoves reports whether u only removes data (REMOVE and DELETE actions, at least
// one). On a key that holds no item such an update writes nothing: the item is not
// created and no action runs, not even to refuse a path (the service, measured by the
// ExtendDB suite, tests/test_update_remove_only_missing_item.py; DynamoDB Local creates
// the item from its key).
func (u *Update) OnlyRemoves() bool {
	for _, a := range u.Actions {
		if a.Kind != ActionRemove && a.Kind != ActionDelete {
			return false
		}
	}
	return len(u.Actions) > 0
}

// ReturnedAttributes returns the attributes of ReturnValues UPDATED_OLD (item = old
// item) or UPDATED_NEW (item = new item): what the paths of the actions select in item,
// inside its maps and lists, like a projection ("SET m.a = :v" returns {m: {a: ...}},
// "SET l[9] = :v" on a short list nothing). The result is nil when no path exists, and
// shares no memory with item. For UPDATED_OLD on an item that did not exist, pass nil
// (not the Key given to ApplyUpdate). DynamoDB Local returns the whole top-level
// attributes (ExtendDB suite, tests/test_update_remove_list_indexes.py).
func (u *Update) ReturnedAttributes(item types.Item) types.Item {
	paths := make([]Path, len(u.Actions))
	for i, a := range u.Actions {
		paths[i] = a.Path
	}
	out := Project(item, paths)
	if len(out) == 0 {
		return nil
	}
	return out
}

// StatementSize is the size DynamoDB gives an UpdateExpression, held to
// types.MaxItemSize independently of the finished item (types.MsgUpdateItemTooLarge,
// checked before the item is read): for each SET and ADD action, each distinct
// attribute name of its target path (a name repeated in one path counts once, a list
// index nothing), plus the size of each value placeholder the action uses, once per
// use. REMOVE and DELETE actions, path operands and functions count nothing. Measured
// against Amazon DynamoDB by the ExtendDB suite (tests/test_item_size_at_limit.py),
// identical on DynamoDB Local.
func (u *Update) StatementSize() int {
	n := 0
	for _, a := range u.Actions {
		if a.Kind != ActionSet && a.Kind != ActionAdd {
			continue
		}
		n += PathNamesSize(a.Path)
		n += valuesSize(a.Value)
	}
	return n
}

// PathNamesSize is the total length of the distinct names of p.
func PathNamesSize(p Path) int {
	n := 0
	for i, e := range p {
		if e.IsIndex {
			continue
		}
		seen := false
		for _, f := range p[:i] {
			if !f.IsIndex && f.Name == e.Name {
				seen = true
				break
			}
		}
		if !seen {
			n += len(e.Name)
		}
	}
	return n
}

func valuesSize(o Operand) int {
	switch o := o.(type) {
	case *ValueOperand:
		return types.ValueSize(o.Value)
	case *FuncOperand:
		n := 0
		for _, a := range o.Args {
			n += valuesSize(a)
		}
		return n
	case *ArithOperand:
		return valuesSize(o.Left) + valuesSize(o.Right)
	}
	return 0
}
