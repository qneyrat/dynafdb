// Package expr: key-schema validation of a KeyConditionExpression.

package expr

import "github.com/qneyrat/dynafdb/internal/types"

// Messages of a key condition. Those found on the expression alone name it,
// but for the ones on the operands of a condition ("Invalid condition in
// KeyConditionExpression"), as on Amazon DynamoDB.
const (
	msgKeyScalar       = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: %s"
	msgKeyBadOperator  = "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression: %s"
	msgKeyNestedOp     = "Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested operations"
	msgKeyNestedAttr   = "Invalid KeyConditionExpression: KeyConditionExpressions cannot have conditions on nested attributes"
	msgKeyDuplicate    = "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one condition per key"
	msgKeyFirstOperand = "Invalid condition in KeyConditionExpression: %s operator must have the key attribute as its first operand"
	msgKeyMultiNames   = "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition"
	msgKeyNoKey        = "Invalid condition in KeyConditionExpression: No key attribute specified"

	msgKeyCount        = "The number of query conditions (%d) exceeds the number of key attributes defined in the schema (%d)"
	msgKeyMissed       = "Query condition missed key schema element: %s"
	msgKeyNotSupported = "Query key condition not supported"
	msgKeyTypeMismatch = "One or more parameter values were invalid: Condition parameter type does not match schema type"
)

// CheckKeyCondition checks a condition returned by ParseKeyCondition against
// the key schema of the queried table or index: KeyLeaves, then
// CheckKeyLeaves.
func CheckKeyCondition(cond Condition, ks types.KeySchema) (*KeyCondition, error) {
	leaves, err := KeyLeaves(cond)
	if err != nil {
		return nil, err
	}
	return CheckKeyLeaves(leaves, ks)
}

// CheckKeyLeaves checks the conditions of a Query (KeyLeaves, or the legacy
// KeyConditions) against a key schema with one HASH attribute, in Amazon
// DynamoDB's order (measured by the ExtendDB suite,
// tests/python/test_query_non_key_clause.py):
//
//  1. more conditions than key attributes;
//  2. no condition on the HASH attribute, which is named;
//  3. a value of another type on it, then an operator other than =;
//  4. a second condition on another attribute than the RANGE one, which is
//     named;
//  5. a value of another type on the RANGE attribute.
//
// Values are not checked for emptiness or size.
func CheckKeyLeaves(leaves []KeyLeaf, ks types.KeySchema) (*KeyCondition, error) {
	attrs := 1
	if ks.HasSortKey() {
		attrs = 2
	}
	if len(leaves) > attrs {
		return nil, errorf(msgKeyCount, len(leaves), attrs)
	}
	find := func(name string) *KeyLeaf {
		for i := range leaves {
			if leaves[i].Name == name {
				return &leaves[i]
			}
		}
		return nil
	}
	pk := find(ks.PartitionKey)
	switch {
	case pk == nil:
		return nil, errorf(msgKeyMissed, ks.PartitionKey)
	case !pk.hasKind(ks.PartitionKind):
		return nil, errorf(msgKeyTypeMismatch)
	case pk.Op != KeyEQ:
		return nil, errorf(msgKeyNotSupported)
	}
	out := &KeyCondition{PartitionKey: pk.Name, PartitionValue: pk.Values[0]}
	if len(leaves) == 1 {
		return out, nil
	}
	sk := find(ks.SortKey)
	switch {
	case sk == nil:
		return nil, errorf(msgKeyMissed, ks.SortKey)
	case !sk.hasKind(ks.SortKind):
		return nil, errorf(msgKeyTypeMismatch)
	}
	out.Sort = &SortKeyCondition{Name: sk.Name, Op: sk.Op, Values: sk.Values}
	return out, nil
}

// firstNestedKey finds, in textual order, a path longer than one element whose first
// element is a key attribute.
func firstNestedKey(cond Condition, isKey func(string) bool) (string, bool) {
	var found string
	var visit func(o Operand) bool
	visit = func(o Operand) bool {
		switch o := o.(type) {
		case *PathOperand:
			if len(o.Path) > 1 && isKey(o.Path[0].Name) {
				found = o.Path[0].Name
				return true
			}
		case *FuncOperand:
			for _, a := range o.Args {
				if visit(a) {
					return true
				}
			}
		case *CondOperand:
			if k, ok := firstNestedKey(o.Cond, isKey); ok {
				found = k
				return true
			}
		}
		return false
	}
	var walk func(c Condition) bool
	walk = func(c Condition) bool {
		for _, o := range condOperands(c) {
			if visit(o) {
				return true
			}
		}
		for _, k := range condChildren(c) {
			if walk(k) {
				return true
			}
		}
		return false
	}
	return found, walk(cond)
}

func condOperands(c Condition) []Operand {
	switch c := c.(type) {
	case *CompareCondition:
		return []Operand{c.Left, c.Right}
	case *BetweenCondition:
		return []Operand{c.Value, c.Low, c.High}
	case *InCondition:
		return append([]Operand{c.Value}, c.List...)
	case *FuncCondition:
		return c.Args
	}
	return nil
}

func condChildren(c Condition) []Condition {
	switch c := c.(type) {
	case *AndCondition:
		return []Condition{c.Left, c.Right}
	case *OrCondition:
		return []Condition{c.Left, c.Right}
	case *NotCondition:
		return []Condition{c.Cond}
	}
	return nil
}

var flipOp = map[CompareOp]KeyOp{CmpEQ: KeyEQ, CmpLT: KeyGT, CmpLE: KeyGE, CmpGT: KeyLT, CmpGE: KeyLE}
var keyOp = map[CompareOp]KeyOp{CmpEQ: KeyEQ, CmpLT: KeyLT, CmpLE: KeyLE, CmpGT: KeyGT, CmpGE: KeyGE}

// KeyLeaf is one condition of a key condition: an attribute, its operator
// and its operand values (two for KeyBetween). A caller that builds leaves
// from legacy KeyConditions may leave Op 0 for an operator that is not
// indexable; KeyLeaves never does.
type KeyLeaf struct {
	Name   string
	Op     KeyOp
	Values []types.AV
}

func (l *KeyLeaf) hasKind(k types.Kind) bool {
	for _, v := range l.Values {
		if v.Kind != k {
			return false
		}
	}
	return true
}

// KeyLeaves returns the conditions of a key condition returned by
// ParseKeyCondition, in textual order, once it has checked what does not
// need the key schema. Amazon DynamoDB makes these checks before it looks at
// unused placeholders, Select and the table (measured by the ExtendDB suite,
// tests/test_query_key_condition_one_per_key.py).
//
// The conditions are checked one after the other: begins_with (then BETWEEN)
// has the attribute as its first operand, no operand is a function, no path
// is nested, one attribute is used, and no condition before is on the same
// attribute. An operator a key condition does not take (<>, IN, contains...,
// NOT, OR) is only refused when every condition passed. NOT and OR are not
// looked into.
//
// The refused operator is named, as on DynamoDB Local and as the Alternator
// suite requires for OR, NOT and attribute_exists. The ExtendDB suite expects
// the same message without it (test_request_stage_checks.py): both cannot
// pass, and the first is part of the reference tests.
func KeyLeaves(cond Condition) ([]KeyLeaf, error) {
	var w keyWalk
	if err := w.walk(cond); err != nil {
		return nil, err
	}
	if w.badOperator != "" {
		return nil, errorf(msgKeyBadOperator, w.badOperator)
	}
	return w.leaves, nil
}

type keyWalk struct {
	leaves      []KeyLeaf
	badOperator string // the first operator a key condition does not take
}

func (w *keyWalk) refuse(operator string) {
	if w.badOperator == "" {
		w.badOperator = operator
	}
}

func (w *keyWalk) walk(c Condition) error {
	switch c := c.(type) {
	case *AndCondition:
		if err := w.walk(c.Left); err != nil {
			return err
		}
		return w.walk(c.Right)
	case *OrCondition:
		w.refuse("OR")
		return nil
	case *NotCondition:
		w.refuse("NOT")
		return nil
	case *InCondition:
		w.refuse("IN")
	}
	ops := condOperands(c)
	if f, ok := c.(*FuncCondition); ok && f.Func == FuncBeginsWith {
		if _, value := f.Args[0].(*ValueOperand); value {
			return errorf(msgKeyFirstOperand, "begins_with")
		}
	}
	leaf := KeyLeaf{}
	paths := 0
	nested := false
	for _, o := range ops {
		switch o := o.(type) {
		case *FuncOperand:
			return errorf(msgKeyNestedOp)
		case *PathOperand:
			if paths == 0 {
				leaf.Name = o.Path[0].Name
			}
			paths++
			nested = nested || len(o.Path) > 1
		case *ValueOperand:
			leaf.Values = append(leaf.Values, o.Value)
		}
	}
	if nested {
		return errorf(msgKeyNestedAttr)
	}
	switch c := c.(type) {
	case *CompareCondition:
		if c.Op == CmpNE {
			w.refuse("<>")
		}
		leaf.Op = keyOp[c.Op]
		if !isPath(c.Left) {
			leaf.Op = flipOp[c.Op]
		}
	case *BetweenCondition:
		if !isPath(c.Value) {
			return errorf(msgKeyFirstOperand, "BETWEEN")
		}
		leaf.Op = KeyBetween
	case *FuncCondition:
		if c.Func == FuncBeginsWith {
			leaf.Op = KeyBeginsWith
		} else {
			w.refuse(c.Func.String())
		}
	}
	switch {
	case leaf.Op == 0: // refused
	case paths > 1:
		return errorf(msgKeyMultiNames)
	case paths == 0:
		return errorf(msgKeyNoKey)
	}
	for _, l := range w.leaves {
		if paths > 0 && l.Name == leaf.Name {
			return errorf(msgKeyDuplicate)
		}
	}
	w.leaves = append(w.leaves, leaf)
	return nil
}

const msgKeyUpdate = "One or more parameter values were invalid: Cannot update attribute %s. This attribute is part of the key"

// CheckKeyPaths returns the "Key attributes must be scalars" error when x (a Condition, a
// *Projection or an *Update) reads a key attribute of ks through a nested path (pk.x,
// pk[0]): the first such path of NestedKey. Like CheckKeyCondition, it runs after
// Env.CheckUnused (see doc.go for the order per operation).
func CheckKeyPaths(x any, ks types.KeySchema) error {
	k := NestedKey(x, func(name string) bool { return name == ks.PartitionKey || ks.HasSortKey() && name == ks.SortKey })
	if k != "" {
		return KeyPathError(k)
	}
	return nil
}

// KeyPathError is the error of a nested path into key attribute name.
func KeyPathError(name string) error { return errorf(msgKeyScalar, name) }

// NestedKey returns the first attribute, in textual order, that isKey accepts and x reads
// through a nested path, "" when there is none. x is a Condition, a *Projection or an
// *Update. Of an update it takes the target paths and the paths that are the whole right
// side of a SET; those inside a function or an arithmetic are NestedOperandKey's.
func NestedKey(x any, isKey func(string) bool) string {
	switch x := x.(type) {
	case Condition:
		k, _ := firstNestedKey(x, isKey)
		return k
	case *Projection:
		for _, p := range x.Paths {
			if k := nestedKey(p, isKey); k != "" {
				return k
			}
		}
	case *Update:
		for _, a := range x.Actions {
			if k := nestedKey(a.Path, isKey); k != "" {
				return k
			}
			if p, ok := a.Value.(*PathOperand); ok {
				if k := nestedKey(p.Path, isKey); k != "" {
					return k
				}
			}
		}
	}
	return ""
}

// NestedOperandKey is NestedKey for the paths inside the functions and arithmetics of the
// SET values of u.
func NestedOperandKey(u *Update, isKey func(string) bool) string {
	var visit func(o Operand) string
	visit = func(o Operand) string {
		var in []Operand
		switch o := o.(type) {
		case *PathOperand:
			return nestedKey(o.Path, isKey)
		case *FuncOperand:
			in = o.Args
		case *ArithOperand:
			in = []Operand{o.Left, o.Right}
		case *CondOperand:
			k, _ := firstNestedKey(o.Cond, isKey)
			return k
		}
		for _, x := range in {
			if k := visit(x); k != "" {
				return k
			}
		}
		return ""
	}
	for _, a := range u.Actions {
		if _, plain := a.Value.(*PathOperand); plain || a.Value == nil {
			continue
		}
		if k := visit(a.Value); k != "" {
			return k
		}
	}
	return ""
}

func nestedKey(p Path, isKey func(string) bool) string {
	if len(p) > 1 && isKey(p[0].Name) {
		return p[0].Name
	}
	return ""
}

// CheckUpdateKeys returns DynamoDB's error when an action of u writes or removes a key
// attribute of ks (or something inside it), the partition key being checked first.
func CheckUpdateKeys(u *Update, ks types.KeySchema) error {
	keys := []string{ks.PartitionKey}
	if ks.HasSortKey() {
		keys = append(keys, ks.SortKey)
	}
	for _, k := range keys {
		for _, a := range u.Actions {
			if a.Path[0].Name == k {
				return errorf(msgKeyUpdate, k)
			}
		}
	}
	return nil
}
