// Package expr: key-schema validation of a KeyConditionExpression.

package expr

import "github.com/qneyrat/dynafdb/internal/types"

const (
	msgKeyScalar       = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: %s"
	msgKeyBadOperator  = "Invalid operator used in KeyConditionExpression: %s"
	msgKeyNestedOp     = "KeyConditionExpressions cannot contain nested operations"
	msgKeyNestedAttr   = "KeyConditionExpressions cannot have conditions on nested attributes"
	msgKeyFirstOperand = "Invalid condition in KeyConditionExpression: %s operator must have the key attribute as its first operand"
	msgKeyMultiNames   = "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition"
	msgKeyNoKey        = "Invalid condition in KeyConditionExpression: No key attribute specified"
	msgKeyDuplicate    = "KeyConditionExpressions must only contain one condition per key"
	msgKeyLength       = "Conditions can be of length 1 or 2 only"
	msgKeyMissed       = "Query condition missed key schema element"
	msgKeyNotSupported = "Query key condition not supported"
	msgKeyTypeMismatch = "One or more parameter values were invalid: Condition parameter type does not match schema type"
)

type keyLeaf struct {
	name   string
	op     KeyOp
	values []types.AV
}

// CheckKeyCondition validates a condition returned by ParseKeyCondition against the
// key schema of the queried table or index, and returns its normalized form. Call it
// after Env.CheckUnused, which DynamoDB runs first. The messages are not prefixed by
// "Invalid KeyConditionExpression".
func CheckKeyCondition(cond Condition, ks types.KeySchema) (*KeyCondition, error) {
	// Key attributes used with a nested path, anywhere in the expression.
	if err := CheckKeyPaths(cond, ks); err != nil {
		return nil, err
	}
	byName := map[string]keyLeaf{}
	if err := walkKey(cond, byName); err != nil {
		return nil, err
	}
	// DynamoDB Local's order (probed 2026-12-21): the count, two conditions
	// on a schema without sort key, the partition key's presence, value
	// type and operator, then the sort key's presence.
	if len(byName) > 2 {
		return nil, errorf(msgKeyLength)
	}
	if len(byName) == 2 && !ks.HasSortKey() {
		return nil, errorf(msgKeyNotSupported)
	}
	pk, ok := byName[ks.PartitionKey]
	if !ok {
		return nil, errorf(msgKeyMissed)
	}
	for _, v := range pk.values {
		if v.Kind != ks.PartitionKind {
			return nil, errorf(msgKeyTypeMismatch)
		}
	}
	if pk.op != KeyEQ {
		return nil, errorf(msgKeyNotSupported)
	}
	if len(byName) == 2 {
		if _, ok := byName[ks.SortKey]; !ok {
			return nil, errorf(msgKeyMissed)
		}
	}
	out := &KeyCondition{PartitionKey: pk.name, PartitionValue: pk.values[0]}
	if sk, ok := byName[ks.SortKey]; ok && ks.HasSortKey() {
		for _, v := range sk.values {
			if v.Kind != ks.SortKind {
				return nil, errorf(msgKeyTypeMismatch)
			}
		}
		out.Sort = &SortKeyCondition{Name: sk.name, Op: sk.op, Values: sk.values}
	}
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

// walkKey checks operators and leaf conditions in textual order and collects the
// leaves by attribute name, rejecting a second condition on the same attribute.
func walkKey(c Condition, leaves map[string]keyLeaf) error {
	switch c := c.(type) {
	case *AndCondition:
		if err := walkKey(c.Left, leaves); err != nil {
			return err
		}
		return walkKey(c.Right, leaves)
	case *OrCondition:
		return errorf(msgKeyBadOperator, "OR")
	case *NotCondition:
		return errorf(msgKeyBadOperator, "NOT")
	case *InCondition:
		return errorf(msgKeyBadOperator, "IN")
	case *CompareCondition:
		if c.Op == CmpNE {
			return errorf(msgKeyBadOperator, "<>")
		}
	case *FuncCondition:
		if c.Func != FuncBeginsWith {
			return errorf(msgKeyBadOperator, c.Func.String())
		}
	}
	ops := condOperands(c)
	for _, o := range ops {
		if _, ok := o.(*FuncOperand); ok {
			return errorf(msgKeyNestedOp)
		}
	}
	for _, o := range ops {
		if p, ok := o.(*PathOperand); ok && len(p.Path) > 1 {
			return errorf(msgKeyNestedAttr)
		}
	}
	switch c := c.(type) {
	case *BetweenCondition:
		if !isPath(c.Value) {
			return errorf(msgKeyFirstOperand, "BETWEEN")
		}
	case *FuncCondition:
		if !isPath(c.Args[0]) {
			return errorf(msgKeyFirstOperand, "begins_with")
		}
	}
	var name string
	var values []types.AV
	paths := 0
	for _, o := range ops {
		switch o := o.(type) {
		case *PathOperand:
			paths++
			name = o.Path[0].Name
		case *ValueOperand:
			values = append(values, o.Value)
		}
	}
	if paths > 1 {
		return errorf(msgKeyMultiNames)
	}
	if paths == 0 {
		return errorf(msgKeyNoKey)
	}
	leaf := keyLeaf{name: name, values: values}
	switch c := c.(type) {
	case *CompareCondition:
		if isPath(c.Left) {
			leaf.op = keyOp[c.Op]
		} else {
			leaf.op = flipOp[c.Op]
		}
	case *BetweenCondition:
		leaf.op = KeyBetween
	case *FuncCondition:
		leaf.op = KeyBeginsWith
	}
	if _, dup := leaves[name]; dup {
		return errorf(msgKeyDuplicate)
	}
	leaves[name] = leaf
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
