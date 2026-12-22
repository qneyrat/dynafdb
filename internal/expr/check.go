// Package expr: semantic validation of parse trees and conversion to the AST.
//
// The passes run in DynamoDB's order (observed on DynamoDB Local), so that an
// expression with several problems reports the same one:
//
//  1. empty expression, then size above 4096 UTF-16 code units;
//  2. syntax, except that redundant parentheses ("((x))") completed before the
//     syntax error win (see redundantFirstCondition);
//  3. redundant parentheses anywhere;
//  4. one walk in textual order (node before its children) checking function names,
//     where functions may appear, reserved words used as bare names and list indexes
//     that do not fit in a signed 32-bit integer;
//  5. UpdateExpression only: a clause used twice;
//  6. a walk resolving placeholders and checking arity, operand types, distinct
//     operands, path depth and IN list length. Conditions are walked left to right,
//     children before their node. Update actions are walked in reverse textual order:
//     first their target paths, each one resolved then checked against the paths
//     after it for overlaps and conflicts, then their values. Projections resolve
//     and check their paths in reverse order too;
//  7. more than 300 operators.

package expr

import (
	"bytes"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

var sprintf = fmt.Sprintf

type checker struct {
	et   ExprType
	src  string
	toks []token
	env  *Env
}

// prepare runs the checks shared by every expression type before parsing.
func prepare(et ExprType, src string) ([]token, error) {
	if src == "" {
		return nil, invalid(et, msgEmpty)
	}
	if n := utf16Len(src); n > maxExpressionSize {
		return nil, sizeError(et, n)
	}
	return lex(src), nil
}

func (c *checker) syntax(i int) error {
	return invalid(c.et, "%s", syntaxError(c.src, c.toks, i))
}

func (c *checker) fail(format string, args ...any) error {
	return invalid(c.et, format, args...)
}

// ParseCondition parses and validates a ConditionExpression.
func ParseCondition(src string, env *Env) (Condition, error) {
	return parseCondition(ConditionExpression, src, env)
}

// ParseFilter parses and validates a FilterExpression. The grammar is the
// ConditionExpression one; only the message prefix differs.
func ParseFilter(src string, env *Env) (Condition, error) {
	return parseCondition(FilterExpression, src, env)
}

// ParseKeyCondition parses a KeyConditionExpression and runs the checks it shares with
// conditions. The key-specific checks (CheckKeyCondition) come after the unused
// placeholder check in DynamoDB, so they are a separate step.
func ParseKeyCondition(src string, env *Env) (Condition, error) {
	return parseCondition(KeyConditionExpression, src, env)
}

func parseCondition(et ExprType, src string, env *Env) (Condition, error) {
	toks, err := prepare(et, src)
	if err != nil {
		return nil, err
	}
	c := &checker{et: et, src: src, toks: toks, env: env}
	tree, bad := parseConditionTree(toks)
	if bad >= 0 {
		if redundantFirstCondition(toks) {
			return nil, c.fail(msgRedundantParens)
		}
		return nil, c.syntax(bad)
	}
	if hasRedundantParens(tree) {
		return nil, c.fail(msgRedundantParens)
	}
	if err := c.forward(tree, posCondition); err != nil {
		return nil, err
	}
	cond, err := c.cond(tree)
	if err != nil {
		return nil, err
	}
	if n := countCondOps(cond, 0); n > maxOperators {
		return nil, c.fail(msgTooManyOps, maxOperators+1)
	}
	return cond, nil
}

// ParseUpdate parses and validates an UpdateExpression.
func ParseUpdate(src string, env *Env) (*Update, error) {
	toks, err := prepare(UpdateExpression, src)
	if err != nil {
		return nil, err
	}
	c := &checker{et: UpdateExpression, src: src, toks: toks, env: env}
	clauses, bad := parseUpdateTree(toks)
	if bad >= 0 {
		if redundantFirstUpdate(toks) {
			return nil, c.fail(msgRedundantParens)
		}
		return nil, c.syntax(bad)
	}
	for _, cl := range clauses {
		for _, a := range cl.actions {
			if a.value != nil && hasRedundantParens(a.value) {
				return nil, c.fail(msgRedundantParens)
			}
		}
	}
	for _, cl := range clauses {
		for _, a := range cl.actions {
			if err := c.forward(a.path, posOperand); err != nil {
				return nil, err
			}
			if cl.kind == tSet {
				if err := c.forward(a.value, posSetValue); err != nil {
					return nil, err
				}
			}
		}
	}
	seen := map[tokKind]bool{}
	for _, cl := range clauses {
		if seen[cl.kind] {
			return nil, c.fail(msgDupSection, strings.ToUpper(c.toks[cl.tok].text))
		}
		seen[cl.kind] = true
	}

	type flat struct {
		kind  tokKind
		a     paction
		path  Path
		value Operand
	}
	var acts []flat
	for _, cl := range clauses {
		for _, a := range cl.actions {
			acts = append(acts, flat{kind: cl.kind, a: a})
		}
	}
	// Each target path is resolved then inserted into the overlap tree, in reverse
	// textual order: "SET #undefined = :v, x = :v, x = :w" reports the overlap.
	var tree pathTree
	for i := len(acts) - 1; i >= 0; i-- {
		p, err := c.path(acts[i].a.path)
		if err != nil {
			return nil, err
		}
		if msg, ok := tree.insert(p); !ok {
			return nil, c.fail("%s", msg)
		}
		acts[i].path = p
	}
	for i := len(acts) - 1; i >= 0; i-- {
		a := &acts[i]
		switch a.kind {
		case tSet:
			v, err := c.setValue(a.a.value)
			if err != nil {
				return nil, err
			}
			a.value = v
		case tAdd, tDelete:
			v, err := c.value(a.a.value)
			if err != nil {
				return nil, err
			}
			name, allowed := "ADD", addKinds
			if a.kind == tDelete {
				name, allowed = "DELETE", deleteKinds
			}
			if !allowed[v.Value.Kind] {
				return nil, c.fail(msgAddDeleteType, name, longTypeName(v.Value.Kind), name)
			}
			a.value = v
		}
	}
	u := &Update{}
	ops := 0
	for _, a := range acts {
		ua := UpdateAction{Path: a.path, Value: a.value}
		switch a.kind {
		case tSet:
			ua.Kind = ActionSet
			ops = countOperandOps(a.value, ops)
		case tRemove:
			ua.Kind = ActionRemove
		case tAdd:
			ua.Kind = ActionAdd
		case tDelete:
			ua.Kind = ActionDelete
		}
		u.Actions = append(u.Actions, ua)
	}
	if ops > maxOperators {
		return nil, c.fail(msgTooManyOps, maxOperators+1)
	}
	return u, nil
}

var addKinds = map[types.Kind]bool{types.KindN: true, types.KindSS: true, types.KindNS: true, types.KindBS: true}
var deleteKinds = map[types.Kind]bool{types.KindSS: true, types.KindNS: true, types.KindBS: true}

// ParseProjection parses and validates a ProjectionExpression.
func ParseProjection(src string, env *Env) (*Projection, error) {
	toks, err := prepare(ProjectionExpression, src)
	if err != nil {
		return nil, err
	}
	c := &checker{et: ProjectionExpression, src: src, toks: toks, env: env}
	tree, bad := parseProjectionTree(toks)
	if bad >= 0 {
		return nil, c.syntax(bad)
	}
	for _, n := range tree {
		if err := c.forward(n, posOperand); err != nil {
			return nil, err
		}
	}
	paths := make([]Path, len(tree))
	var pt pathTree
	for i := len(tree) - 1; i >= 0; i-- {
		p, err := c.path(tree[i])
		if err != nil {
			return nil, err
		}
		if msg, ok := pt.insert(p); !ok {
			return nil, c.fail("%s", msg)
		}
		paths[i] = p
	}
	return &Projection{Paths: paths}, nil
}

func hasRedundantParens(n *pnode) bool {
	if n == nil {
		return false
	}
	if n.kind == pParen && n.kids[0].kind == pParen {
		return true
	}
	for _, k := range n.kids {
		if hasRedundantParens(k) {
			return true
		}
	}
	return false
}

// position is where a node sits, for the function placement rules.
type position uint8

const (
	posCondition position = iota + 1 // boolean position of a condition
	posOperand                       // operand of a condition, or function argument
	posSetValue                      // right-hand side of SET (or inside its parentheses)
	posArith                         // operand of + or - in SET
)

var conditionFuncs = map[Func]bool{
	FuncAttributeExists: true, FuncAttributeNotExists: true, FuncAttributeType: true,
	FuncBeginsWith: true, FuncContains: true,
}

// forward is pass 4: function names and placement, and reserved words, in textual
// order with each node checked before its children.
func (c *checker) forward(n *pnode, pos position) error {
	switch n.kind {
	case pPath:
		for _, i := range n.elems {
			t := c.toks[i]
			switch t.kind {
			case tIdent:
				if _, ok := reservedWords[strings.ToUpper(t.text)]; ok {
					return c.fail(msgReserved, t.text)
				}
			case tIndex:
				// Checked here, before path depth and placeholders: "a.b...[2147483648]"
				// with 33 elements reports the index.
				if _, err := strconv.ParseInt(t.text, 10, 32); err != nil {
					return c.fail(msgIndexRange, t.text)
				}
			}
		}
		return nil
	case pValue:
		return nil
	case pCall:
		name := c.toks[n.tok].text
		f, ok := funcByName[name]
		if !ok {
			return c.fail(msgInvalidFunc, name)
		}
		if c.et.isCondition() {
			switch {
			case f == FuncIfNotExists || f == FuncListAppend:
				return c.fail(msgFuncInCondition, name)
			case pos == posCondition && f == FuncSize, pos != posCondition && conditionFuncs[f]:
				return c.fail(msgFuncMisused, name)
			}
		} else {
			switch {
			case conditionFuncs[f] || f == FuncSize:
				return c.fail(msgFuncInUpdate, name)
			case pos != posSetValue && f == FuncListAppend:
				// list_append only stands alone on the right of '=': not under + or -,
				// nor as an argument of another function.
				return c.fail(msgFuncMisused, name)
			}
		}
		for _, k := range n.kids {
			if err := c.forward(k, posOperand); err != nil {
				return err
			}
		}
		return nil
	case pParen:
		return c.forward(n.kids[0], pos)
	case pArith:
		for _, k := range n.kids {
			if err := c.forward(k, posArith); err != nil {
				return err
			}
		}
		return nil
	case pAnd, pOr, pNot:
		for _, k := range n.kids {
			if err := c.forward(k, posCondition); err != nil {
				return err
			}
		}
		return nil
	default: // pCompare, pBetween, pIn
		for _, k := range n.kids {
			if err := c.forward(k, posOperand); err != nil {
				return err
			}
		}
		return nil
	}
}

// path resolves a path node: depth first, then placeholders (forward has already
// checked the indexes).
func (c *checker) path(n *pnode) (Path, error) {
	if len(n.elems) > maxPathDepth {
		return nil, c.fail(msgDepth, len(n.elems))
	}
	p := make(Path, 0, len(n.elems))
	for _, i := range n.elems {
		t := c.toks[i]
		switch t.kind {
		case tIdent:
			p = append(p, PathElement{Name: t.text})
		case tName, tValue: // a :value after '.' is looked up as a name, like DynamoDB does
			name, ok := c.env.Names[t.text]
			if !ok {
				return nil, c.fail(msgNameUndefined, t.text)
			}
			c.env.Used.useName(t.text)
			p = append(p, PathElement{Name: name})
		case tIndex:
			idx, _ := strconv.ParseInt(t.text, 10, 32) // range checked by forward
			p = append(p, PathElement{Index: int(idx), IsIndex: true})
		}
	}
	return p, nil
}

func (c *checker) value(n *pnode) (*ValueOperand, error) {
	name := c.toks[n.tok].text
	v, ok := c.env.Values[name]
	if !ok {
		return nil, c.fail(msgValueUndefined, name)
	}
	c.env.Used.useValue(name)
	return &ValueOperand{Placeholder: name, Value: v}, nil
}

func unparen(n *pnode) *pnode {
	for n.kind == pParen {
		n = n.kids[0]
	}
	return n
}

// cond is pass 6 for conditions.
func (c *checker) cond(n *pnode) (Condition, error) {
	n = unparen(n)
	switch n.kind {
	case pAnd, pOr:
		l, err := c.cond(n.kids[0])
		if err != nil {
			return nil, err
		}
		r, err := c.cond(n.kids[1])
		if err != nil {
			return nil, err
		}
		if n.kind == pAnd {
			return &AndCondition{Left: l, Right: r}, nil
		}
		return &OrCondition{Left: l, Right: r}, nil
	case pNot:
		x, err := c.cond(n.kids[0])
		if err != nil {
			return nil, err
		}
		return &NotCondition{Cond: x}, nil
	case pCompare:
		ops, err := c.operands(n.kids)
		if err != nil {
			return nil, err
		}
		op := compareOps[n.op]
		if err := c.distinct(op.String(), ops); err != nil {
			return nil, err
		}
		if op != CmpEQ && op != CmpNE {
			for _, o := range ops {
				if err := c.scalarOperand(op.String(), o); err != nil {
					return nil, err
				}
			}
		}
		return &CompareCondition{Op: op, Left: ops[0], Right: ops[1]}, nil
	case pBetween:
		ops, err := c.operands(n.kids)
		if err != nil {
			return nil, err
		}
		// The operand types before the repeated first operand (DynamoDB
		// Local; ExtendDB suite, tests/test_condition_distinct_operand.py:
		// "a BETWEEN a AND :t" with a BOOL :t is a type error).
		for _, o := range ops {
			if err := c.scalarOperand("BETWEEN", o); err != nil {
				return nil, err
			}
		}
		if err := c.distinct("BETWEEN", ops); err != nil {
			return nil, err
		}
		lo, lok := ops[1].(*ValueOperand)
		hi, hok := ops[2].(*ValueOperand)
		if lok && hok {
			if lo.Value.Kind != hi.Value.Kind {
				return nil, c.fail(msgBetweenTypes, formatJavaAV(lo.Value), formatJavaAV(hi.Value))
			}
			if compareScalars(lo.Value, hi.Value) > 0 {
				return nil, c.fail(msgBetweenOrder, formatJavaAV(lo.Value), formatJavaAV(hi.Value))
			}
		}
		return &BetweenCondition{Value: ops[0], Low: ops[1], High: ops[2]}, nil
	case pIn:
		ops, err := c.operands(n.kids)
		if err != nil {
			return nil, err
		}
		if err := c.distinct("IN", ops); err != nil {
			return nil, err
		}
		if len(ops)-1 > maxInOperands {
			return nil, c.fail(msgInTooMany, len(ops)-1)
		}
		return &InCondition{Value: ops[0], List: ops[1:]}, nil
	case pCall:
		f, args, err := c.call(n)
		if err != nil {
			return nil, err
		}
		return &FuncCondition{Func: f, Args: args}, nil
	}
	return nil, fmt.Errorf("expr: unexpected condition node %d", n.kind)
}

var compareOps = map[tokKind]CompareOp{
	tEq: CmpEQ, tNe: CmpNE, tLt: CmpLT, tLe: CmpLE, tGt: CmpGT, tGe: CmpGE,
}

func (c *checker) operands(ns []*pnode) ([]Operand, error) {
	out := make([]Operand, len(ns))
	for i, n := range ns {
		o, err := c.operand(n)
		if err != nil {
			return nil, err
		}
		out[i] = o
	}
	return out, nil
}

// operand is pass 6 for an operand (conditions and SET values alike).
func (c *checker) operand(n *pnode) (Operand, error) {
	n = unparen(n)
	switch n.kind {
	case pPath:
		p, err := c.path(n)
		if err != nil {
			return nil, err
		}
		return &PathOperand{Path: p}, nil
	case pValue:
		return c.value(n)
	case pCall:
		f, args, err := c.call(n)
		if err != nil {
			return nil, err
		}
		return &FuncOperand{Func: f, Args: args}, nil
	}
	return nil, fmt.Errorf("expr: unexpected operand node %d", n.kind)
}

// setValue is pass 6 for the right-hand side of a SET action.
func (c *checker) setValue(n *pnode) (Operand, error) {
	n = unparen(n)
	if n.kind != pArith {
		return c.operand(n)
	}
	ops, err := c.operands(n.kids)
	if err != nil {
		return nil, err
	}
	op := ArithAdd
	if n.op == tMinus {
		op = ArithSub
	}
	for _, o := range ops {
		if v, ok := o.(*ValueOperand); ok && v.Value.Kind != types.KindN {
			return nil, c.fail(msgOperandType, op.String(), v.Value.Kind.String())
		}
	}
	return &ArithOperand{Op: op, Left: ops[0], Right: ops[1]}, nil
}

var arity = map[Func]int{
	FuncAttributeExists: 1, FuncAttributeNotExists: 1, FuncAttributeType: 2,
	FuncBeginsWith: 2, FuncContains: 2, FuncSize: 1, FuncIfNotExists: 2, FuncListAppend: 2,
}

var validTypeNames = map[string]bool{
	"S": true, "N": true, "B": true, "SS": true, "NS": true, "BS": true,
	"BOOL": true, "NULL": true, "L": true, "M": true,
}

// operandType is the static type of an operand when known: the value's type, N for
// size(), "" otherwise.
func operandType(o Operand) string {
	switch o := o.(type) {
	case *ValueOperand:
		return o.Value.Kind.String()
	case *FuncOperand:
		if o.Func == FuncSize {
			return "N"
		}
	}
	return ""
}

// call validates a function call (name and placement were checked by forward).
func (c *checker) call(n *pnode) (Func, []Operand, error) {
	name := c.toks[n.tok].text
	f := funcByName[name]
	args, err := c.operands(n.kids)
	if err != nil {
		return 0, nil, err
	}
	if len(args) != arity[f] {
		return 0, nil, c.fail(msgArity, name, len(args))
	}
	switch f {
	case FuncAttributeExists, FuncAttributeNotExists, FuncIfNotExists:
		if _, ok := args[0].(*PathOperand); !ok {
			return 0, nil, c.fail(msgNeedsPath, name)
		}
		if f == FuncIfNotExists {
			if err := c.distinct(name, args); err != nil {
				return 0, nil, err
			}
		}
	case FuncAttributeType:
		// attribute_type(a, a) is reported as a repeated operand (DynamoDB Local,
		// testdata/eval.json) before the type of the second operand.
		if err := c.distinct(name, args); err != nil {
			return 0, nil, err
		}
		switch t := operandType(args[1]); {
		case t == "" && isPath(args[1]):
			return 0, nil, c.fail(msgOperandType, name, attributeTypePathType)
		case t != "" && t != "S":
			return 0, nil, c.fail(msgOperandType, name, t)
		}
		if v, ok := args[1].(*ValueOperand); ok && !validTypeNames[v.Value.S] {
			return 0, nil, c.fail(msgBadTypeName, v.Value.S)
		}
	case FuncBeginsWith:
		if err := c.distinct(name, args); err != nil {
			return 0, nil, err
		}
		for _, a := range args {
			if t := operandType(a); t != "" && t != "S" && t != "B" {
				return 0, nil, c.fail(msgOperandType, name, t)
			}
		}
	case FuncContains:
		if err := c.distinct(name, args); err != nil {
			return 0, nil, err
		}
	case FuncSize:
		switch t := operandType(args[0]); t {
		case "N", "BOOL", "NULL":
			return 0, nil, c.fail(msgOperandType, name, t)
		}
	case FuncListAppend:
		for _, a := range args {
			if t := operandType(a); t != "" && t != "L" {
				return 0, nil, c.fail(msgOperandType, name, t)
			}
		}
	}
	return f, args, nil
}

func isPath(o Operand) bool {
	_, ok := o.(*PathOperand)
	return ok
}

// distinct rejects a path first operand repeated among the other operands.
func (c *checker) distinct(op string, ops []Operand) error {
	first, ok := ops[0].(*PathOperand)
	if !ok {
		return nil
	}
	for _, o := range ops[1:] {
		if p, ok := o.(*PathOperand); ok && pathEqual(p.Path, first.Path) {
			return c.fail(msgDistinct, op, formatPathList(first.Path))
		}
	}
	return nil
}

func pathEqual(a, b Path) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// scalarOperand rejects a constant that is not S, N or B for an ordering operator.
func (c *checker) scalarOperand(op string, o Operand) error {
	switch t := operandType(o); t {
	case "", "S", "N", "B":
		return nil
	default:
		return c.fail(msgOperandType, op, t)
	}
}

// compareScalars orders two values of the same scalar type like DynamoDB: numbers
// numerically, strings and binaries bytewise.
func compareScalars(a, b types.AV) int {
	switch a.Kind {
	case types.KindN:
		return compareNumbers(a.N, b.N)
	case types.KindS:
		return strings.Compare(a.S, b.S)
	case types.KindB:
		return bytes.Compare(a.B, b.B)
	}
	return 0
}

// compareNumbers compares two DynamoDB number strings exactly enough for 38-digit
// decimals with exponents up to +-130. Unparsable input compares as equal.
func compareNumbers(a, b string) int {
	x, _, errA := big.ParseFloat(a, 10, 512, big.ToNearestEven)
	y, _, errB := big.ParseFloat(b, 10, 512, big.ToNearestEven)
	if errA != nil || errB != nil {
		return 0
	}
	return x.Cmp(y)
}

// countCondOps adds the operators of a condition to n: logical operators,
// comparisons, BETWEEN, IN and functions.
func countCondOps(cond Condition, n int) int {
	switch x := cond.(type) {
	case *AndCondition:
		return countCondOps(x.Right, countCondOps(x.Left, n+1))
	case *OrCondition:
		return countCondOps(x.Right, countCondOps(x.Left, n+1))
	case *NotCondition:
		return countCondOps(x.Cond, n+1)
	case *CompareCondition:
		return countOperandOps(x.Right, countOperandOps(x.Left, n+1))
	case *BetweenCondition:
		n++
		for _, o := range []Operand{x.Value, x.Low, x.High} {
			n = countOperandOps(o, n)
		}
		return n
	case *InCondition:
		n = countOperandOps(x.Value, n+1)
		for _, o := range x.List {
			n = countOperandOps(o, n)
		}
		return n
	case *FuncCondition:
		n++
		for _, o := range x.Args {
			n = countOperandOps(o, n)
		}
		return n
	}
	return n
}

// countOperandOps adds the operators inside an operand (functions, + and -) to n.
func countOperandOps(o Operand, n int) int {
	switch x := o.(type) {
	case *FuncOperand:
		n++
		for _, a := range x.Args {
			n = countOperandOps(a, n)
		}
	case *ArithOperand:
		n = countOperandOps(x.Right, countOperandOps(x.Left, n+1))
	}
	return n
}
