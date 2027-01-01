package partiql

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Error is a ValidationException with DynamoDB Local's message.
type Error struct{ Message string }

func (e *Error) Error() string { return e.Message }

func errf(format string, args ...any) *Error {
	if len(args) == 0 {
		return &Error{Message: format}
	}
	return &Error{Message: fmt.Sprintf(format, args...)}
}

// Messages of statements (DynamoDB Local).
const (
	MsgAliasing        = "Aliasing is not supported"
	MsgTableNameRule   = "Table name should be within the length [3, 255] and only contain 'a-z', 'A-Z', '0-9', '-', '_', '.'."
	MsgExistsOutside   = "EXISTS can only be used in ExecuteTransaction write requests."
	MsgWhereBoolean    = "WHERE clause must contain an expression that resolves to a boolean"
	MsgInOperands      = "IN operator must have a left hand argument of type Variable Reference and right hand argument of type Seq with at least one member"
	MsgIsLeft          = "The left hand side argument to IS must be a Variable Reference, Literal, or Path"
	MsgFromComponents  = "A path may contain at most 2 components in the FROM clause"
	MsgInsertPath      = "FROM clause may only contain a single table name in data manipulation statements" // ExtendDB suite
	MsgFromList        = "Invalid list expression in source."
	MsgSelectValue     = "Select projection doesn't support value or pivot keywords"
	MsgHierarchy       = "Changing item's hierarchy while reading isn't supported"
	MsgInsertFormat    = "Unsupported format in item expression. Please use struct format {...} to express item values for insert statement."
	MsgTooManyOps      = "The expression contains too many operators; operator count: 301"
	MsgNotOnIndex      = "This operation is not supported on an index"
	MsgAndOrArgs       = "The arguments to AND/OR must be Expressions"
	MsgNotArg          = "The argument to NOT must be a Type or Expression"
	MsgIsInUpdate      = "IS operator is not supported in update expressions"
	msgOperandType     = "Incorrect operand type for operator or function; operator or function: %s, operand type: %s"
	msgArity           = "Incorrect number of operands for operator or function; operator or function: %s, number of operands: %d"
	msgNeedsPath       = "Operator or function requires a document path; operator or function: %s"
	msgDistinct        = "The first operand must be distinct from the remaining operands for this operator or function; operator: %s, first operand: %s"
	msgInTooMany       = "The IN operator is provided with too many operands; number of operands: %d"
	msgBetweenTypes    = "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: %s, upper bound operand: %s"
	msgBetweenOrder    = "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: %s, upper bound operand: %s"
	msgBadTypeName     = "Invalid attribute type name found; type: %s, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
	msgFuncInUpdate    = "The function is not allowed in an update expression; function: %s"
	msgUnrecognized    = "Unrecognized function: %s"
	msgCondOperator    = "Unsupported operator in Condition Expression. Operator: %s"
	msgUpdateOperator  = "Unsupported operator in Update Expression. Operator: %s"
	msgPathComponent   = "Unexpected path component at %s"
	msgDepth           = "The document path has too many nesting levels; nesting levels: %d"
	msgIndexRange      = "List index is not within the allowable range; index: [%s]"
	attributeTypePathT = "{DOUBLESET,DECIMALSET,BS,N,HDS,M,DECIMAL,B,INT,NULL,SS,DOUBLE,DICT,L,S,FLOAT,NS,FS,HD,INTSET,BOOL}"
)

// Plan is a statement checked without its table: what it reads or writes,
// with its WHERE condition and SET actions as expression trees.
type Plan struct {
	Kind      StmtKind
	Statement *Statement
	Table     string
	Index     string
	HasIndex  bool
	// Cond is the WHERE condition (nil without WHERE).
	Cond expr.Condition
	// Projection lists the SELECT paths (nil for SELECT *).
	Projection []Proj
	// OrderBy lists the ORDER BY attributes.
	OrderBy []Order
	// Item is the INSERT item.
	Item types.Item
	// Update is the UPDATE actions.
	Update *expr.Update
	// Returning is the RETURNING mode ("" when absent).
	Returning string
	// ReturningErr is the refusal of the RETURNING clause of a DELETE in a
	// transaction, which finds the table first (ExtendDB suite).
	ReturningErr error
	// ListErr refuses a call in the SELECT list, which comes after the
	// refusal of an index of several HASH or RANGE attributes.
	ListErr error
	// Folded marks the conditions of Cond made from a comparison with a
	// boolean literal ("pk.x = 'a' = false").
	Folded map[expr.Condition]Fold
}

// Fold is how a comparison of a condition with a boolean literal was read:
// as the condition, or as its negation (a NOT).
type Fold struct {
	Literal bool
	Negated bool
	// Written is every comparison made in turn, "= true" or "<> false".
	Written string
}

// Proj is one projected path and the name of the attribute that holds it in
// the result: a path keys on its last name and the list indexes after it.
type Proj struct {
	Path expr.Path
	Key  string
}

// Order is one ORDER BY term.
type Order struct {
	Name string
	Desc bool
	Node *Node
}

// Options of Analyze.
type Options struct {
	// Transaction is true for a member of ExecuteTransaction: EXISTS is
	// allowed.
	Transaction bool
}

type analyzer struct {
	st     *Statement
	params []types.AV
	// boolOps counts the conditions compared with a boolean literal, which
	// count as operators.
	boolOps int
	// setOps counts the operators of the SET values (second walk).
	setOps int
	// folded holds the conditions made from a comparison with a boolean
	// literal.
	folded map[expr.Condition]Fold
}

func (a *analyzer) param(n *Node) (types.AV, error) {
	if n.Index >= len(a.params) {
		return types.AV{}, errf(MsgParameters)
	}
	return a.params[n.Index], nil
}

// bareKinds names the bare expressions the service refuses as an operation
// (a name is "Id", a literal "Lit" and an IS test "IsType": ExtendDB suite,
// measured on Amazon DynamoDB; DynamoDB Local says "VariableReference",
// the EXISTS refusal and "Typed").
func bareKind(n *Node) string {
	if n.Parens > 0 {
		return ""
	}
	switch n.Kind {
	case KIdent:
		return "Id"
	case KLit:
		return "Lit"
	case KIs:
		if !n.Not {
			return "IsType"
		}
	case KPath:
		return "Path"
	case KStruct:
		return "Struct"
	case KList:
		return "List"
	case KBag:
		return "Bag"
	case KParam:
		return "Parameter"
	}
	return ""
}

// Analyze checks a parsed statement and its parameters in DynamoDB Local's
// order, without its table, and returns its plan.
func Analyze(st *Statement, params []types.AV, o Options) (*Plan, error) {
	a := &analyzer{st: st, params: params, folded: map[expr.Condition]Fold{}}
	p := &Plan{Kind: st.Kind, Statement: st, Returning: st.Returning, Folded: a.folded}
	switch st.Kind {
	case StmtOther:
		if st.Value != nil {
			if k := bareKind(st.Value); k != "" {
				return nil, errf("Unsupported operation: %s", k)
			}
			return nil, errf(MsgExistsOutside)
		}
		if st.Other == "InsertMany" {
			return nil, errf(MsgInsertMany)
		}
		return nil, errf("Unsupported operation: %s", st.Other)
	case StmtExists:
		if !o.Transaction {
			return nil, errf(MsgExistsOutside)
		}
	}
	tg := st.Target
	if st.Select != nil {
		tg = st.Select.From
	}
	if st.Kind == StmtInsert && !tg.Alias && (tg.HasIndex || tg.Node != nil && tg.Node.Kind == KPath) {
		return nil, errf("%s at %s", MsgInsertPath, tg.Node.Pos)
	}
	if err := checkTarget(tg); err != nil {
		if st.Kind == StmtInsert && tg.Bad == "" && tg.Table == "" {
			return nil, errf(MsgTableNameRule)
		}
		return nil, err
	}
	p.Table, p.Index, p.HasIndex = tg.Table, tg.Index, tg.HasIndex
	if tg.HasIndex && st.Kind != StmtSelect && st.Kind != StmtExists {
		return nil, errf(MsgNotOnIndex)
	}
	if st.Kind == StmtDelete && st.Returning != "" && st.Returning != "ALL OLD" {
		p.ReturningErr = errf("Invalid returning clause: RETURNING %s *. Only RETURNING ALL OLD * is allowed in DELETE statements.", st.Returning)
		if !o.Transaction {
			return nil, p.ReturningErr
		}
	}
	where := st.Where
	if st.Select != nil {
		where = st.Select.Where
		if st.Kind == StmtSelect {
			if err := a.selectHead(st.Select, p); err != nil {
				return nil, err
			}
		}
	}
	if where != nil {
		c, err := a.cond(where)
		if err == nil {
			err = (&checker{ops: a.boolOps}).cond(c)
		}
		if err != nil {
			if p.ListErr != nil {
				return nil, p.ListErr
			}
			return nil, err
		}
		p.Cond = c
	}
	switch st.Kind {
	case StmtInsert:
		if st.Value.Kind != KStruct {
			return nil, errf("%s at %s", MsgInsertFormat, st.Value.Pos)
		}
		it, err := (valueCtx{a: a}).item(st.Value)
		if err != nil {
			return nil, err
		}
		p.Item = it
	case StmtUpdate:
		u, err := a.update(st.Clauses)
		if err != nil {
			return nil, err
		}
		p.Update = u
	}
	if len(params) != st.Params {
		if p.ListErr != nil {
			return nil, p.ListErr
		}
		if len(p.OrderBy) > 0 && p.OrderBy[0].Name == "" {
			return nil, errf("%s at %s", MsgOrderByPath, p.OrderBy[0].Node.Pos)
		}
		return nil, errf(MsgParameters)
	}
	return p, nil
}

// checkTarget checks the table (and index) a statement names.
func checkTarget(tg *Target) error {
	if tg.Alias {
		return errf(MsgAliasing)
	}
	if tg.Bad != "" {
		n := tg.Node
		switch n.Kind {
		case KLit, KMissing:
			return errf("Unexpected from source")
		}
		if n.Kind == KPath {
			for _, s := range n.Steps {
				if s.Bracket == nil && !s.Wildcard && s.Name == "" {
					return errf(MsgEmptyPathName)
				}
			}
			for _, s := range n.Steps {
				if s.Bracket != nil || s.Wildcard {
					return errf(MsgFromList)
				}
			}
			return errf(MsgFromComponents)
		}
		return errf(MsgTableNameRule)
	}
	if tg.Table == "" || (tg.HasIndex && tg.Index == "") {
		return errf(MsgEmptyPathName)
	}
	if !validTableName(tg.Table) || (tg.HasIndex && !validTableName(tg.Index)) {
		return errf(MsgTableNameRule)
	}
	return nil
}

func validTableName(s string) bool {
	if len(s) < 3 || len(s) > 255 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

// selectHead checks the SELECT list and the refused clauses.
func (a *analyzer) selectHead(s *Select, p *Plan) error {
	if s.Quantifier != "" {
		return errf("Unsupported token in expression: %s", s.Quantifier)
	}
	if s.ItemAlias != nil {
		return errf(MsgAliasing)
	}
	if s.Value {
		return errf(MsgSelectValue)
	}
	if s.Clause != "" {
		if s.Clause == "LIMIT" {
			return errf("Unsupported clause: LIMIT at %s", s.ClausePos)
		}
		return errf("Unsupported clause: %s", s.Clause)
	}
	if !s.Star {
		seen := map[string]bool{}
		var paths []expr.Path
		for _, it := range s.Items {
			if it.Kind == KPath {
				for _, st := range it.Steps {
					if st.Wildcard {
						return errf(MsgHierarchy)
					}
				}
			}
			if it.Kind != KIdent && it.Kind != KPath {
				pos := it.Pos
				if it.Kind == KBinary {
					pos = it.Kids[0].Pos
				}
				err := errf(msgPathComponent, pos)
				if it.Kind == KCall {
					p.ListErr = err
					return nil
				}
				return err
			}
			path, err := a.path(it)
			if err != nil {
				return err
			}
			key := projKey(path)
			if seen[key] {
				return errf("Duplicate identifiers in select clause: %s", key)
			}
			seen[key] = true
			paths = append(paths, path)
			p.Projection = append(p.Projection, Proj{Path: path, Key: key})
		}
		// The service inserts the projected paths in written order.
		rev := make([]expr.Path, len(paths))
		for i, p := range paths {
			rev[len(paths)-1-i] = p
		}
		if err := expr.CheckPathOverlap(rev); err != nil {
			return errf("%s", err.Error())
		}
	}
	for _, t := range s.OrderBy {
		o := Order{Desc: t.Desc, Node: t.Path}
		if t.Path.Kind == KIdent {
			o.Name = t.Path.Name
		}
		p.OrderBy = append(p.OrderBy, o)
	}
	return nil
}

// projKey is the result attribute of a projected path: its last name
// followed by the list indexes after it.
func projKey(p expr.Path) string {
	i := len(p) - 1
	for i > 0 && p[i].IsIndex {
		i--
	}
	var b strings.Builder
	b.WriteString(p[i].Name)
	for _, e := range p[i+1:] {
		b.WriteString("[" + strconv.Itoa(e.Index) + "]")
	}
	return b.String()
}

// path converts an identifier or a path to a document path.
func (a *analyzer) path(n *Node) (expr.Path, error) {
	if n.Kind == KIdent {
		if n.Name == "" {
			return nil, errf(MsgEmptyPathName)
		}
		return expr.Path{{Name: n.Name}}, nil
	}
	root := n.Kids[0]
	if root.Kind != KIdent {
		return nil, errf(msgPathComponent, root.Pos)
	}
	p := expr.Path{{Name: root.Name}}
	for _, s := range n.Steps {
		switch {
		case s.Wildcard:
			return nil, errf(MsgHierarchy)
		case s.Bracket != nil:
			e, err := bracketStep(s.Bracket)
			if err != nil {
				return nil, err
			}
			p = append(p, e)
		default:
			p = append(p, expr.PathElement{Name: s.Name})
		}
	}
	for _, e := range p {
		if !e.IsIndex && e.Name == "" {
			return nil, errf(MsgEmptyPathName)
		}
	}
	if len(p) > 32 {
		return nil, errf(msgDepth, len(p))
	}
	return p, nil
}

// bracketStep reads [x]: a list index (an integer), or a map member (a
// string, a name or a quoted name).
func bracketStep(b *Node) (expr.PathElement, error) {
	if b.Parens == 0 {
		switch b.Kind {
		case KIdent:
			return expr.PathElement{Name: b.Name}, nil
		case KLit:
			if b.Value.Kind == types.KindS {
				return expr.PathElement{Name: b.Value.S}, nil
			}
		}
	}
	lit, minus, neg, ok := signedNumber(b)
	if !ok || lit.Parens > 0 {
		return expr.PathElement{}, errf(msgPathComponent, b.Pos)
	}
	if strings.ContainsAny(lit.Text, ".eE") {
		return expr.PathElement{}, errf(msgPathComponent, lit.Pos)
	}
	text := strings.TrimLeft(lit.Text, "0")
	if text == "" {
		text = "0"
	}
	if neg && text != "0" {
		return expr.PathElement{}, errf(msgIndexRange+" at %s", "-"+text, lit.Pos)
	}
	_ = minus
	i, err := strconv.Atoi(text)
	if err != nil || i > 1<<31-1 {
		return expr.PathElement{}, errf(msgIndexRange+" at %s", text, lit.Pos)
	}
	return expr.PathElement{Index: i, IsIndex: true}, nil
}

// ---- WHERE conditions (first walk) ----

// constant conditions: a comparison of a value with itself.
var (
	condTrue  = &expr.CompareCondition{Op: expr.CmpEQ, Left: &expr.ValueOperand{Value: types.Bool(true)}, Right: &expr.ValueOperand{Value: types.Bool(true)}}
	condFalse = &expr.CompareCondition{Op: expr.CmpNE, Left: &expr.ValueOperand{Value: types.Bool(true)}, Right: &expr.ValueOperand{Value: types.Bool(true)}}
)

// IsConstant reports whether c is one of the constant conditions.
func IsConstant(c expr.Condition) bool { return c == condTrue || c == condFalse }

var compareOps = map[string]expr.CompareOp{
	"=": expr.CmpEQ, "<>": expr.CmpNE, "!=": expr.CmpNE, "<": expr.CmpLT, "<=": expr.CmpLE, ">": expr.CmpGT, ">=": expr.CmpGE,
}

// isCondNode reports whether a node is a condition (a boolean form).
func isCondNode(n *Node) bool {
	switch n.Kind {
	case KBetween, KIn, KIs:
		return true
	case KUnary:
		return n.Op == "not"
	case KBinary:
		_, cmp := compareOps[n.Op]
		return cmp || n.Op == "and" || n.Op == "or" || n.Op == "like"
	case KCall:
		switch strings.ToLower(n.Name) {
		case "begins_with", "contains", "attribute_type", "attribute_exists", "attribute_not_exists":
			return true
		}
	}
	return false
}

// notCondition reports whether a node can never be a condition: a name, a
// path, a value or a parameter.
func notCondition(n *Node) bool {
	switch n.Kind {
	case KIdent, KPath, KParam, KList, KStruct, KBag, KMissing, KIon:
		return true
	case KLit:
		return n.Value.Kind != types.KindBOOL
	}
	return false
}

func isBoolLit(n *Node) (bool, bool) {
	if n.Kind == KLit && n.Value.Kind == types.KindBOOL {
		return n.Value.BOOL, true
	}
	return false, false
}

func (a *analyzer) cond(n *Node) (expr.Condition, error) {
	switch n.Kind {
	case KBinary:
		switch n.Op {
		case "and", "or":
			for _, k := range n.Kids {
				if notCondition(k) {
					return nil, errf(MsgAndOrArgs)
				}
			}
			l, err := a.cond(n.Kids[0])
			if err != nil {
				return nil, err
			}
			r, err := a.cond(n.Kids[1])
			if err != nil {
				return nil, err
			}
			if n.Op == "and" {
				return &expr.AndCondition{Left: l, Right: r}, nil
			}
			return &expr.OrCondition{Left: l, Right: r}, nil
		case "like":
			return nil, errf(msgCondOperator, "like")
		}
		if op, ok := compareOps[n.Op]; ok {
			return a.compare(n, op)
		}
		return nil, errf(msgCondOperator, n.Op)
	case KUnary:
		if n.Op == "not" {
			if notCondition(n.Kids[0]) {
				return nil, errf(MsgNotArg)
			}
			x, err := a.cond(n.Kids[0])
			if err != nil {
				return nil, err
			}
			return &expr.NotCondition{Cond: x}, nil
		}
		return nil, errf(msgCondOperator, n.Op)
	case KBetween:
		ops, err := a.operands(n.Kids)
		if err != nil {
			return nil, err
		}
		var c expr.Condition = &expr.BetweenCondition{Value: ops[0], Low: ops[1], High: ops[2]}
		if n.Not {
			c = &expr.NotCondition{Cond: c}
		}
		return c, nil
	case KIn:
		members, ok := inMembers(n.Kids[1])
		if !ok {
			return nil, errf(MsgInOperands)
		}
		ops, err := a.operands(append([]*Node{n.Kids[0]}, members...))
		if err != nil {
			return nil, err
		}
		var c expr.Condition = &expr.InCondition{Value: ops[0], List: ops[1:]}
		if n.Not {
			c = &expr.NotCondition{Cond: c}
		}
		return c, nil
	case KIs:
		return a.is(n)
	case KCall:
		return a.callCond(n)
	}
	return nil, errf(MsgWhereBoolean)
}

// inMembers reads the right side of IN: [a, b], (a, b) and <<a, b>> list
// their members; anything else in parentheses is one member.
func inMembers(r *Node) ([]*Node, bool) {
	switch {
	case r.Kind == KList && !r.Tuple && r.Parens == 0, r.Kind == KBag && r.Parens == 0,
		r.Kind == KList && r.Tuple && r.Parens == 1:
		return r.Kids, len(r.Kids) > 0
	case r.Parens > 0:
		c := *r
		c.Parens--
		return []*Node{&c}, true
	}
	return nil, false
}

func (a *analyzer) compare(n *Node, op expr.CompareOp) (expr.Condition, error) {
	l, r := n.Kids[0], n.Kids[1]
	// A condition compared with a boolean literal (= true, <> false...).
	if op == expr.CmpEQ || op == expr.CmpNE {
		if b, ok := isBoolLit(r); ok && isCondNode(l) {
			return a.fold(l, op, b)
		}
		if b, ok := isBoolLit(l); ok && isCondNode(r) {
			return a.fold(r, op, b)
		}
	}
	ops, err := a.operands(n.Kids)
	if err != nil {
		return nil, err
	}
	return &expr.CompareCondition{Op: op, Left: ops[0], Right: ops[1]}, nil
}

// fold reads condition n compared with literal b as the condition or its
// negation.
func (a *analyzer) fold(n *Node, op expr.CompareOp, b bool) (expr.Condition, error) {
	a.boolOps++
	c, err := a.cond(n)
	if err != nil {
		return nil, err
	}
	written := op.String() + " " + strconv.FormatBool(b)
	if (op == expr.CmpEQ) != b {
		nc := &expr.NotCondition{Cond: c}
		a.folded[nc] = Fold{Literal: b, Negated: true, Written: written}
		return nc, nil
	}
	if !IsConstant(c) {
		f, ok := a.folded[c]
		if !ok {
			f.Literal = b
		}
		f.Written += written
		a.folded[c] = f
	}
	return c, nil
}

func (a *analyzer) operands(ns []*Node) ([]expr.Operand, error) {
	out := make([]expr.Operand, len(ns))
	for i, n := range ns {
		o, err := a.operand(n)
		if err != nil {
			return nil, err
		}
		out[i] = o
	}
	return out, nil
}

// operand converts a condition operand: a path, a value or size().
func (a *analyzer) operand(n *Node) (expr.Operand, error) {
	switch n.Kind {
	case KIdent, KPath:
		p, err := a.path(n)
		if err != nil {
			return nil, err
		}
		return &expr.PathOperand{Path: p}, nil
	case KParam:
		v, err := a.param(n)
		if err != nil {
			return nil, err
		}
		return &expr.ValueOperand{Value: v}, nil
	case KMissing:
		return nil, errf(MsgMissingCompare)
	case KLit, KList, KStruct, KBag, KIon:
		v, err := (valueCtx{a: a, missingMsg: true}).value(n, nil, 0)
		if err != nil {
			return nil, err
		}
		return &expr.ValueOperand{Value: v}, nil
	case KUnary:
		if _, _, _, ok := signedNumber(n); ok {
			v, err := (valueCtx{a: a}).value(n, nil, 0)
			if err != nil {
				return nil, err
			}
			return &expr.ValueOperand{Value: v}, nil
		}
		if n.Op == "not" {
			c, err := a.cond(n)
			if err != nil {
				return nil, err
			}
			return &expr.CondOperand{Cond: c}, nil
		}
		return nil, errf(msgCondOperator, n.Op)
	case KBinary:
		if _, ok := compareOps[n.Op]; ok || n.Op == "and" || n.Op == "or" || n.Op == "like" {
			c, err := a.cond(n)
			if err != nil {
				return nil, err
			}
			return &expr.CondOperand{Cond: c}, nil
		}
		return nil, errf(msgCondOperator, n.Op)
	case KBetween, KIn, KIs:
		c, err := a.cond(n)
		if err != nil {
			return nil, err
		}
		return &expr.CondOperand{Cond: c}, nil
	case KCall:
		name := strings.ToLower(n.Name)
		if name == "size" {
			args, err := a.operands(n.Kids)
			if err != nil {
				return nil, err
			}
			return &expr.FuncOperand{Func: expr.FuncSize, Args: args}, nil
		}
		if _, ok := condFuncs[name]; ok {
			c, err := a.callCond(n)
			if err != nil {
				return nil, err
			}
			return &expr.CondOperand{Cond: c}, nil
		}
		if _, err := a.operands(n.Kids); err != nil {
			return nil, err
		}
		return nil, unrecognized(n)
	}
	return nil, errf(MsgWhereBoolean)
}

var condFuncs = map[string]expr.Func{
	"begins_with": expr.FuncBeginsWith, "contains": expr.FuncContains, "attribute_type": expr.FuncAttributeType,
	"attribute_exists": expr.FuncAttributeExists, "attribute_not_exists": expr.FuncAttributeNotExists,
}

func (a *analyzer) callCond(n *Node) (expr.Condition, error) {
	name := strings.ToLower(n.Name)
	f, ok := condFuncs[name]
	if !ok {
		if _, err := a.operands(n.Kids); err != nil {
			return nil, err
		}
		if name == "size" {
			return nil, errf(MsgWhereBoolean)
		}
		return nil, unrecognized(n)
	}
	args, err := a.operands(n.Kids)
	if err != nil {
		return nil, err
	}
	return &expr.FuncCondition{Func: f, Args: args}, nil
}

// is converts x IS [NOT] type.
func (a *analyzer) is(n *Node) (expr.Condition, error) {
	x := n.Kids[0]
	switch x.Kind {
	case KIdent, KPath, KLit:
	default:
		return nil, errf(MsgIsLeft)
	}
	var c expr.Condition
	if x.Kind == KLit && n.Type == "missing" {
		return nil, errf(msgNeedsPath, "attribute_not_exists")
	}
	if x.Kind == KLit {
		v, err := (valueCtx{a: a}).value(x, nil, 0)
		if err != nil {
			return nil, err
		}
		holds := false
		switch n.Type {
		case "missing":
		case "null":
			holds = v.Kind == types.KindNULL
		default:
			t, ok := isTypes[n.Type]
			if !ok {
				return nil, errf("%s at %s", isUnsupported(n.Type), x.Pos)
			}
			holds = v.Kind.String() == t
		}
		c = condFalse
		if holds {
			c = condTrue
		}
	} else {
		p, err := a.path(x)
		if err != nil {
			return nil, err
		}
		po := &expr.PathOperand{Path: p}
		switch n.Type {
		case "missing":
			c = &expr.FuncCondition{Func: expr.FuncAttributeNotExists, Args: []expr.Operand{po}}
		case "null":
			c = &expr.FuncCondition{Func: expr.FuncAttributeType, Args: []expr.Operand{po, &expr.ValueOperand{Value: types.S("NULL")}}}
		default:
			t, ok := isTypes[n.Type]
			if !ok {
				return nil, errf("%s at %s", isUnsupported(n.Type), x.Pos)
			}
			c = &expr.FuncCondition{Func: expr.FuncAttributeType, Args: []expr.Operand{po, &expr.ValueOperand{Value: types.S(t)}}}
		}
	}
	if n.Not {
		if c == condTrue {
			return condFalse, nil
		}
		if c == condFalse {
			return condTrue, nil
		}
		c = &expr.NotCondition{Cond: c}
	}
	return c, nil
}

var isTypes = map[string]string{
	"boolean": "BOOL", "bool": "BOOL", "numeric": "N", "string": "S", "blob": "B", "struct": "M", "tuple": "M", "list": "L",
}

var typeServiceNames = map[string]string{
	"smallint": "SmallintType", "int2": "SmallintType", "integer2": "SmallintType", "int4": "Integer4Type",
	"integer4": "Integer4Type", "int8": "Integer8Type", "integer8": "Integer8Type", "bigint": "Integer8Type",
	"int": "IntegerType", "integer": "IntegerType", "float": "FloatType", "real": "RealType",
	"double precision": "DoublePrecisionType", "decimal": "DecimalType", "dec": "DecimalType",
	"timestamp": "TimestampType", "date": "DateType", "time": "TimeType", "character": "CharacterType",
	"char": "CharacterType", "varchar": "CharacterVaryingType", "character varying": "CharacterVaryingType",
	"symbol": "SymbolType", "clob": "ClobType", "sexp": "SexpType", "bag": "BagType", "any": "AnyType",
}

// unrecognized refuses a call of an unknown function, named in lower case at
// its name (ExtendDB suite, measured on Amazon DynamoDB; DynamoDB Local
// gives the name as written and no position).
func unrecognized(n *Node) *Error {
	return errf(msgUnrecognized+" at %s", strings.ToLower(n.Name), n.Pos)
}

func isUnsupported(t string) string {
	return "Unsupported data type for IS operator: " + typeServiceNames[t] +
		". Supported data types are [MISSING, NULL, BOOLEAN, BLOB, STRING, NUMERIC, STRUCT, TUPLE, LIST]"
}

// ---- second walk: the expression rules (DynamoDB's condition checks) ----

func operandType(o expr.Operand) string {
	switch o := o.(type) {
	case *expr.ValueOperand:
		return o.Value.Kind.String()
	case *expr.FuncOperand:
		if o.Func == expr.FuncSize {
			return "N"
		}
	case *expr.CondOperand:
		return "BOOL"
	}
	return ""
}

// checker is the second walk of a WHERE condition: DynamoDB's condition
// rules in written order, operators before their operands, with the
// operator count kept as it goes (the 301st operator met is refused).
type checker struct {
	ops int
}

func (w *checker) count() error {
	w.ops++
	if w.ops > 300 {
		return errf(MsgTooManyOps)
	}
	return nil
}

func (w *checker) operands(ops []expr.Operand) error {
	for _, o := range ops {
		switch o := o.(type) {
		case *expr.CondOperand:
			if err := w.cond(o.Cond); err != nil {
				return err
			}
		case *expr.FuncOperand:
			if o.Func != expr.FuncSize {
				continue
			}
			if err := w.count(); err != nil {
				return err
			}
			if err := w.operands(o.Args); err != nil {
				return err
			}
			if len(o.Args) != 1 {
				return errf(msgArity, "size", len(o.Args))
			}
			switch t := operandType(o.Args[0]); t {
			case "N", "BOOL", "NULL":
				return errf(msgOperandType, "size", t)
			}
		}
	}
	return nil
}

func distinct(op string, ops []expr.Operand) error {
	first, ok := ops[0].(*expr.PathOperand)
	if !ok {
		return nil
	}
	for _, o := range ops[1:] {
		if p, ok := o.(*expr.PathOperand); ok && pathEqual(p.Path, first.Path) {
			return errf(msgDistinct, op, expr.FormatPathList(first.Path))
		}
	}
	return nil
}

func pathEqual(a, b expr.Path) bool {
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

func scalarOperand(op string, o expr.Operand) error {
	if t := operandType(o); t != "" && t != "S" && t != "N" && t != "B" {
		return errf(msgOperandType, op, t)
	}
	return nil
}

var validTypeNames = map[string]bool{"S": true, "N": true, "B": true, "SS": true, "NS": true, "BS": true, "BOOL": true, "NULL": true, "L": true, "M": true}

// cond applies the static rules of DynamoDB conditions to a tree.
func (w *checker) cond(c expr.Condition) error {
	if cc, ok := c.(*expr.CompareCondition); ok && IsConstant(cc) {
		return nil
	}
	if err := w.count(); err != nil {
		return err
	}
	switch c := c.(type) {
	case *expr.AndCondition:
		if err := w.cond(c.Left); err != nil {
			return err
		}
		return w.cond(c.Right)
	case *expr.OrCondition:
		if err := w.cond(c.Left); err != nil {
			return err
		}
		return w.cond(c.Right)
	case *expr.NotCondition:
		return w.cond(c.Cond)
	case *expr.CompareCondition:
		ops := []expr.Operand{c.Left, c.Right}
		if err := w.operands(ops); err != nil {
			return err
		}
		if err := distinct(c.Op.String(), ops); err != nil {
			return err
		}
		if c.Op != expr.CmpEQ && c.Op != expr.CmpNE {
			for _, o := range ops {
				if err := scalarOperand(c.Op.String(), o); err != nil {
					return err
				}
			}
		}
	case *expr.BetweenCondition:
		ops := []expr.Operand{c.Value, c.Low, c.High}
		if err := w.operands(ops); err != nil {
			return err
		}
		for _, o := range ops {
			if err := scalarOperand("BETWEEN", o); err != nil {
				return err
			}
		}
		if err := distinct("BETWEEN", ops); err != nil {
			return err
		}
		lo, lok := c.Low.(*expr.ValueOperand)
		hi, hok := c.High.(*expr.ValueOperand)
		if lok && hok {
			if lo.Value.Kind != hi.Value.Kind {
				return errf(msgBetweenTypes, expr.FormatJavaAV(lo.Value), expr.FormatJavaAV(hi.Value))
			}
			if expr.CompareScalars(lo.Value, hi.Value) > 0 {
				return errf(msgBetweenOrder, expr.FormatJavaAV(lo.Value), expr.FormatJavaAV(hi.Value))
			}
		}
	case *expr.InCondition:
		ops := append([]expr.Operand{c.Value}, c.List...)
		if err := w.operands(ops); err != nil {
			return err
		}
		if err := distinct("IN", ops); err != nil {
			return err
		}
		if len(c.List) > 100 {
			return errf(msgInTooMany, len(c.List))
		}
	case *expr.FuncCondition:
		return w.function(c)
	}
	return nil
}

var funcArity = map[expr.Func]int{
	expr.FuncAttributeExists: 1, expr.FuncAttributeNotExists: 1, expr.FuncAttributeType: 2,
	expr.FuncBeginsWith: 2, expr.FuncContains: 2,
}

func (w *checker) function(c *expr.FuncCondition) error {
	name := c.Func.String()
	if err := w.operands(c.Args); err != nil {
		return err
	}
	if len(c.Args) != funcArity[c.Func] {
		return errf(msgArity, name, len(c.Args))
	}
	args := c.Args
	switch c.Func {
	case expr.FuncAttributeExists, expr.FuncAttributeNotExists:
		if _, ok := args[0].(*expr.PathOperand); !ok {
			return errf(msgNeedsPath, name)
		}
	case expr.FuncAttributeType:
		if err := distinct(name, args); err != nil {
			return err
		}
		switch t := operandType(args[1]); {
		case t == "" && isPathOp(args[1]):
			return errf(msgOperandType, name, attributeTypePathT)
		case t != "" && t != "S":
			return errf(msgOperandType, name, t)
		}
		if v, ok := args[1].(*expr.ValueOperand); ok && !validTypeNames[v.Value.S] {
			return errf(msgBadTypeName, v.Value.S)
		}
	case expr.FuncBeginsWith:
		if err := distinct(name, args); err != nil {
			return err
		}
		for _, x := range args {
			if t := operandType(x); t != "" && t != "S" && t != "B" {
				return errf(msgOperandType, name, t)
			}
		}
	case expr.FuncContains:
		if err := distinct(name, args); err != nil {
			return err
		}
	}
	return nil
}

func isPathOp(o expr.Operand) bool {
	_, ok := o.(*expr.PathOperand)
	return ok
}

// ---- UPDATE clauses ----

// update converts the SET and REMOVE clauses: a first walk of every value
// (operators, functions, literals, parameters), the overlap of the target
// paths, then a second walk, post-order, that checks signs, the operand
// types of + and -, the update functions, and counts the operators as each
// one is done (DynamoDB Local's order).
func (a *analyzer) update(clauses []UpdateClause) (*expr.Update, error) {
	paths := make([]expr.Path, len(clauses))
	for i, cl := range clauses {
		p, err := a.path(cl.Path)
		if err != nil {
			return nil, err
		}
		paths[i] = p
		if cl.Remove {
			continue
		}
		if _, err := a.setAction(p, cl, 1); err != nil {
			return nil, err
		}
	}
	rev := make([]expr.Path, len(paths))
	for i, p := range paths {
		rev[len(paths)-1-i] = p
	}
	if err := expr.CheckPathOverlap(rev); err != nil {
		return nil, errf("%s", err.Error())
	}
	u := &expr.Update{}
	for i, cl := range clauses {
		if cl.Remove {
			u.Actions = append(u.Actions, expr.UpdateAction{Kind: expr.ActionRemove, Path: paths[i]})
			continue
		}
		act, err := a.setAction(paths[i], cl, 2)
		if err != nil {
			return nil, err
		}
		u.Actions = append(u.Actions, act)
	}
	return u, nil
}

func (a *analyzer) countSetOp() error {
	a.setOps++
	if a.setOps > 300 {
		return errf(MsgTooManyOps)
	}
	return nil
}

func (a *analyzer) setAction(p expr.Path, cl UpdateClause, phase int) (expr.UpdateAction, error) {
	v := cl.Value
	if v.Kind == KCall && v.Parens == 0 {
		name := strings.ToLower(v.Name)
		if name == "set_add" || name == "set_delete" {
			fn := "SET_ADD"
			kind := expr.ActionAdd
			if name == "set_delete" {
				fn, kind = "SET_DELETE", expr.ActionDelete
			}
			if len(v.Kids) != 2 {
				return expr.UpdateAction{}, errf("%s must have exactly two arguments at %s", fn, v.Pos)
			}
			first := v.Kids[0]
			if first.Kind != KIdent && first.Kind != KPath {
				return expr.UpdateAction{}, errf("The first argument to %s must equal the assignment value at %s", fn, v.Pos)
			}
			fp, err := a.path(first)
			if err != nil {
				return expr.UpdateAction{}, err
			}
			if !pathEqual(fp, p) {
				return expr.UpdateAction{}, errf("The first argument to %s must equal the assignment value at %s", fn, v.Pos)
			}
			notSet := errf("The second argument to %s must be a value with type SET at %s", fn, first.Pos)
			if k := v.Kids[1].Kind; k == KIdent || k == KPath {
				return expr.UpdateAction{}, notSet
			}
			sv, err := (valueCtx{a: a, missingMsg: true}).value(v.Kids[1], nil, 0)
			if err != nil {
				return expr.UpdateAction{}, err
			}
			switch sv.Kind {
			case types.KindSS, types.KindNS, types.KindBS:
			default:
				return expr.UpdateAction{}, notSet
			}
			if phase == 2 {
				if err := a.countSetOp(); err != nil {
					return expr.UpdateAction{}, err
				}
			}
			return expr.UpdateAction{Kind: kind, Path: p, Value: &expr.ValueOperand{Value: sv}}, nil
		}
	}
	o, err := a.setOperand(v, phase)
	if err != nil {
		return expr.UpdateAction{}, err
	}
	return expr.UpdateAction{Kind: expr.ActionSet, Path: p, Value: o}, nil
}

// setOperand reads a SET value. Phase 1 makes the refusals of the first
// walk; phase 2 builds the operand with the checks of the second walk.
func (a *analyzer) setOperand(n *Node, phase int) (expr.Operand, error) {
	switch n.Kind {
	case KIdent, KPath:
		p, err := a.path(n)
		if err != nil {
			return nil, err
		}
		return &expr.PathOperand{Path: p}, nil
	case KParam:
		v, err := a.param(n)
		if err != nil {
			return nil, err
		}
		return &expr.ValueOperand{Value: v}, nil
	case KMissing:
		return nil, errf(MsgMissingCompare)
	case KLit, KList, KStruct, KBag, KIon:
		v, err := (valueCtx{a: a, missingMsg: true}).value(n, nil, 0)
		if err != nil {
			return nil, err
		}
		return &expr.ValueOperand{Value: v}, nil
	case KUnary:
		if _, _, _, ok := signedNumber(n); ok {
			v, err := (valueCtx{a: a}).value(n, nil, 0)
			if err != nil {
				return nil, err
			}
			return &expr.ValueOperand{Value: v}, nil
		}
		if n.Op == "-" || n.Op == "+" {
			if _, err := a.setOperand(n.Kids[0], phase); err != nil {
				return nil, err
			}
			if phase == 1 {
				return nil, nil
			}
			return nil, errf(msgArity, n.Op, 1)
		}
		return nil, errf(msgUpdateOperator, n.Op)
	case KIs:
		return nil, errf(MsgIsInUpdate)
	case KBinary:
		if n.Op != "+" && n.Op != "-" {
			return nil, errf(msgUpdateOperator, n.Op)
		}
		l, err := a.setOperand(n.Kids[0], phase)
		if err != nil {
			return nil, err
		}
		r, err := a.setOperand(n.Kids[1], phase)
		if err != nil {
			return nil, err
		}
		if phase == 1 {
			return nil, nil
		}
		for _, x := range []expr.Operand{l, r} {
			if v, ok := x.(*expr.ValueOperand); ok && v.Value.Kind != types.KindN {
				return nil, errf(msgOperandType, n.Op, v.Value.Kind.String())
			}
		}
		if err := a.countSetOp(); err != nil {
			return nil, err
		}
		op := expr.ArithAdd
		if n.Op == "-" {
			op = expr.ArithSub
		}
		return &expr.ArithOperand{Op: op, Left: l, Right: r}, nil
	case KCall:
		name := strings.ToLower(n.Name)
		switch name {
		case "list_append", "if_not_exists":
			args := make([]expr.Operand, 0, len(n.Kids))
			for _, k := range n.Kids {
				o, err := a.setOperand(k, phase)
				if err != nil {
					return nil, err
				}
				args = append(args, o)
			}
			if phase == 1 {
				return nil, nil
			}
			f := expr.FuncListAppend
			if name == "if_not_exists" {
				f = expr.FuncIfNotExists
			}
			if len(args) != 2 {
				return nil, errf(msgArity, name, len(args))
			}
			if f == expr.FuncListAppend {
				for _, x := range args {
					if t := operandType(x); t != "" && t != "L" {
						return nil, errf(msgOperandType, name, t)
					}
				}
			} else {
				if _, ok := args[0].(*expr.PathOperand); !ok {
					return nil, errf(msgNeedsPath, name)
				}
				if err := distinct(name, args); err != nil {
					return nil, err
				}
			}
			if err := a.countSetOp(); err != nil {
				return nil, err
			}
			return &expr.FuncOperand{Func: f, Args: args}, nil
		case "size", "begins_with", "contains", "attribute_type", "attribute_exists", "attribute_not_exists":
			// The calls in its arguments are refused before it (ExtendDB
			// suite).
			for _, k := range n.Kids {
				if k.Kind != KCall {
					continue
				}
				if _, err := a.setOperand(k, phase); err != nil {
					return nil, err
				}
			}
			return nil, errf(msgFuncInUpdate, name)
		case "nullif":
			return nil, errf("Unsupported token in expression: UNKNOWN at %s", n.Pos)
		case "coalesce":
			return nil, errf("Unsupported token in expression: UNKNOWN at %s", n.OpPos)
		case "count", "sum", "avg", "min", "max":
			return nil, errf("Unsupported token in expression: %s at %s", name, n.Pos)
		}
		for _, k := range n.Kids {
			if _, err := a.setOperand(k, phase); err != nil {
				return nil, err
			}
		}
		return nil, unrecognized(n)
	}
	return nil, errf(msgUpdateOperator, kindName(n))
}
