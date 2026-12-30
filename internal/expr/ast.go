// Package expr: abstract syntax trees produced by the parsers.
//
// Every tree handed out by this package is fully validated and resolved: #name
// placeholders are replaced by the attribute names they stand for, :value placeholders
// carry their types.AV, parentheses are gone, and the arity and static operand checks
// DynamoDB performs at validation time have passed. What is left for an evaluator are
// the checks that depend on the item (types of attribute values, list bounds, ...).

package expr

import "github.com/qneyrat/dynafdb/internal/types"

// PathElement is one step of a document path: a map key / attribute name, or a list index.
type PathElement struct {
	// Name is the attribute or map key name, already resolved from #name placeholders.
	// Empty when IsIndex is true.
	Name string
	// Index is the list position when IsIndex is true.
	Index int
	// IsIndex tells a list index ([n]) from a name.
	IsIndex bool
}

// Path is a document path such as a.b[3].c. Path[0] is always a name (the top-level
// attribute); it has between 1 and 32 elements.
type Path []PathElement

// Operand is a value-producing node: *PathOperand, *ValueOperand, *FuncOperand or
// *ArithOperand.
type Operand interface {
	isOperand()
}

// PathOperand reads the attribute at Path from the item.
type PathOperand struct {
	Path Path
}

// ValueOperand is an ExpressionAttributeValues placeholder.
type ValueOperand struct {
	Placeholder string   // ":v", as written
	Value       types.AV // the value it stands for
}

// FuncOperand is a function used as an operand:
//   - FuncSize (conditions only): Args has one operand; the result is a number;
//   - FuncIfNotExists (UpdateExpression SET only): Args[0] is a *PathOperand, Args[1] the
//     fallback operand;
//   - FuncListAppend (UpdateExpression SET only): two operands. ValueOperand arguments
//     are known to be lists (KindL).
type FuncOperand struct {
	Func Func
	Args []Operand
}

// ArithOperand is Left + Right or Left - Right in an UpdateExpression SET action.
// ValueOperand sides are known to be numbers (KindN).
type ArithOperand struct {
	Op          ArithOp
	Left, Right Operand
}

func (*PathOperand) isOperand()  {}
func (*ValueOperand) isOperand() {}
func (*FuncOperand) isOperand()  {}
func (*ArithOperand) isOperand() {}

// Func identifies a built-in function.
type Func uint8

const (
	FuncAttributeExists Func = iota + 1
	FuncAttributeNotExists
	FuncAttributeType
	FuncBeginsWith
	FuncContains
	FuncSize
	FuncIfNotExists
	FuncListAppend
)

var funcNames = [...]string{
	FuncAttributeExists:    "attribute_exists",
	FuncAttributeNotExists: "attribute_not_exists",
	FuncAttributeType:      "attribute_type",
	FuncBeginsWith:         "begins_with",
	FuncContains:           "contains",
	FuncSize:               "size",
	FuncIfNotExists:        "if_not_exists",
	FuncListAppend:         "list_append",
}

// String returns the function name as written in expressions.
func (f Func) String() string {
	if int(f) < len(funcNames) && funcNames[f] != "" {
		return funcNames[f]
	}
	return "invalid"
}

// funcByName maps the exact (case-sensitive) function names to Func.
var funcByName = map[string]Func{
	"attribute_exists": FuncAttributeExists, "attribute_not_exists": FuncAttributeNotExists,
	"attribute_type": FuncAttributeType, "begins_with": FuncBeginsWith, "contains": FuncContains,
	"size": FuncSize, "if_not_exists": FuncIfNotExists, "list_append": FuncListAppend,
}

// ArithOp is + or - in a SET action.
type ArithOp uint8

const (
	ArithAdd ArithOp = iota + 1 // +
	ArithSub                    // -
)

func (o ArithOp) String() string {
	if o == ArithSub {
		return "-"
	}
	return "+"
}

// CompareOp is a comparison operator.
type CompareOp uint8

const (
	CmpEQ CompareOp = iota + 1 // =
	CmpNE                      // <>
	CmpLT                      // <
	CmpLE                      // <=
	CmpGT                      // >
	CmpGE                      // >=
)

func (o CompareOp) String() string {
	switch o {
	case CmpEQ:
		return "="
	case CmpNE:
		return "<>"
	case CmpLT:
		return "<"
	case CmpLE:
		return "<="
	case CmpGT:
		return ">"
	case CmpGE:
		return ">="
	}
	return "?"
}

// Condition is a boolean node of a ConditionExpression, FilterExpression or
// KeyConditionExpression: *AndCondition, *OrCondition, *NotCondition,
// *CompareCondition, *BetweenCondition, *InCondition or *FuncCondition.
type Condition interface {
	isCondition()
}

// AndCondition is Left AND Right. A chain a AND b AND c nests from the left.
type AndCondition struct {
	Left, Right Condition
	// Grouped is set by ParseCondition when the expression has parentheses
	// around this node, which the evaluation does not need: (a AND b) AND c
	// and a AND b AND c differ for a ClientRequestToken (package txn).
	Grouped bool
}

// OrCondition is Left OR Right; Grouped as for AndCondition.
type OrCondition struct {
	Left, Right Condition
	Grouped     bool
}

// NotCondition is NOT Cond.
type NotCondition struct{ Cond Condition }

// CompareCondition is Left Op Right. For <, <=, > and >=, ValueOperand sides are known
// to be S, N or B. FuncOperand sides can only be FuncSize.
type CompareCondition struct {
	Op          CompareOp
	Left, Right Operand
}

// BetweenCondition is Value BETWEEN Low AND High. ValueOperand operands are S, N or B;
// when Low and High are both values they have the same type and Low <= High.
type BetweenCondition struct {
	Value, Low, High Operand
}

// InCondition is Value IN (List...), with 1 to 100 list operands.
type InCondition struct {
	Value Operand
	List  []Operand
}

// FuncCondition is a boolean function:
//   - FuncAttributeExists, FuncAttributeNotExists: Args[0] is a *PathOperand;
//   - FuncAttributeType: Args[1] is a ValueOperand of type S naming a valid type
//     (S, N, B, SS, NS, BS, BOOL, NULL, L, M); Args[0] can be any operand;
//   - FuncBeginsWith: two operands; ValueOperand arguments are S or B;
//   - FuncContains: two operands.
type FuncCondition struct {
	Func Func
	Args []Operand
}

func (*AndCondition) isCondition()     {}
func (*OrCondition) isCondition()      {}
func (*NotCondition) isCondition()     {}
func (*CompareCondition) isCondition() {}
func (*BetweenCondition) isCondition() {}
func (*InCondition) isCondition()      {}
func (*FuncCondition) isCondition()    {}

// ActionKind is the clause an update action belongs to.
type ActionKind uint8

const (
	ActionSet ActionKind = iota + 1
	ActionRemove
	ActionAdd
	ActionDelete
)

func (k ActionKind) String() string {
	switch k {
	case ActionSet:
		return "SET"
	case ActionRemove:
		return "REMOVE"
	case ActionAdd:
		return "ADD"
	case ActionDelete:
		return "DELETE"
	}
	return "?"
}

// UpdateAction is one action of an UpdateExpression.
type UpdateAction struct {
	Kind ActionKind
	// Path is the attribute the action writes or removes.
	Path Path
	// Value is the new value for SET (any Operand), the *ValueOperand to add (ADD: N, SS,
	// NS or BS) or to delete (DELETE: SS, NS or BS), and nil for REMOVE.
	Value Operand
}

// Update is a parsed UpdateExpression. Actions are in textual order, and no two action
// paths overlap (one a prefix of the other) or conflict (a map key and a list index at
// the same position).
//
// Semantics observed on DynamoDB Local, for the evaluator: every operand is read from
// the item as it was before the update ("SET a = b, b = a" swaps a and b), and list
// indexes refer to positions in the original list ("REMOVE l[1], l[2]" and
// "REMOVE l[2], l[1]" both turn [0,1,2,3] into [0,3]; "SET l[1] = :v REMOVE l[0]" turns
// [0,1,2] into [:v,2]). A SET past the end of a list appends, in index order
// ("SET l[7] = :w, l[5] = :v" on [0,1] gives [0,1,:v,:w]).
type Update struct {
	Actions []UpdateAction
}

// Projection is a parsed ProjectionExpression: paths in textual order, pairwise
// non-overlapping and non-conflicting.
type Projection struct {
	Paths []Path
}

// KeyOp is the operator of a sort key condition.
type KeyOp uint8

const (
	KeyEQ KeyOp = iota + 1
	KeyLT
	KeyLE
	KeyGT
	KeyGE
	KeyBetween
	KeyBeginsWith
)

func (o KeyOp) String() string {
	switch o {
	case KeyEQ:
		return "="
	case KeyLT:
		return "<"
	case KeyLE:
		return "<="
	case KeyGT:
		return ">"
	case KeyGE:
		return ">="
	case KeyBetween:
		return "BETWEEN"
	case KeyBeginsWith:
		return "begins_with"
	}
	return "?"
}

// KeyCondition is a KeyConditionExpression checked against a key schema.
type KeyCondition struct {
	PartitionKey   string   // name of the partition key attribute
	PartitionValue types.AV // its value, of the schema's type
	// Sort is nil when the expression has no sort key condition.
	Sort *SortKeyCondition
}

// SortKeyCondition is the condition on the sort key, normalized so that the key is the
// left operand (":v < sk" becomes "sk > :v").
type SortKeyCondition struct {
	Name   string
	Op     KeyOp
	Values []types.AV // two values for KeyBetween (low, high), one otherwise
}
