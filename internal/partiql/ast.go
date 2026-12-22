package partiql

import "github.com/qneyrat/dynafdb/internal/types"

// Kind is the kind of an expression node of the generic PartiQL tree the
// parser produces. The analyzer (analyze.go) then checks it against the
// subset DynamoDB serves and turns it into conditions and updates.
type Kind uint8

const (
	KLit     Kind = iota + 1 // literal value: Value (S, N, BOOL, NULL); N keeps its text in Text
	KMissing                 // MISSING
	KIon                     // `ion` literal: Text
	KParam                   // ?: Index
	KIdent                   // variable reference: Name, Quoted
	KPath                    // Kids[0] root, then Steps
	KCall                    // Name(Kids...); Star for COUNT(*)
	KUnary                   // Op ("not", "+", "-") Kids[0]
	KBinary                  // Kids[0] Op Kids[1]: and or = <> != < <= > >= + - * / % || like
	KBetween                 // Kids[0] [NOT] BETWEEN Kids[1] AND Kids[2]
	KIn                      // Kids[0] [NOT] IN Kids[1]
	KIs                      // Kids[0] IS [NOT] Type
	KList                    // [Kids...]
	KBag                     // <<Kids...>>
	KStruct                  // {Kids[0]: Kids[1], ...}
	KSelect                  // a sub-SELECT (only inside EXISTS)
	KOther                   // a form DynamoDB does not serve (CASE, CAST, ...): Name
)

// Node is one expression node. Pos is the position of the token that
// names the node: the operator for an operator, the function name for a
// call, the first token otherwise (OpPos for binary nodes is the operator).
type Node struct {
	Kind   Kind
	Pos    Pos
	OpPos  Pos
	Op     string // lower case operator
	Name   string
	Quoted bool
	Text   string // number or ion text
	Value  types.AV
	Index  int // parameter index (0-based, in written order)
	Not    bool
	Star   bool
	Type   string // IS type name, lower case ("missing", "null", "string"...)
	Kids   []*Node
	Steps  []Step
	Sel    *Select
	// Parens counts the parentheses around the node.
	Parens int
	// Tuple marks a list written (a, b): its own parentheses count in
	// Parens.
	Tuple bool
}

// Step is one path step after the root: .name, ."name", [expr], .* or [*].
type Step struct {
	Pos      Pos
	Name     string
	Quoted   bool
	Bracket  *Node // [expr]
	Wildcard bool
}

// StmtKind is the kind of a statement.
type StmtKind uint8

const (
	StmtSelect StmtKind = iota + 1
	StmtInsert
	StmtUpdate
	StmtDelete
	StmtExists
	StmtOther // a statement DynamoDB does not serve (DDL, bare expression): Other names it
)

// Statement is a parsed statement.
type Statement struct {
	Kind StmtKind
	// Text is the statement as given.
	Text string
	// Other names an unsupported statement ("DropTable", "CreateTable", ...).
	Other string

	Select *Select

	// Target of INSERT, UPDATE and DELETE.
	Target *Target
	// Value is INSERT's VALUE expression.
	Value *Node
	// Sets and Removes are the clauses of UPDATE, in written order.
	Clauses []UpdateClause
	Where   *Node
	// Returning is "ALL OLD", "MODIFIED OLD", "ALL NEW" or "MODIFIED NEW".
	Returning    string
	ReturningPos Pos
	// FromFirst is the FROM ... SET form of UPDATE.
	FromFirst bool

	// Params is the number of ? in the statement.
	Params int
}

// UpdateClause is one SET assignment or REMOVE path of an UPDATE.
type UpdateClause struct {
	Remove bool
	Path   *Node
	Value  *Node // SET only
	Pos    Pos   // the SET or REMOVE keyword
}

// Select is SELECT projection FROM source [WHERE] [ORDER BY].
type Select struct {
	Pos Pos
	// Star is SELECT *.
	Star  bool
	Items []*Node
	// AliasPos is set when a projection item has an alias.
	ItemAlias *Pos
	From      *Target
	Where     *Node
	OrderBy   []OrderTerm
	// Clause is the first unsupported clause (LIMIT, OFFSET, GROUP BY,
	// HAVING...) and its position.
	Clause    string
	ClausePos Pos
	// Value is SELECT VALUE.
	Value bool
	// Quantifier is DISTINCT or ALL as written ("" when absent).
	Quantifier string
}

// OrderTerm is one ORDER BY path.
type OrderTerm struct {
	Path *Node
	Desc bool
}

// Target is a table, or a table and an index ("t"."i").
type Target struct {
	Pos   Pos
	Table string
	Index string
	// HasIndex is true for "t"."i".
	HasIndex bool
	// Bad is set when the target is not a table name or table.index form
	// (a path with more components, a non-name).
	Bad string
	// Alias is set when the source has AS, AT or BY.
	Alias bool
	// Node is the source expression as written.
	Node *Node
}
