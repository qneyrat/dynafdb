// Package partiql reads the PartiQL subset DynamoDB serves (plan §2 palier
// 5): lexer, parser, generic tree, checks in DynamoDB Local's order, and the
// plan of a statement as condition and update trees of package expr. It is
// pure: no FoundationDB, no catalog; package partiql/exec runs the plans on
// the engine.
//
// # Pipeline
//
//	st, err := partiql.Parse(text)                       // *SyntaxError
//	plan, err := partiql.Analyze(st, params, opts)       // *Error (ValidationException)
//	key, cond, err := partiql.WriteKey(plan.Cond, ks, …) // UPDATE, DELETE, EXISTS
//	rp, err := partiql.PlanRead(plan.Cond, keys, plan.OrderBy, plan.Folded) // SELECT: key reads or scan
//
// Parse (lexer.go, parser.go) builds a generic tree (ast.go): every node
// keeps the 1-based line:column:length of its token, as many messages name
// it ("Unsupported clause: LIMIT at 1:45:1"). The grammar is the one of
// partiql-lang-kotlin as DynamoDB reads it: SELECT [*|paths] FROM t[."i"]
// [WHERE] [ORDER BY], INSERT INTO t VALUE {...}, UPDATE t SET/REMOVE...
// WHERE ... [RETURNING ...], DELETE FROM t WHERE ... [RETURNING ALL OLD *],
// FROM t WHERE ... SET ..., EXISTS(SELECT ...); expressions with OR, AND,
// NOT, comparisons, IS, IN, LIKE, BETWEEN, ||, + - * / %, paths (a.b,
// a[1], a['k'], a[k]), calls, literals ('s', numbers, true, false, null,
// MISSING, `ion`, [..], {..}, <<..>>) and ? parameters. Comments (-- and
// /* */) and Java whitespace (U+2028, U+3000, \x1c-\x1f) are spaces. A
// statement that does not lex is answered "Statement wasn't well formed,
// can't be processed: " and nothing after it; one that does not parse gets
// the reason of the service's parser (partiql-lang-kotlin's SqlParser)
// after the prefix: "Unexpected term" (a token that starts no term, the end
// of the statement), "Unexpected keyword", "Unexpected operator", "Expected
// RIGHT_PAREN" (and the other token types), "Unexpected token after
// expression", "Missing right-hand side expression of infix operator",
// "Invalid path dot component", "Expected identifier for simple path" (a
// write target, a SET or REMOVE path), "Invalid path component for simple
// path" (a step in brackets that is not a name or a literal, checked after
// its bracket), "Expected identifier for AS-alias" (AT, BY; an @name is no
// name there), "Expected data manipulation" (a FROM-first form without
// SET, REMOVE or DELETE, also inside an expression), "Expected type name",
// "Expected AND keyword", "Expected expression after AND" / "ESCAPE", the
// RETURNING form, and the forms some words start (CAST, SUBSTRING, CREATE,
// DATE, TIME, DELETE, VALUES, a clause word in a select list). These reasons
// come from the ExtendDB suite (measured on Amazon DynamoDB, not verified
// by us); DynamoDB Local follows the prefix with the statement instead
// (SyntaxError.LocalMessage).
//
// Some callers parse statements before the 8192 character limit of package
// exec (StatementRef, the global table and placement routers), so Parse
// bounds its work itself. A statement of more than 32768 bytes (8192
// characters of 4 bytes) is refused before lexing ("Statement is too
// long"). The parser bounds its recursion (maxNesting, 10000 levels of
// terms, NOT, signs and path steps in brackets): a deeper statement is a
// syntax error with the reason "Nesting Levels have exceeded supported
// limits", instead of a Go stack overflow that would kill the process.
// Every level takes at least one character, so neither bound refuses a
// statement within the 8192 character limit, and no client sees these
// reasons. DynamoDB Local has no message here: it fails with a
// StackOverflowError (HTTP 500) from about 3160 nested parentheses.
//
// # Order of the checks (Analyze; measured on DynamoDB Local, and the
// ExtendDB suite's rules where Local agrees)
//
//  0. (Parse) a number whose exponent or scale passes 32 bits does not lex;
//  1. statement kind: DDL, bare expressions and EXISTS outside a
//     transaction ("Unsupported operation: X", "EXISTS can only be used
//     in ExecuteTransaction write requests.");
//  2. the target: alias, path shape, empty name, table and index name rule,
//     an index for a write ("This operation is not supported on an index"),
//     DELETE's RETURNING;
//  3. SELECT: DISTINCT/ALL, aliases in the list, VALUE, refused clauses
//     (LIMIT with its value's position, GROUP BY, HAVING), the select list
//     (paths only, "Unexpected path component at ..."), duplicate result
//     names and overlapping paths (inserted in written order);
//  4. the WHERE clause, first walk (conversion to expr trees): AND/OR/NOT
//     operands, unsupported operators (+, ||, LIKE...), literal values
//     (numbers, negative zero, bags, nesting, Ion literals, MISSING), ?
//     without parameter, unknown functions (after their arguments);
//  5. the WHERE clause, second walk (checker): operators before their
//     operands, in written order, with the operator count kept as it goes
//     (the 301st operator is refused where it is met): size(), distinct
//     first operand, operand types of ordering operators, BETWEEN types
//     then bounds, IN members (100), function arity, paths and types;
//  6. INSERT's VALUE (a struct; each attribute value is a root for the
//     "under key root.x" locations), or UPDATE's SET clauses: a first walk
//     of every value (operators, functions, set_add/set_delete, literals,
//     parameters), the overlap of the targets, then a second walk,
//     post-order, that refuses signs before a non-number, checks the
//     operand types of + and - and of list_append/if_not_exists, and counts
//     the operators as each one is done;
//  7. the number of parameters.
//
// With the table (package exec): WriteKey reads the key of a write from the
// top-level AND terms in written order (a path into a key tested against
// values only "Key ...: Key pk", a second value "Multiple conditions on same
// key", then the mandatory equality and the key types, sort key first); other
// paths into keys are refused later by the engine ("Key: pk"). PlanRead
// splits a WHERE at the ORs holding a predicate on a key attribute and at
// the INs on one, and reads every disjunct by key when each has one
// partition key equality and at most one sort key condition (a key compared
// with another attribute by an operator of a key condition stays in the
// filter, other predicates on a key make the whole statement a scan). A key
// condition compared with a boolean still reads by key. The reads go by
// partition key value, then by the low bound of their sort key condition;
// ORDER BY reverses them. In order, it refuses: a path into a key attribute
// tested against values, the ORDER BY terms, a key value of another type
// (sort key first), an ORDER BY without the partition key over several
// partitions, reads that overlap, more than 50 reads ("Too many decomposed
// read operations for a given query."). A key attribute in the filter of a
// read by key is refused when that read is made (Disjunct.FilterKey).
//
// # Semantics
//
// A WHERE clause becomes an expr.Condition: IS MISSING is
// attribute_not_exists, IS NOT MISSING its negation, IS NULL and the type
// tests are attribute_type; a condition compared with a boolean literal is
// the condition or its negation (Plan.Folded marks those NOTs); a condition
// used as an operand ("b = attribute_exists(a)") is an expr.CondOperand,
// a BOOL. SET a = set_add(a, <<...>>) and set_delete are ADD and DELETE
// actions. A SELECT list keys each path on its last name and the list
// indexes after it ("SELECT m.l[1]" gives "l[1]"); ExecuteTransaction reads
// keep the paths in place, as a ProjectionExpression.
//
// # Differences with DynamoDB Local
//
// Where DynamoDB Local and the real service differ, we answer as the real
// service (decision D13), from the ExtendDB suite's expectations (measured
// on Amazon DynamoDB, not verified by us; testdata/oracle.json keeps
// Local's answer and our "ours" one for each such case):
//
//   - Syntax errors: the parser's reason, not the statement (see above).
//   - Positions: "Unrecognized function: foo at l:c:n" (the name in lower
//     case), "The first argument to SET_ADD must equal the assignment value
//     at l:c:n" (the call), "Argument to ORDER BY must be of type
//     VariableReference. Type: PATH at l:c:n" (the path's first token),
//     the IS type refusal at its left operand; "Empty bags are not
//     supported" has none.
//   - Literal values name their place: "Number overflow. ... under root",
//     "under root.a[1]"; "under key root[0]" (Local: root.0); a term
//     nested in a literal is named by what it is ("Id", "Path", "Call");
//     a 39-digit literal is "Attempting to store more than 38 significant
//     digits in a Number under root". Parameters keep the bare messages.
//   - A number set literal with two equal members lists them as written,
//     as Java's BigDecimal prints them: "One or more parameter values were
//     invalid: Input collection [1, 1.0] contains duplicates! under root";
//     a string set: "... Input collection [a, a] contains duplicates."
//     (Local: "Input collection contains duplicates").
//   - Bare expressions: "Unsupported operation: Id", "Lit", "IsType"
//     (Local: VariableReference, Literal, Typed); "INSERT INTO t <value>"
//     is MsgInsertMany; "Attribute n in ORDER BY clause must be part of the
//     primary key" (Local: "Variable reference n").
//   - A key attribute in the filter of a read by key is refused ("Filter
//     Expression can only contain non-primary key attributes"), one key
//     for the whole filter (the partition key of a global index, else the
//     sort key); Local reads and filters. A path into a key attribute tested
//     against values in a read by key is "Key sk" (Local: "Key: sk").
//   - The order of the reads, the overlaps and ORDER BY (PlanRead): Local
//     reads the disjuncts as written and reads an item twice.
//   - A literal holds 31 levels of lists and maps, a parameter 32 (the
//     item then refuses it, engine.WriteOp.TooDeep).
//   - A number whose magnitude passes 32 bits (1e2147483647) is an
//     underflow (number.Magnitude32).
//   - The rules come from DynamoDB Local's answers and from the ExtendDB
//     suite's tests (tmp/extenddb, Apache-2.0) that pass on DynamoDB
//     Local; no code was copied from ExtendDB.
//
// # Tests
//
// partiql_test.go pins the messages of the pure layer;
// testdata/gen_oracle.py records 171 requests on DynamoDB Local
// (testdata/oracle.json), replayed through a whole server by
// internal/server/partiql_oracle_test.go.
//
// StatementRef (refs.go) parses a statement only to name its table, index
// and kind, for the server's interceptors (Call.Tables, throttling); it
// never fails a request (a statement that does not parse names nothing).
package partiql
