package partiql

import (
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

// MsgSyntaxPrefix starts every message of a statement that does not parse.
const MsgSyntaxPrefix = "Statement wasn't well formed, can't be processed: "

// SyntaxError is a statement that does not lex or parse. The message is
// MsgSyntaxPrefix followed by the reason of the service's parser
// (partiql-lang-kotlin's): "Unexpected keyword", "Expected RIGHT_PAREN"...,
// and nothing for a statement that does not lex (ExtendDB suite, measured
// on Amazon DynamoDB). DynamoDB Local follows the prefix with the statement
// instead; LocalMessage gives that form.
type SyntaxError struct {
	Statement string
	reason    string
}

func (e *SyntaxError) Error() string { return MsgSyntaxPrefix + e.reason }

// Reason is the reason after the prefix ("" when the statement does not lex).
func (e *SyntaxError) Reason() string { return e.reason }

// LocalMessage is DynamoDB Local's message: the prefix and the statement.
func (e *SyntaxError) LocalMessage() string { return MsgSyntaxPrefix + e.Statement }

type parser struct {
	src    string
	toks   []token
	i      int
	params int
	depth  int // nesting of the recursive descent (see enter)
	// brackets counts the path steps in brackets being read.
	brackets int
	// semantic refusals met while parsing, reported after a successful parse
	// in the order the service reports them (see Parse).
	alias *Pos
}

type syntaxFail struct{ reason string }

// Parse parses one statement. It returns a *SyntaxError when the statement
// does not lex or parse.
func Parse(src string) (st *Statement, err error) {
	if len(src) > maxStatementBytes {
		return nil, &SyntaxError{Statement: src, reason: msgTooLong}
	}
	toks, lerr := lex(src)
	if lerr != nil {
		return nil, &SyntaxError{Statement: src}
	}
	p := &parser{src: src, toks: toks}
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(syntaxFail)
			if !ok {
				panic(r)
			}
			st, err = nil, &SyntaxError{Statement: src, reason: f.reason}
		}
	}()
	st = p.statement()
	st.Text = src
	st.Params = p.params
	return st, nil
}

func (p *parser) fail(reason string) { panic(syntaxFail{reason}) }

// maxStatementBytes refuses, before lexing, a statement no request can
// carry: 8192 characters (exec.MaxStatementLength) of at most 4 bytes each.
// Some callers (StatementRef, the global table and placement routers) parse
// statements before that limit is checked, and the tokens of a statement
// of a few MiB take gigabytes.
const maxStatementBytes = 4 * 8192

// msgTooLong is the reason of a statement longer than maxStatementBytes.
// No client sees it: package exec refuses such a statement first.
const msgTooLong = "Statement is too long"

// maxNesting bounds the recursion of the parser: a Go stack overflow is
// fatal (no recover catches it). Every level reads at least one character,
// so no statement within the 8192 character limit of package exec reaches
// it. DynamoDB Local has no message to follow: it fails with a
// StackOverflowError (HTTP 500) from about 3160 nested parentheses.
const maxNesting = 10000

// enter opens one level of recursion: every recursive cycle of the parser
// goes through primary, a NOT, a sign or a path step in brackets, and each
// level holds its own token. leave closes it; a failure unwinds the whole
// parse and needs none.
func (p *parser) enter() {
	p.depth++
	if p.depth > maxNesting {
		p.fail(MsgNestingShort)
	}
}

func (p *parser) leave() { p.depth-- }

func (p *parser) peek() token { return p.toks[p.i] }
func (p *parser) peekAt(n int) token {
	if p.i+n < len(p.toks) {
		return p.toks[p.i+n]
	}
	return p.toks[len(p.toks)-1]
}
func (p *parser) next() token {
	t := p.toks[p.i]
	if t.kind != tEOF {
		p.i++
	}
	return t
}

// isWord reports whether t is the unquoted word w (case-insensitive).
func isWord(t token, w string) bool  { return t.kind == tWord && strings.EqualFold(t.text, w) }
func isPunct(t token, s string) bool { return t.kind == tPunct && t.text == s }

func (p *parser) acceptWord(w string) bool {
	if isWord(p.peek(), w) {
		p.i++
		return true
	}
	return false
}

func (p *parser) acceptPunct(s string) bool {
	if isPunct(p.peek(), s) {
		p.i++
		return true
	}
	return false
}

func (p *parser) expectWord(w string) token {
	t := p.peek()
	if !isWord(t, w) {
		p.fail("expected " + w)
	}
	p.i++
	return t
}

func (p *parser) expectPunct(s string) token {
	t := p.peek()
	if !isPunct(t, s) {
		p.fail("Expected " + tokenType(s))
	}
	p.i++
	return t
}

// tokenType is the name of a punctuation token in the service's messages.
func tokenType(s string) string {
	switch s {
	case "(":
		return "LEFT_PAREN"
	case ")":
		return "RIGHT_PAREN"
	case "[":
		return "LEFT_BRACKET"
	case "]":
		return "RIGHT_BRACKET"
	case "{":
		return "LEFT_CURLY"
	case "}":
		return "RIGHT_CURLY"
	case "<<":
		return "LEFT_DOUBLE_ANGLE_BRACKET"
	case ">>":
		return "RIGHT_DOUBLE_ANGLE_BRACKET"
	case ",":
		return "COMMA"
	case ":":
		return "COLON"
	case ".":
		return "DOT"
	case "*":
		return "STAR"
	case ";":
		return "SEMICOLON"
	}
	return "OPERATOR"
}

// isOperatorPunct reports whether a punctuation token is an operator of the
// service's lexer (the others have their own token types).
func isOperatorPunct(s string) bool {
	switch s {
	case "=", "<>", "!=", "<", "<=", ">", ">=", "||", "+", "-", "/", "%":
		return true
	}
	return false
}

func (p *parser) end() {
	if p.acceptPunct(";") && p.peek().kind != tEOF {
		p.fail("Unexpected token after semicolon. (Only one query is allowed.)")
	}
	if p.peek().kind != tEOF {
		p.fail("Unexpected token after expression")
	}
}

func (p *parser) statement() *Statement {
	t := p.peek()
	switch {
	case isWord(t, "select"):
		sel := p.selectStmt()
		p.end()
		return &Statement{Kind: StmtSelect, Select: sel}
	case isWord(t, "insert"):
		return p.insertStmt()
	case isWord(t, "update"):
		return p.updateStmt()
	case isWord(t, "delete"):
		return p.deleteStmt()
	case isWord(t, "from"):
		return p.fromFirstStmt()
	case isWord(t, "create"), isWord(t, "drop"):
		return p.ddl()
	case isWord(t, "exec"), isWord(t, "execute"):
		p.next()
		p.expr()
		p.end()
		return &Statement{Kind: StmtOther, Other: "Exec"}
	case t.kind == tEOF:
		p.fail("Unexpected term")
	}
	n := p.expr()
	p.end()
	if n.Kind == KCall && strings.EqualFold(n.Name, "exists") && len(n.Kids) == 1 && n.Kids[0].Kind == KSelect && n.Parens == 0 {
		return &Statement{Kind: StmtExists, Select: n.Kids[0].Sel, Where: n.Kids[0].Sel.Where}
	}
	return &Statement{Kind: StmtOther, Other: "Expression", Value: n}
}

func (p *parser) ddl() *Statement {
	create := isWord(p.next(), "create")
	t := p.next()
	var what string
	switch {
	case isWord(t, "table"):
		what = "Table"
	case isWord(t, "index"):
		what = "Index"
	default:
		p.fail("bad DDL")
	}
	// Consume the rest loosely: a name and anything up to the end.
	for p.peek().kind != tEOF {
		p.next()
	}
	if create {
		return &Statement{Kind: StmtOther, Other: "Create" + what}
	}
	return &Statement{Kind: StmtOther, Other: "Drop" + what}
}

// selectStmt reads SELECT ... FROM ... [WHERE] [ORDER BY] and the clauses
// the service refuses (LIMIT, OFFSET, GROUP BY, HAVING).
func (p *parser) selectStmt() *Select {
	s := &Select{Pos: p.expectWord("select").pos}
	if t := p.peek(); isWord(t, "distinct") || isWord(t, "all") {
		p.next()
		s.Quantifier = strings.ToUpper(t.text)
	}
	switch {
	case p.acceptWord("value"):
		s.Value = true
		s.Items = []*Node{p.expr()}
	case isPunct(p.peek(), "*"):
		p.next()
		s.Star = true
	default:
		for {
			// A clause word where an item starts (the service's parser).
			if t := p.peek(); t.kind == tWord {
				switch l := strings.ToLower(t.text); l {
				case "select", "from", "where", "delete", "set":
					p.fail("Expected identifier or an expression but found unexpected keyword '" + l + "' in a select list.")
				}
			}
			it := p.expr()
			if p.acceptWord("as") {
				t := p.next()
				if !(t.kind == tWord && wordClass(t.text) == wordName) && t.kind != tQuoted {
					p.fail("Expected identifier for AS-alias")
				}
				if s.ItemAlias == nil {
					pos := t.pos
					s.ItemAlias = &pos
				}
			} else if t := p.peek(); (t.kind == tWord && wordClass(t.text) == wordName) || t.kind == tQuoted {
				p.next()
				if s.ItemAlias == nil {
					pos := t.pos
					s.ItemAlias = &pos
				}
			}
			s.Items = append(s.Items, it)
			if !p.acceptPunct(",") {
				break
			}
		}
	}
	p.expectWord("from")
	s.From = p.source()
	if p.acceptWord("where") {
		s.Where = p.expr()
	}
	if isWord(p.peek(), "group") {
		t := p.next()
		p.expectWord("by")
		p.clause(s, "GROUP BY", t.pos)
		for {
			p.expr()
			if !p.acceptPunct(",") {
				break
			}
		}
	}
	if isWord(p.peek(), "having") {
		t := p.next()
		p.clause(s, "HAVING", t.pos)
		p.expr()
	}
	if p.acceptWord("order") {
		p.expectWord("by")
		for {
			n := p.expr()
			term := OrderTerm{Path: n}
			if p.acceptWord("desc") {
				term.Desc = true
			} else {
				p.acceptWord("asc")
			}
			if p.acceptWord("nulls") {
				if !p.acceptWord("first") && !p.acceptWord("last") {
					p.fail("expected FIRST or LAST")
				}
			}
			s.OrderBy = append(s.OrderBy, term)
			if !p.acceptPunct(",") {
				break
			}
		}
	}
	if isWord(p.peek(), "limit") {
		p.next()
		v := p.expr()
		p.clause(s, "LIMIT", v.Pos)
	}
	if isWord(p.peek(), "offset") {
		t := p.next()
		p.clause(s, "OFFSET", t.pos)
		p.expr()
	}
	return s
}

func (p *parser) clause(s *Select, name string, pos Pos) {
	if s.Clause == "" {
		s.Clause, s.ClausePos = name, pos
	}
}

// source reads a FROM or DML target: an expression, then AS, AT and BY
// aliases (or a bare alias).
func (p *parser) source() *Target {
	first := p.peek()
	n := p.postfix(p.primary())
	tg := targetOf(n)
	tg.Pos = first.pos
	if p.acceptWord("as") {
		p.aliasName("AS")
		tg.Alias = true
	} else if t := p.peek(); (t.kind == tWord && wordClass(t.text) == wordName) || t.kind == tQuoted {
		p.next()
		tg.Alias = true
	}
	if p.acceptWord("at") {
		p.aliasName("AT")
		tg.Alias = true
	}
	if p.acceptWord("by") {
		p.aliasName("BY")
		tg.Alias = true
	}
	return tg
}

// writeSource reads the target of an UPDATE or a DELETE: a name first
// (the service reads a simple path), then the source rules and aliases.
func (p *parser) writeSource() *Target {
	if t := p.peek(); !((t.kind == tWord && wordClass(t.text) == wordName) || t.kind == tQuoted) {
		p.fail(msgSimplePath)
	}
	return p.source()
}

// msgSimplePath is the reason of a write target or a SET or REMOVE path that
// does not start with a name.
const msgSimplePath = "Expected identifier for simple path"

// msgSimpleComponent is the reason of a step in brackets of a simple path
// that is not a name or a literal.
const msgSimpleComponent = "Invalid path component for simple path"

func (p *parser) aliasName(kw string) {
	t := p.next()
	if !(t.kind == tWord && wordClass(t.text) == wordName && !t.at) && t.kind != tQuoted {
		p.fail("Expected identifier for " + kw + "-alias")
	}
}

// targetOf reads a table name or table.index from a source expression.
func targetOf(n *Node) *Target {
	tg := &Target{Node: n}
	switch {
	case n.Kind == KIdent:
		tg.Table = n.Name
	case n.Kind == KPath && n.Kids[0].Kind == KIdent && len(n.Steps) == 1 && n.Steps[0].Bracket == nil && !n.Steps[0].Wildcard:
		tg.Table, tg.Index, tg.HasIndex = n.Kids[0].Name, n.Steps[0].Name, true
	default:
		tg.Bad = "path"
		if n.Kind == KPath && n.Kids[0].Kind == KIdent {
			tg.Table = n.Kids[0].Name
		}
	}
	return tg
}

// dmlTarget reads the target of an INSERT as a simple path (the service's
// parser): a name first, then .name and [literal] steps, no alias.
func (p *parser) dmlTarget() *Target {
	first := p.peek()
	tg := targetOf(p.simplePath())
	tg.Pos = first.pos
	return tg
}

// MsgInsertMany refuses an INSERT whose item is not written after VALUE
// (ExtendDB suite, measured on Amazon DynamoDB).
const MsgInsertMany = `Unsupported operation: Inserting multiple items in a single statement is not supported, use "INSERT INTO tableName VALUE item" instead`

func (p *parser) insertStmt() *Statement {
	p.expectWord("insert")
	p.expectWord("into")
	tg := p.dmlTarget()
	st := &Statement{Kind: StmtInsert, Target: tg}
	if !p.acceptWord("value") {
		// INSERT INTO t <expression>: the legacy form, refused once read.
		p.expr()
		p.end()
		return &Statement{Kind: StmtOther, Other: "InsertMany", Target: tg}
	}
	st.Value = p.expr()
	p.end()
	return st
}

func (p *parser) updateStmt() *Statement {
	p.expectWord("update")
	tg := p.writeSource()
	st := &Statement{Kind: StmtUpdate, Target: tg}
	p.updateClauses(st)
	if p.acceptWord("where") {
		st.Where = p.expr()
	}
	p.returning(st)
	p.end()
	return st
}

func (p *parser) fromFirstStmt() *Statement {
	st := p.fromFirstStmt0()
	p.end()
	return st
}

// fromFirstStmt0 reads FROM t [WHERE] SET/REMOVE/DELETE [RETURNING].
func (p *parser) fromFirstStmt0() *Statement {
	p.expectWord("from")
	tg := p.source()
	st := &Statement{Target: tg, FromFirst: true}
	if p.acceptWord("where") {
		st.Where = p.expr()
	}
	switch {
	case isWord(p.peek(), "set"), isWord(p.peek(), "remove"):
		st.Kind = StmtUpdate
		p.updateClauses(st)
	case isWord(p.peek(), "delete"):
		p.next()
		st.Kind = StmtDelete
	default:
		p.fail("Expected data manipulation")
	}
	p.returning(st)
	return st
}

func (p *parser) updateClauses(st *Statement) {
	n := 0
	for {
		t := p.peek()
		switch {
		case isWord(t, "set"):
			p.next()
			for {
				path := p.simplePath()
				p.expectPunct("=")
				v := p.expr()
				st.Clauses = append(st.Clauses, UpdateClause{Path: path, Value: v, Pos: t.pos})
				if !p.acceptPunct(",") {
					break
				}
			}
		case isWord(t, "remove"):
			// One path (ExtendDB suite; DynamoDB Local takes a list).
			p.next()
			st.Clauses = append(st.Clauses, UpdateClause{Remove: true, Path: p.simplePath(), Pos: t.pos})
		default:
			if n == 0 {
				p.fail("expected SET or REMOVE")
			}
			return
		}
		n++
	}
}

// simplePath reads a SET or REMOVE target: a name then .name, ."name"
// and [literal] steps.
func (p *parser) simplePath() *Node {
	t := p.peek()
	if !((t.kind == tWord && wordClass(t.text) == wordName) || t.kind == tQuoted) {
		p.fail(msgSimplePath)
	}
	p.next()
	root := &Node{Kind: KIdent, Pos: t.pos, Name: t.text, Quoted: t.kind == tQuoted}
	var steps []Step
	for {
		switch {
		case isPunct(p.peek(), "."):
			p.next()
			s := p.next()
			if !((s.kind == tWord && wordClass(s.text) == wordName) || s.kind == tQuoted) {
				p.fail("Invalid path dot component")
			}
			steps = append(steps, Step{Pos: s.pos, Name: s.text, Quoted: s.kind == tQuoted})
		case isPunct(p.peek(), "["):
			lb := p.next()
			if isPunct(p.peek(), "*") {
				p.fail(msgSimpleComponent)
			}
			p.brackets++
			b := p.expr()
			p.brackets--
			p.expectPunct("]")
			// A step in brackets of a simple path is a name or a literal
			// (the service's parser), checked after its bracket.
			if b.Parens > 0 || (b.Kind != KIdent && b.Kind != KLit && b.Kind != KIon && b.Kind != KMissing) {
				p.fail(msgSimpleComponent)
			}
			steps = append(steps, Step{Pos: lb.pos, Bracket: b})
		default:
			if len(steps) == 0 {
				return root
			}
			return &Node{Kind: KPath, Pos: t.pos, Kids: []*Node{root}, Steps: steps}
		}
	}
}

func (p *parser) returning(st *Statement) {
	t := p.peek()
	if !isWord(t, "returning") {
		return
	}
	p.next()
	var mode string
	const msgReturning = "Expected ( MODIFIED | ALL ) ( NEW | OLD ) in each returning element."
	switch {
	case p.acceptWord("all"):
		mode = "ALL"
	case p.acceptWord("modified"):
		mode = "MODIFIED"
	default:
		p.fail(msgReturning)
	}
	switch {
	case p.acceptWord("old"):
		mode += " OLD"
	case p.acceptWord("new"):
		mode += " NEW"
	default:
		p.fail(msgReturning)
	}
	p.expectPunct("*")
	st.Returning, st.ReturningPos = mode, t.pos
}

func (p *parser) deleteStmt() *Statement {
	p.expectWord("delete")
	p.expectWord("from")
	tg := p.writeSource()
	st := &Statement{Kind: StmtDelete, Target: tg}
	if p.acceptWord("where") {
		st.Where = p.expr()
	}
	p.returning(st)
	p.end()
	return st
}

// ---- expressions ----

func (p *parser) expr() *Node { return p.or() }

// msgMissingRight is the reason of an infix operator at the end of the
// statement.
const msgMissingRight = "Missing right-hand side expression of infix operator"

// infix consumes an infix operator and refuses it when nothing follows.
func (p *parser) infix() token {
	t := p.next()
	if p.peek().kind == tEOF {
		p.fail(msgMissingRight)
	}
	return t
}

func (p *parser) or() *Node {
	l := p.and()
	for isWord(p.peek(), "or") {
		t := p.infix()
		r := p.and()
		l = &Node{Kind: KBinary, Op: "or", Pos: l.Pos, OpPos: t.pos, Kids: []*Node{l, r}}
	}
	return l
}

func (p *parser) and() *Node {
	l := p.not()
	for isWord(p.peek(), "and") {
		t := p.infix()
		r := p.not()
		l = &Node{Kind: KBinary, Op: "and", Pos: l.Pos, OpPos: t.pos, Kids: []*Node{l, r}}
	}
	return l
}

func (p *parser) not() *Node {
	if isWord(p.peek(), "not") {
		t := p.next()
		p.enter()
		x := p.not()
		p.leave()
		return &Node{Kind: KUnary, Op: "not", Pos: t.pos, OpPos: t.pos, Kids: []*Node{x}}
	}
	return p.cmp()
}

func (p *parser) cmp() *Node {
	l := p.concat()
	for {
		t := p.peek()
		switch {
		case t.kind == tPunct && (t.text == "=" || t.text == "<>" || t.text == "!=" || t.text == "<" || t.text == "<=" || t.text == ">" || t.text == ">="):
			p.infix()
			r := p.concat()
			l = &Node{Kind: KBinary, Op: t.text, Pos: l.Pos, OpPos: t.pos, Kids: []*Node{l, r}}
		case isWord(t, "is"):
			p.next()
			not := p.acceptWord("not")
			ty := p.next()
			if ty.kind != tWord {
				p.fail(msgTypeName)
			}
			name := strings.ToLower(ty.text)
			switch name {
			case "double":
				if !p.acceptWord("precision") {
					p.fail(msgTypeName)
				}
				name = "double precision"
			case "character":
				if p.acceptWord("varying") {
					name = "character varying"
				}
			}
			if !isTypeName(name) {
				p.fail(msgTypeName)
			}
			p.typeArgs(name)
			l = &Node{Kind: KIs, Pos: l.Pos, OpPos: t.pos, Not: not, Type: name, Kids: []*Node{l}}
		case isWord(t, "in"), isWord(t, "like"), isWord(t, "between"),
			isWord(t, "not") && (isWord(p.peekAt(1), "in") || isWord(p.peekAt(1), "like") || isWord(p.peekAt(1), "between")):
			p.next()
			not := false
			op := t
			if isWord(t, "not") {
				not = true
				op = p.next()
			}
			if p.peek().kind == tEOF {
				p.fail(msgMissingRight)
			}
			switch strings.ToLower(op.text) {
			case "in":
				r := p.concat()
				l = &Node{Kind: KIn, Pos: l.Pos, OpPos: op.pos, Not: not, Kids: []*Node{l, r}}
			case "like":
				r := p.concat()
				kids := []*Node{l, r}
				if p.acceptWord("escape") {
					if p.peek().kind == tEOF {
						p.fail("Expected expression after ESCAPE")
					}
					kids = append(kids, p.concat())
				}
				l = &Node{Kind: KBinary, Op: "like", Not: not, Pos: l.Pos, OpPos: op.pos, Kids: kids}
			case "between":
				lo := p.concat()
				if !p.acceptWord("and") {
					p.fail("Expected AND keyword")
				}
				if p.peek().kind == tEOF {
					p.fail("Expected expression after AND")
				}
				hi := p.concat()
				l = &Node{Kind: KBetween, Pos: l.Pos, OpPos: op.pos, Not: not, Kids: []*Node{l, lo, hi}}
			}
		default:
			return l
		}
	}
}

func (p *parser) concat() *Node {
	l := p.add()
	for isPunct(p.peek(), "||") {
		t := p.infix()
		r := p.add()
		l = &Node{Kind: KBinary, Op: "||", Pos: l.Pos, OpPos: t.pos, Kids: []*Node{l, r}}
	}
	return l
}

func (p *parser) add() *Node {
	l := p.mul()
	for isPunct(p.peek(), "+") || isPunct(p.peek(), "-") {
		t := p.infix()
		r := p.mul()
		l = &Node{Kind: KBinary, Op: t.text, Pos: l.Pos, OpPos: t.pos, Kids: []*Node{l, r}}
	}
	return l
}

func (p *parser) mul() *Node {
	l := p.unary()
	for isPunct(p.peek(), "*") || isPunct(p.peek(), "/") || isPunct(p.peek(), "%") {
		t := p.infix()
		r := p.unary()
		l = &Node{Kind: KBinary, Op: t.text, Pos: l.Pos, OpPos: t.pos, Kids: []*Node{l, r}}
	}
	return l
}

func (p *parser) unary() *Node {
	t := p.peek()
	if isPunct(t, "+") || isPunct(t, "-") {
		p.next()
		p.enter()
		x := p.unary()
		p.leave()
		return &Node{Kind: KUnary, Op: t.text, Pos: t.pos, OpPos: t.pos, Kids: []*Node{x}}
	}
	return p.postfix(p.primary())
}

func (p *parser) postfix(n *Node) *Node {
	for {
		t := p.peek()
		switch {
		case isPunct(t, "."):
			p.next()
			s := p.next()
			switch {
			case s.kind == tWord && (wordClass(s.text) == wordName):
				n = addStep(n, Step{Pos: s.pos, Name: s.text})
			case s.kind == tQuoted:
				n = addStep(n, Step{Pos: s.pos, Name: s.text, Quoted: true})
			case isPunct(s, "*"):
				n = addStep(n, Step{Pos: s.pos, Wildcard: true})
			default:
				p.fail("Invalid path dot component")
			}
		case isPunct(t, "["):
			p.next()
			if isPunct(p.peek(), "*") {
				p.next()
				p.expectPunct("]")
				n = addStep(n, Step{Pos: t.pos, Wildcard: true})
				continue
			}
			p.enter()
			p.brackets++
			x := p.expr()
			p.brackets--
			p.leave()
			p.expectPunct("]")
			n = addStep(n, Step{Pos: t.pos, Bracket: x})
		default:
			return n
		}
	}
}

func addStep(n *Node, s Step) *Node {
	if n.Kind != KPath || n.Parens > 0 {
		n = &Node{Kind: KPath, Pos: n.Pos, Kids: []*Node{n}}
	}
	n.Steps = append(n.Steps, s)
	return n
}

func (p *parser) primary() *Node {
	p.enter()
	defer p.leave()
	t := p.next()
	switch t.kind {
	case tString:
		return &Node{Kind: KLit, Pos: t.pos, Value: types.S(t.text)}
	case tNumber:
		return &Node{Kind: KLit, Pos: t.pos, Text: t.text, Value: types.AV{Kind: types.KindN, N: t.text}}
	case tIon:
		return &Node{Kind: KIon, Pos: t.pos, Text: t.text}
	case tParam:
		n := &Node{Kind: KParam, Pos: t.pos, Index: p.params}
		p.params++
		return n
	case tQuoted:
		if isPunct(p.peek(), "(") {
			n := p.call(t)
			n.Quoted = true
			return n
		}
		return &Node{Kind: KIdent, Pos: t.pos, Name: t.text, Quoted: true}
	case tPunct:
		switch t.text {
		case "(":
			if isWord(p.peek(), "select") {
				sel := p.selectStmt()
				p.expectPunct(")")
				return &Node{Kind: KSelect, Pos: t.pos, Sel: sel}
			}
			x := p.expr()
			if isPunct(p.peek(), ",") {
				kids := []*Node{x}
				for p.acceptPunct(",") {
					kids = append(kids, p.expr())
				}
				p.expectPunct(")")
				return &Node{Kind: KList, Pos: t.pos, Kids: kids, Parens: 1, Tuple: true}
			}
			p.expectPunct(")")
			x.Parens++
			return x
		case "[":
			return &Node{Kind: KList, Pos: t.pos, Kids: p.seq("]")}
		case "<<":
			return &Node{Kind: KBag, Pos: t.pos, Kids: p.seq(">>")}
		case "{":
			n := &Node{Kind: KStruct, Pos: t.pos}
			if p.acceptPunct("}") {
				return n
			}
			for {
				k := p.expr()
				p.expectPunct(":")
				v := p.expr()
				n.Kids = append(n.Kids, k, v)
				if !p.acceptPunct(",") {
					break
				}
			}
			p.expectPunct("}")
			return n
		}
		if isOperatorPunct(t.text) {
			p.fail("Unexpected operator")
		}
		p.fail("Unexpected term")
	case tWord:
		return p.word(t)
	}
	p.fail("Unexpected term")
	return nil
}

func (p *parser) seq(closer string) []*Node {
	var out []*Node
	if p.acceptPunct(closer) {
		return out
	}
	for {
		out = append(out, p.expr())
		if !p.acceptPunct(",") {
			break
		}
	}
	p.expectPunct(closer)
	return out
}

func (p *parser) word(t token) *Node {
	l := strings.ToLower(t.text)
	class := wordClass(t.text)
	switch class {
	case wordLiteral:
		switch l {
		case "true":
			return &Node{Kind: KLit, Pos: t.pos, Value: types.Bool(true)}
		case "false":
			return &Node{Kind: KLit, Pos: t.pos, Value: types.Bool(false)}
		case "null":
			return &Node{Kind: KLit, Pos: t.pos, Value: types.Null()}
		default:
			return &Node{Kind: KMissing, Pos: t.pos}
		}
	case wordOperator:
		p.fail("Unexpected operator")
	case wordSpecial:
		p.fail("Unexpected term")
	}
	if isPunct(p.peek(), "(") && (class == wordName || functionKeywords[l]) {
		return p.call(t)
	}
	if class == wordKeyword {
		switch l {
		case "select":
			// A sub-query: read, then refused by the analysis.
			p.i--
			return &Node{Kind: KSelect, Pos: t.pos, Sel: p.selectStmt()}
		case "from":
			// A FROM-first write inside an expression.
			p.i--
			p.fromFirstStmt0()
			return &Node{Kind: KOther, Pos: t.pos, Name: l}
		case "set":
			p.fail(msgSimplePath)
		case "exec", "execute":
			p.execWord()
		case "values":
			if !isPunct(p.peek(), "(") {
				p.fail("Expected LEFT_PAREN for row value constructor")
			}
			for {
				p.expectPunct("(")
				p.seq(")")
				if !p.acceptPunct(",") {
					break
				}
			}
			return &Node{Kind: KOther, Pos: t.pos, Name: l}
		case "case":
			return p.caseForm(t)
		case "date", "time", "timestamp":
			if p.peek().kind == tString {
				p.next()
				return &Node{Kind: KOther, Pos: t.pos, Name: l}
			}
			// The forms the service's parser starts with these words
			// (ExtendDB suite, measured on Amazon DynamoDB).
			switch {
			case l == "date":
				p.fail("Expected date string followed by the keyword DATE, found SYMBOL")
			case l == "time" && p.peek().kind == tWord:
				p.fail("Expected WITH keyword")
			case l == "time":
				p.fail("Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found SYMBOL")
			}
		case "cast":
			p.fail("Missing left parenthesis after cast")
		case "substring":
			p.fail("Expected LEFT_PAREN")
		case "create":
			p.fail("Unexpected token following CREATE")
		case "delete":
			if !isWord(p.peek(), "from") {
				p.fail("Expected FROM after DELETE")
			}
		}
		p.fail("Unexpected keyword")
	}
	return &Node{Kind: KIdent, Pos: t.pos, Name: t.text}
}

// execWord refuses EXEC inside an expression, by what follows it (ExtendDB
// suite, measured on Amazon DynamoDB).
func (p *parser) execWord() {
	t := p.peek()
	switch {
	case p.brackets > 0 && isPunct(t, "("):
		p.fail("Expected RIGHT_BRACKET")
	case p.brackets > 0:
		p.fail("Unexpected term")
	case t.kind == tPunct && isOperatorPunct(t.text):
		p.fail("Keyword " + t.text + " only expected at the top level in the query")
	case isPunct(t, ")"):
		p.fail("Expected RIGHT_PAREN")
	case isWord(t, "from"):
		p.fail("Expected FROM after SELECT list")
	}
	p.fail("Unexpected term")
}

func (p *parser) call(t token) *Node {
	paren := p.expectPunct("(")
	n := &Node{Kind: KCall, Pos: t.pos, OpPos: paren.pos, Name: t.text}
	l := strings.ToLower(t.text)
	switch l {
	case "count":
		if p.acceptPunct("*") {
			n.Star = true
			p.expectPunct(")")
			return n
		}
	case "cast", "can_cast", "can_lossless_cast":
		x := p.expr()
		p.expectWord("as")
		ty := p.next()
		if ty.kind != tWord {
			p.fail("expected type")
		}
		p.expectPunct(")")
		return &Node{Kind: KOther, Pos: t.pos, Name: l, Kids: []*Node{x}}
	case "exists":
		if isWord(p.peek(), "select") {
			sel := p.selectStmt()
			p.expectPunct(")")
			n.Kids = []*Node{{Kind: KSelect, Pos: t.pos, Sel: sel}}
			return n
		}
	}
	if isWord(p.peek(), "distinct") || isWord(p.peek(), "all") {
		p.next()
		if isPunct(p.peek(), ")") {
			p.fail("Unexpected keyword")
		}
	}
	n.Kids = p.seq(")")
	return n
}

func (p *parser) caseForm(t token) *Node {
	n := &Node{Kind: KOther, Pos: t.pos, Name: "case"}
	if !isWord(p.peek(), "when") {
		n.Kids = append(n.Kids, p.expr())
	}
	if !isWord(p.peek(), "when") {
		p.fail("expected WHEN")
	}
	for p.acceptWord("when") {
		n.Kids = append(n.Kids, p.expr())
		p.expectWord("then")
		n.Kids = append(n.Kids, p.expr())
	}
	if p.acceptWord("else") {
		n.Kids = append(n.Kids, p.expr())
	}
	p.expectWord("end")
	return n
}

// msgTypeName is the reason of an IS without a type name after it.
const msgTypeName = "Expected type name"

// typeArgs reads the optional arguments of a type name after IS: a length
// in parentheses, a precision and scale, or WITH TIME ZONE after TIME and
// TIMESTAMP (ExtendDB suite: "sv IS VARCHAR(10)" is refused as a
// CharacterVaryingType test, "x IS TIME WITH TIME ZONE" as an IsType).
func (p *parser) typeArgs(name string) {
	if isPunct(p.peek(), "(") {
		p.next()
		for {
			if p.peek().kind != tNumber {
				p.fail("Unexpected term")
			}
			p.next()
			if !p.acceptPunct(",") {
				break
			}
		}
		p.expectPunct(")")
	}
	if (name == "time" || name == "timestamp") && isWord(p.peek(), "with") {
		p.next()
		if !p.acceptWord("time") || !p.acceptWord("zone") {
			p.fail("Unexpected term")
		}
	}
}

// isTypeName reports whether a word names a type after IS.
func isTypeName(w string) bool {
	switch w {
	case "missing", "null", "bool", "boolean", "smallint", "int2", "integer2", "int4", "integer4", "int8",
		"integer8", "bigint", "int", "integer", "float", "real", "double precision", "decimal", "dec",
		"numeric", "timestamp", "date", "time", "character", "char", "varchar", "character varying",
		"string", "symbol", "clob", "blob", "struct", "tuple", "list", "sexp", "bag", "any":
		return true
	}
	return false
}
