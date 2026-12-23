// Package expr: recursive descent parsers producing an intermediate parse tree.
//
// The grammars (keywords are case-insensitive, function names are not):
//
//	condition  := or EOF
//	or         := and (OR and)*
//	and        := not (AND not)*
//	not        := NOT not | primary
//	primary    := '(' or ')'
//	            | operand comparator operand
//	            | operand BETWEEN operand AND operand
//	            | operand IN '(' operand (',' operand)* ')'
//	            | call                         -- a function used as a condition
//	operand    := path | VALUE | call | '(' operand ')'
//	call       := IDENT '(' operand (',' operand)* ')'
//	path       := (IDENT | NAME) ('.' (IDENT | NAME | VALUE) | '[' INDEX ']')*
//
//	update     := clause+ EOF
//	clause     := SET path '=' setvalue (',' path '=' setvalue)*
//	            | REMOVE path (',' path)*
//	            | (ADD | DELETE) path VALUE (',' path VALUE)*
//	setvalue   := '(' setvalue ')' | operand (('+' | '-') operand)?
//
//	projection := path (',' path)* EOF
//
// A '(' in a condition can open either a parenthesized condition or a parenthesized
// operand, which needs unbounded lookahead. The condition parser therefore explores
// every alternative (memoized by position) and, when nothing parses, reports the
// furthest token any alternative failed on. That is the token an ANTLR LL(*) parser,
// which DynamoDB uses, names in its "Syntax error; token: ..." messages.

package expr

type pkind uint8

const (
	pPath    pkind = iota + 1 // elems: token indexes of the path elements
	pValue                    // tok: the :value token
	pCall                     // tok: function name token; kids: arguments
	pParen                    // kids[0]: the parenthesized node
	pCompare                  // op: comparator; kids: left, right
	pBetween                  // kids: value, low, high
	pIn                       // kids[0]: value; kids[1:]: list
	pAnd                      // kids: left, right
	pOr                       // kids: left, right
	pNot                      // kids[0]
	pArith                    // op: tPlus or tMinus; kids: left, right
)

// pnode is a parse tree node. tok is the index of its main token.
type pnode struct {
	kind  pkind
	tok   int
	op    tokKind
	kids  []*pnode
	elems []int
}

// pclause is one SET/REMOVE/ADD/DELETE clause of an update expression.
type pclause struct {
	kind    tokKind // tSet, tRemove, tAdd or tDelete
	tok     int
	actions []paction
}

// paction is one action: path, plus the value (SET: setvalue tree; ADD/DELETE: pValue).
type paction struct {
	path  *pnode
	value *pnode
}

type pres struct {
	n   *pnode
	end int
}

type parser struct {
	toks []token
	far  int // furthest token index on which a rule failed
	// memo caches the results of or, and and not by rule and position, which keeps
	// the exploration of '(' alternatives polynomial.
	memo map[memoKey]multi
	// single caches operand and setValue, which have at most one parse per position.
	single map[memoKey]single
}

// Each cache entry also records far, the furthest failure seen while computing it
// (-1 for none), and a hit replays it. far then does not depend on which rules
// were already cached, so one parser can serve several lookaheads (see emu.death).
type multi struct {
	res []pres
	far int
}

type single struct {
	n   *pnode
	end int
	ok  bool
	far int
}

// within runs f with far reset and returns the furthest failure f saw; far ends
// as if f had run with it in place.
func (p *parser) within(f func()) int {
	outer := p.far
	p.far = -1
	f()
	sub := p.far
	p.far = max(outer, sub)
	return sub
}

func (p *parser) memoSingle(rule byte, i int, f func(int) (*pnode, int, bool)) (*pnode, int, bool) {
	k := memoKey{rule, i}
	if r, ok := p.single[k]; ok {
		p.fail(r.far)
		return r.n, r.end, r.ok
	}
	var r single
	r.far = p.within(func() { r.n, r.end, r.ok = f(i) })
	p.single[k] = r
	return r.n, r.end, r.ok
}

type memoKey struct {
	rule byte
	pos  int
}

func newParser(toks []token) *parser {
	return &parser{toks: toks, far: -1, memo: map[memoKey]multi{}, single: map[memoKey]single{}}
}

func (p *parser) memoized(rule byte, i int, f func(int) []pres) []pres {
	k := memoKey{rule, i}
	if r, ok := p.memo[k]; ok {
		p.fail(r.far)
		return r.res
	}
	var r multi
	r.far = p.within(func() { r.res = f(i) })
	p.memo[k] = r
	return r.res
}

func (p *parser) kind(i int) tokKind { return p.toks[i].kind }

func (p *parser) fail(i int) {
	if i > p.far {
		p.far = i
	}
}

func isComparator(k tokKind) bool { return k >= tEq && k <= tGe }

// path parses a document path starting at i.
func (p *parser) path(i int) (*pnode, int, bool) {
	if k := p.kind(i); k != tIdent && k != tName {
		p.fail(i)
		return nil, i, false
	}
	n := &pnode{kind: pPath, tok: i, elems: []int{i}}
	i++
	for {
		switch p.kind(i) {
		case tDot:
			// DynamoDB also accepts a :value token here and looks it up as a name.
			if k := p.kind(i + 1); k != tIdent && k != tName && k != tValue {
				p.fail(i + 1)
				return nil, i, false
			}
			n.elems = append(n.elems, i+1)
			i += 2
		case tLBrack:
			if p.kind(i+1) != tIndex {
				p.fail(i + 1)
				return nil, i, false
			}
			if p.kind(i+2) != tRBrack {
				p.fail(i + 2)
				return nil, i, false
			}
			n.elems = append(n.elems, i+1)
			i += 3
		default:
			return n, i, true
		}
	}
}

// operand parses an operand. Operands never have more than one parse.
func (p *parser) operand(i int) (*pnode, int, bool) { return p.memoSingle('o', i, p.operandUncached) }

func (p *parser) operandUncached(i int) (*pnode, int, bool) {
	switch p.kind(i) {
	case tIdent:
		if p.kind(i+1) == tLParen {
			return p.call(i)
		}
		return p.path(i)
	case tName:
		return p.path(i)
	case tValue:
		return &pnode{kind: pValue, tok: i}, i + 1, true
	case tLParen:
		inner, j, ok := p.operand(i + 1)
		if !ok {
			return nil, j, false
		}
		if p.kind(j) != tRParen {
			p.fail(j)
			return nil, j, false
		}
		return &pnode{kind: pParen, tok: i, kids: []*pnode{inner}}, j + 1, true
	}
	p.fail(i)
	return nil, i, false
}

// call parses IDENT '(' operand (',' operand)* ')'.
func (p *parser) call(i int) (*pnode, int, bool) {
	n := &pnode{kind: pCall, tok: i}
	j := i + 2
	for {
		arg, k, ok := p.operand(j)
		if !ok {
			return nil, k, false
		}
		n.kids = append(n.kids, arg)
		switch p.kind(k) {
		case tComma:
			j = k + 1
		case tRParen:
			return n, k + 1, true
		default:
			p.fail(k)
			return nil, k, false
		}
	}
}

// or returns every parse of an OR-level condition starting at i, one per end position.
func (p *parser) or(i int) []pres {
	return p.memoized('|', i, func(i int) []pres { return p.binary(i, tOr, pOr, p.and) })
}

func (p *parser) and(i int) []pres {
	return p.memoized('&', i, func(i int) []pres { return p.binary(i, tAnd, pAnd, p.not) })
}

// binary parses sub (op sub)*, left-associative, returning all prefixes.
func (p *parser) binary(i int, op tokKind, kind pkind, sub func(int) []pres) []pres {
	out := dedupe(sub(i))
	frontier := out
	for len(frontier) > 0 {
		var next []pres
		for _, l := range frontier {
			if p.kind(l.end) != op {
				continue
			}
			for _, r := range sub(l.end + 1) {
				next = append(next, pres{&pnode{kind: kind, tok: l.end, kids: []*pnode{l.n, r.n}}, r.end})
			}
		}
		next = dedupe(next)
		out = dedupe(append(out, next...))
		frontier = next
	}
	return out
}

func (p *parser) not(i int) []pres { return p.memoized('!', i, p.notUncached) }

func (p *parser) notUncached(i int) []pres {
	if p.kind(i) == tNot {
		var out []pres
		for _, r := range p.not(i + 1) {
			out = append(out, pres{&pnode{kind: pNot, tok: i, kids: []*pnode{r.n}}, r.end})
		}
		return out
	}
	return p.primary(i)
}

func (p *parser) primary(i int) []pres {
	var out []pres
	if p.kind(i) == tLParen {
		for _, r := range p.or(i + 1) {
			if p.kind(r.end) == tRParen {
				out = append(out, pres{&pnode{kind: pParen, tok: i, kids: []*pnode{r.n}}, r.end + 1})
			} else {
				p.fail(r.end)
			}
		}
	}
	left, j, ok := p.operand(i)
	if !ok {
		return dedupe(out)
	}
	k := p.kind(j)
	switch {
	case isComparator(k):
		if right, e, ok := p.operand(j + 1); ok {
			out = append(out, pres{&pnode{kind: pCompare, tok: j, op: k, kids: []*pnode{left, right}}, e})
		}
	case k == tBetween:
		lo, e, ok := p.operand(j + 1)
		if !ok {
			break
		}
		if p.kind(e) != tAnd {
			p.fail(e)
			break
		}
		hi, e2, ok := p.operand(e + 1)
		if ok {
			out = append(out, pres{&pnode{kind: pBetween, tok: j, kids: []*pnode{left, lo, hi}}, e2})
		}
	case k == tIn:
		if p.kind(j+1) != tLParen {
			p.fail(j + 1)
			break
		}
		n := &pnode{kind: pIn, tok: j, kids: []*pnode{left}}
		e := j + 2
		for {
			item, e2, ok := p.operand(e)
			if !ok {
				break
			}
			n.kids = append(n.kids, item)
			if p.kind(e2) == tComma {
				e = e2 + 1
				continue
			}
			if p.kind(e2) == tRParen {
				out = append(out, pres{n, e2 + 1})
			} else {
				p.fail(e2)
			}
			break
		}
	default:
		if left.kind == pCall {
			out = append(out, pres{left, j})
		} else {
			p.fail(j)
		}
	}
	if left.kind == pCall && k != tEOF && (isComparator(k) || k == tBetween || k == tIn) {
		// A call followed by an operator is also a complete function condition.
		out = append(out, pres{left, j})
	}
	return dedupe(out)
}

// dedupe keeps the first parse for each end position.
func dedupe(rs []pres) []pres {
	if len(rs) < 2 {
		return rs
	}
	seen := map[int]bool{}
	out := rs[:0:0]
	for _, r := range rs {
		if !seen[r.end] {
			seen[r.end] = true
			out = append(out, r)
		}
	}
	return out
}

// parseConditionTree parses a whole condition. On failure it returns the index of the
// offending token.
func parseConditionTree(toks []token) (*pnode, int) {
	p := newParser(toks)
	for _, r := range p.or(0) {
		if p.kind(r.end) == tEOF {
			return r.n, -1
		}
		p.fail(r.end)
	}
	if p.far < 0 {
		p.far = 0
	}
	return nil, p.far
}

// setValue parses the right-hand side of a SET action.
func (p *parser) setValue(i int) (*pnode, int, bool) { return p.memoSingle('v', i, p.setValueUncached) }

func (p *parser) setValueUncached(i int) (*pnode, int, bool) {
	var paren *pnode
	parenEnd := 0
	if p.kind(i) == tLParen {
		if inner, j, ok := p.setValue(i + 1); ok {
			if p.kind(j) == tRParen {
				paren, parenEnd = &pnode{kind: pParen, tok: i, kids: []*pnode{inner}}, j+1
			} else {
				p.fail(j)
			}
		}
	}
	left, j, ok := p.operand(i)
	if ok && (p.kind(j) == tPlus || p.kind(j) == tMinus) {
		right, e, ok := p.operand(j + 1)
		if ok {
			return &pnode{kind: pArith, tok: j, op: p.kind(j), kids: []*pnode{left, right}}, e, true
		}
		if paren == nil {
			return nil, e, false
		}
	}
	if paren != nil {
		return paren, parenEnd, true
	}
	return left, j, ok
}

// parseUpdateTree parses an update expression; on failure it returns the offending
// token index.
func parseUpdateTree(toks []token) ([]pclause, int) {
	p := newParser(toks)
	var clauses []pclause
	i := 0
	for {
		k := p.kind(i)
		if k != tSet && k != tRemove && k != tAdd && k != tDelete {
			if len(clauses) == 0 || k != tEOF {
				p.fail(i)
				return nil, p.far
			}
			return clauses, -1
		}
		c := pclause{kind: k, tok: i}
		i++
		for {
			path, j, ok := p.path(i)
			if !ok {
				return nil, p.far
			}
			a := paction{path: path}
			switch k {
			case tSet:
				if p.kind(j) != tEq {
					p.fail(j)
					return nil, p.far
				}
				v, e, ok := p.setValue(j + 1)
				if !ok {
					return nil, p.far
				}
				a.value, j = v, e
			case tAdd, tDelete:
				if p.kind(j) != tValue {
					p.fail(j)
					return nil, p.far
				}
				a.value, j = &pnode{kind: pValue, tok: j}, j+1
			}
			c.actions = append(c.actions, a)
			i = j
			if p.kind(i) != tComma {
				break
			}
			i++
		}
		clauses = append(clauses, c)
	}
}

// parseProjectionTree parses a projection expression; on failure it returns the
// offending token index.
func parseProjectionTree(toks []token) ([]*pnode, int) {
	p := newParser(toks)
	var paths []*pnode
	i := 0
	for {
		n, j, ok := p.path(i)
		if !ok {
			return nil, p.far
		}
		paths = append(paths, n)
		switch p.kind(j) {
		case tComma:
			i = j + 1
		case tEOF:
			return paths, -1
		default:
			p.fail(j)
			return nil, p.far
		}
	}
}

// DynamoDB reports redundant parentheses from a listener that runs while its ANTLR
// parser builds the tree. When the expression also has a syntax error, the error
// that wins is the one the parser meets first, and the parser only starts building a
// construct once its adaptive prediction has picked an alternative. redundantFirst
// replays a failed parse that way: a deterministic parse whose decisions (the '('
// and operand-start decisions of conditions, and the right-hand side of SET) are
// resolved with the backtracking parser as lookahead. It reports whether a "((x))"
// is completed before the replay fails.

type emuStatus uint8

const (
	emuOK emuStatus = iota
	emuFail
	emuRedundant
)

type emu struct {
	p *parser
	// look runs the lookahead of death. It is shared by every decision, so each
	// rule is parsed once per position and the replay stays linear in the length.
	look *parser
}

func newEmu(toks []token) *emu { return &emu{p: newParser(toks), look: newParser(toks)} }

// redundantFirstCondition reports whether DynamoDB would flag redundant parentheses
// before the syntax error of this condition.
func redundantFirstCondition(toks []token) bool {
	e := newEmu(toks)
	_, _, st := e.or(0)
	return st == emuRedundant
}

// redundantFirstUpdate is redundantFirstCondition for update expressions.
func redundantFirstUpdate(toks []token) bool {
	e := newEmu(toks)
	i := 0
	for {
		switch e.p.kind(i) {
		case tSet, tRemove, tAdd, tDelete:
		default:
			return false
		}
		k := e.p.kind(i)
		i++
		for {
			_, j, ok := e.p.path(i)
			if !ok {
				return false
			}
			switch k {
			case tSet:
				if e.p.kind(j) != tEq {
					return false
				}
				end, _, st := e.setValue(j + 1)
				if st != emuOK {
					return st == emuRedundant
				}
				j = end
			case tAdd, tDelete:
				if e.p.kind(j) != tValue {
					return false
				}
				j++
			}
			i = j
			if e.p.kind(i) != tComma {
				break
			}
			i++
		}
	}
}

// Each emu method returns the end position, whether the construct is a bare
// parenthesized node, and a status.

func (e *emu) or(i int) (int, bool, emuStatus) {
	end, paren, st := e.and(i)
	for st == emuOK && e.p.kind(end) == tOr {
		end, _, st = e.and(end + 1)
		paren = false
	}
	return end, paren, st
}

func (e *emu) and(i int) (int, bool, emuStatus) {
	end, paren, st := e.not(i)
	for st == emuOK && e.p.kind(end) == tAnd {
		end, _, st = e.not(end + 1)
		paren = false
	}
	return end, paren, st
}

func (e *emu) not(i int) (int, bool, emuStatus) {
	if e.p.kind(i) == tNot {
		end, _, st := e.not(i + 1)
		return end, false, st
	}
	return e.primary(i)
}

// alive marks an alternative that does not fail within the lookahead.
const alive = int(^uint(0) >> 1)

// death returns how far an alternative gets: the furthest token a parser failed on
// while trying it, or alive. The cached far values make this the same answer a
// fresh parser would give.
func (e *emu) death(try func(p *parser) bool) int {
	p := e.look
	ok := false
	far := p.within(func() { ok = try(p) })
	if ok {
		return alive
	}
	return far
}

func (e *emu) primary(i int) (int, bool, emuStatus) {
	pcDeath := -1
	if e.p.kind(i) == tLParen {
		pcDeath = e.death(func(p *parser) bool {
			for _, r := range p.or(i + 1) {
				if p.kind(r.end) == tRParen {
					return true
				}
				p.fail(r.end)
			}
			return false
		})
	}
	obDecides := false
	obDeath := e.death(func(p *parser) bool {
		_, end, ok := p.operand(i)
		if !ok {
			return false
		}
		k := p.kind(end)
		switch {
		case isComparator(k) || k == tBetween || k == tIn:
			obDecides = true
			return true
		case p.kind(i) == tIdent && p.kind(i+1) == tLParen:
			return true // function used as a condition
		}
		p.fail(end)
		return false
	})
	if pcDeath > obDeath || pcDeath == alive && !obDecides {
		end, paren, st := e.or(i + 1)
		if st != emuOK {
			return end, false, st
		}
		if e.p.kind(end) != tRParen {
			return end, false, emuFail
		}
		if paren {
			return end, false, emuRedundant
		}
		return end + 1, true, emuOK
	}
	// The comparison, BETWEEN, IN and function alternatives only part at the token
	// after the operand: without a survivor there, prediction fails.
	obAlive := obDeath == alive
	if !obAlive {
		return i, false, emuFail
	}
	end, _, st := e.operand(i)
	if st != emuOK {
		return end, false, st
	}
	switch k := e.p.kind(end); {
	case isComparator(k):
		end, _, st = e.operand(end + 1)
	case k == tBetween:
		end, _, st = e.operand(end + 1)
		if st == emuOK {
			if e.p.kind(end) != tAnd {
				return end, false, emuFail
			}
			end, _, st = e.operand(end + 1)
		}
	case k == tIn:
		if e.p.kind(end+1) != tLParen {
			return end, false, emuFail
		}
		end++
		for {
			end, _, st = e.operand(end + 1)
			if st != emuOK || e.p.kind(end) != tComma {
				break
			}
		}
		if st == emuOK {
			if e.p.kind(end) != tRParen {
				return end, false, emuFail
			}
			end++
		}
	}
	return end, false, st
}

func (e *emu) operand(i int) (int, bool, emuStatus) {
	switch e.p.kind(i) {
	case tIdent:
		if e.p.kind(i+1) == tLParen {
			j := i + 1
			for {
				end, _, st := e.operand(j + 1)
				if st != emuOK {
					return end, false, st
				}
				switch e.p.kind(end) {
				case tComma:
					j = end
					continue
				case tRParen:
					return end + 1, false, emuOK
				}
				return end, false, emuFail
			}
		}
		_, end, ok := e.p.path(i)
		if !ok {
			return end, false, emuFail
		}
		return end, false, emuOK
	case tName:
		_, end, ok := e.p.path(i)
		if !ok {
			return end, false, emuFail
		}
		return end, false, emuOK
	case tValue:
		return i + 1, false, emuOK
	case tLParen:
		end, paren, st := e.operand(i + 1)
		if st != emuOK {
			return end, false, st
		}
		if e.p.kind(end) != tRParen {
			return end, false, emuFail
		}
		if paren {
			return end, false, emuRedundant
		}
		return end + 1, true, emuOK
	}
	return i, false, emuFail
}

func (e *emu) setValue(i int) (int, bool, emuStatus) {
	// '(' setvalue ')' and '(' operand ')' converge on the closing parenthesis, where
	// prediction settles their ambiguity; only "+"/"-" after it selects arithmetic.
	psvOK := false
	if e.p.kind(i) == tLParen {
		_, j, ok := e.p.setValue(i + 1)
		psvOK = ok && e.p.kind(j) == tRParen
	}
	_, opEnd, opOK := e.p.operand(i)
	arith := opOK && (e.p.kind(opEnd) == tPlus || e.p.kind(opEnd) == tMinus)
	if !psvOK && !opOK {
		return i, false, emuFail
	}
	if psvOK && !arith {
		end, paren, st := e.setValue(i + 1)
		if st != emuOK {
			return end, false, st
		}
		if e.p.kind(end) != tRParen {
			return end, false, emuFail
		}
		if paren {
			return end, false, emuRedundant
		}
		return end + 1, true, emuOK
	}
	end, paren, st := e.operand(i)
	if st != emuOK || !arith {
		return end, paren, st
	}
	end, _, st = e.operand(end + 1)
	return end, false, st
}
