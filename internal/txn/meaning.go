package txn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strconv"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// What a ClientRequestToken compares (doc.go, "ClientRequestToken"): the
// members of a transaction by what they do, not by how the request writes
// them. A member is written in one canonical form, with every length ahead of
// its bytes, so that two forms are equal only for the same member; the token
// record keeps their SHA-256.

// identity is what a token binds: a request matches the record of another
// when they have the same meaning.
type identity struct {
	// raw is the hash of the request as written (RequestHash). The versions
	// before meaning only stored and compared this one: a record without a
	// meaning is still compared by it, and it is still written for them.
	raw     []byte
	meaning []byte
}

// matches reports whether the request bound to the token is this one.
func (id identity) matches(rec *outcome) bool {
	if len(rec.Meaning) > 0 && len(id.meaning) > 0 {
		return bytes.Equal(rec.Meaning, id.meaning)
	}
	return bytes.Equal(rec.Hash, id.raw)
}

// writeIdentity is the identity of a TransactWriteItems request whose
// expressions are parsed. The two Return members are part of it, an absent
// one being NONE.
func writeIdentity(raw []byte, in *api.TransactWriteItemsInput, acts []*action) identity {
	var m meaning
	m.returns(in.ReturnConsumedCapacity, in.ReturnItemCollectionMetrics)
	for _, a := range acts {
		table := ""
		if a.tableName != nil {
			table = *a.tableName
		}
		old := a.onFail != nil && *a.onFail == api.ReturnValuesOnConditionCheckFailureAllOld
		m.member(a.kind, table, a.key, a.condTree, a.updateTree, old)
	}
	return identity{raw: raw, meaning: m.sum()}
}

// meaning builds the canonical form.
type meaning struct {
	b []byte
	// written tells how a PartiQL condition compared with TRUE or FALSE was
	// written (Prepared.Written); nil for expressions.
	written func(expr.Condition) (inner expr.Condition, comparisons string)
	// left keeps the AND and OR chains as they are nested. The chains of an
	// expression nest from the right instead, as the service compares them.
	left bool
}

func (m *meaning) sum() []byte {
	h := sha256.Sum256(m.b)
	return h[:]
}

func (m *meaning) tag(c byte)  { m.b = append(m.b, c) }
func (m *meaning) count(n int) { m.b = binary.AppendUvarint(m.b, uint64(n)) }

func (m *meaning) str(s string) {
	m.count(len(s))
	m.b = append(m.b, s...)
}

func (m *meaning) flag(v bool) {
	if v {
		m.tag(1)
	} else {
		m.tag(0)
	}
}

func (m *meaning) returns(c *api.ReturnConsumedCapacity, s *api.ReturnItemCollectionMetrics) {
	capacity, metrics := api.ReturnConsumedCapacityNone, api.ReturnItemCollectionMetricsNone
	if c != nil {
		capacity = *c
	}
	if s != nil {
		metrics = *s
	}
	m.str(string(capacity))
	m.str(string(metrics))
}

// member writes one member. key is the whole item of a Put.
func (m *meaning) member(kind engine.WriteKind, table string, key types.Item, cond expr.Condition, u *expr.Update, returnOld bool) {
	m.count(int(kind))
	m.str(table)
	m.item(key)
	m.flag(returnOld)
	m.flag(cond != nil)
	if cond != nil {
		m.cond(cond)
	}
	m.flag(u != nil)
	if u != nil {
		m.update(u)
	}
}

func (m *meaning) item(it map[string]types.AV) {
	names := make([]string, 0, len(it))
	for n := range it {
		names = append(names, n)
	}
	slices.Sort(names)
	m.count(len(names))
	for _, n := range names {
		m.str(n)
		m.value(it[n])
	}
}

// value writes a value; numbers are canonical, the members of a set sorted.
func (m *meaning) value(v types.AV) {
	m.str(v.Kind.String())
	switch v.Kind {
	case types.KindS:
		m.str(v.S)
	case types.KindN:
		m.str(v.N)
	case types.KindB:
		m.str(string(v.B))
	case types.KindBOOL, types.KindNULL:
		m.flag(v.BOOL)
	case types.KindSS:
		m.set(slices.Clone(v.SS))
	case types.KindNS:
		m.set(slices.Clone(v.NS))
	case types.KindBS:
		s := make([]string, len(v.BS))
		for i, b := range v.BS {
			s[i] = string(b)
		}
		m.set(s)
	case types.KindL:
		m.count(len(v.L))
		for _, e := range v.L {
			m.value(e)
		}
	case types.KindM:
		m.item(v.M)
	}
}

func (m *meaning) set(s []string) {
	slices.Sort(s)
	m.count(len(s))
	for _, e := range s {
		m.str(e)
	}
}

func (m *meaning) path(p expr.Path) {
	m.count(len(p))
	for _, e := range p {
		if e.IsIndex {
			m.tag('i')
			m.str(strconv.Itoa(e.Index))
		} else {
			m.tag('n')
			m.str(e.Name)
		}
	}
}

// update writes the actions in an order of their own: they all read the item
// as it was, and no two of them touch one path.
func (m *meaning) update(u *expr.Update) {
	acts := make([]string, len(u.Actions))
	for i, a := range u.Actions {
		am := meaning{written: m.written, left: m.left}
		am.count(int(a.Kind))
		am.path(a.Path)
		am.flag(a.Value != nil)
		if a.Value != nil {
			am.operand(a.Value)
		}
		acts[i] = string(am.b)
	}
	m.set(acts)
}

func (m *meaning) operands(os []expr.Operand) {
	m.count(len(os))
	for _, o := range os {
		m.operand(o)
	}
}

func (m *meaning) operand(o expr.Operand) {
	switch o := o.(type) {
	case *expr.PathOperand:
		m.tag('p')
		m.path(o.Path)
	case *expr.ValueOperand:
		m.tag('v')
		m.value(o.Value)
	case *expr.FuncOperand:
		m.tag('f')
		m.count(int(o.Func))
		m.operands(o.Args)
	case *expr.ArithOperand:
		m.tag('a')
		m.count(int(o.Op))
		m.operand(o.Left)
		m.operand(o.Right)
	case *expr.CondOperand:
		m.tag('c')
		m.cond(o.Cond)
	default:
		panic("txn: unknown operand")
	}
}

func (m *meaning) cond(c expr.Condition) {
	if m.written != nil {
		if inner, cmp := m.written(c); cmp != "" {
			m.tag('=')
			m.str(cmp)
			if inner != c {
				m.cond(inner)
				return
			}
		}
	}
	switch c := c.(type) {
	case *expr.AndCondition:
		m.chain('&', c)
	case *expr.OrCondition:
		m.chain('|', c)
	case *expr.NotCondition:
		m.tag('!')
		m.cond(c.Cond)
	case *expr.CompareCondition:
		m.tag('<')
		m.count(int(c.Op))
		m.operand(c.Left)
		m.operand(c.Right)
	case *expr.BetweenCondition:
		m.tag('b')
		m.operand(c.Value)
		m.operand(c.Low)
		m.operand(c.High)
	case *expr.InCondition:
		m.tag('i')
		m.operand(c.Value)
		m.operands(c.List)
	case *expr.FuncCondition:
		m.tag('f')
		m.count(int(c.Func))
		m.operands(c.Args)
	default:
		panic("txn: unknown condition")
	}
}

// chain writes an AND or an OR and the terms it joins: x (y z), each AND and
// OR being a node with two terms.
func (m *meaning) chain(tag byte, c expr.Condition) {
	terms := m.terms(tag, c, nil)
	for i, t := range terms {
		if i < len(terms)-1 {
			m.tag(tag)
		}
		m.cond(t)
	}
}

// terms are the terms of the chain c is the last node of. Parentheses end a
// chain, but around its last terms they change nothing: a AND (b AND c) is
// a AND b AND c, both nested from the right.
func (m *meaning) terms(tag byte, c expr.Condition, first []expr.Condition) []expr.Condition {
	l, r := sides(c)
	if lt, ok := chained(tag, l); !m.left && ok && !lt {
		first = m.terms(tag, l, first)
	} else {
		first = append(first, l)
	}
	return append(first, r)
}

func sides(c expr.Condition) (l, r expr.Condition) {
	if a, ok := c.(*expr.AndCondition); ok {
		return a.Left, a.Right
	}
	o := c.(*expr.OrCondition)
	return o.Left, o.Right
}

// chained reports whether c is of the kind tag joins, and is in parentheses.
func chained(tag byte, c expr.Condition) (grouped, ok bool) {
	switch c := c.(type) {
	case *expr.AndCondition:
		return c.Grouped, tag == '&'
	case *expr.OrCondition:
		return c.Grouped, tag == '|'
	}
	return false, false
}
