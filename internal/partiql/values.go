package partiql

import (
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of literal values (DynamoDB Local's wording).
const (
	MsgDuplicatesInBag = "Input collection contains duplicates"
	MsgEmptyBag        = "Empty bags are not supported"
	// MsgLiteralPrecision is the precision refusal of a number literal
	// (ExtendDB suite, measured on Amazon DynamoDB; DynamoDB Local gives
	// number.MsgPrecision).
	MsgLiteralPrecision = "Attempting to store more than 38 significant digits in a Number"
	MsgBagTypes         = "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags"
	MsgEmptyPathName    = "Path component cannot be an empty string"
	MsgMissingCompare   = "MISSING must be compared using IS operator"
	MsgParameters       = "Number of parameters in request and statement don't match."
	MsgNestingShort     = "Nesting Levels have exceeded supported limits"
)

// maxValueDepth is the number of lists and maps around a value of a literal
// that refuses it, whatever it is (ExtendDB suite; DynamoDB Local takes one
// more).
const maxValueDepth = 32

// valueCtx reads literal values. A value is read from its root: an INSERT
// attribute value, a SET value or a condition operand. A ? is a value at the
// root only; inside a list, map or bag it is refused.
type valueCtx struct {
	a          *analyzer
	missingMsg bool // MISSING at the root: "MISSING must be compared using IS operator"
}

// vpath is the location of a value under its root, printed "root.k[0]"
// (the real service, ExtendDB suite; DynamoDB Local prints most of them
// "root.k.0", kept by key for reference).
type vpath []vstep

type vstep struct {
	name  string
	index int
	isIdx bool
}

func (p vpath) key() string {
	var b strings.Builder
	b.WriteString("root")
	for _, s := range p {
		b.WriteByte('.')
		if s.isIdx {
			b.WriteString(strconv.Itoa(s.index))
		} else {
			b.WriteString(s.name)
		}
	}
	return b.String()
}

func (p vpath) brackets() string {
	var b strings.Builder
	b.WriteString("root")
	for _, s := range p {
		if s.isIdx {
			b.WriteString("[" + strconv.Itoa(s.index) + "]")
		} else {
			b.WriteString("." + s.name)
		}
	}
	return b.String()
}

func (p vpath) child(name string) vpath {
	return append(append(vpath{}, p...), vstep{name: name})
}

func (p vpath) elem(i int) vpath {
	return append(append(vpath{}, p...), vstep{index: i, isIdx: true})
}

// signedNumber reads a run of + and - signs and parentheses around a number
// literal: the literal, whether a minus is in the run, and whether the run
// negates the number.
func signedNumber(n *Node) (lit *Node, minus, neg, ok bool) {
	for n.Kind == KUnary && (n.Op == "-" || n.Op == "+") {
		if n.Op == "-" {
			minus = true
			neg = !neg
		}
		n = n.Kids[0]
	}
	if n.Kind == KLit && n.Value.Kind == types.KindN {
		return n, minus, neg, true
	}
	return nil, false, false, false
}

// value converts a literal expression to an attribute value. depth counts
// the lists and maps around n.
func (c valueCtx) value(n *Node, path vpath, depth int) (types.AV, error) {
	if depth >= maxValueDepth {
		return types.AV{}, errf("%s under %s", MsgNestingShort, path.brackets())
	}
	switch n.Kind {
	case KLit:
		if n.Value.Kind == types.KindN {
			return c.number(n, false, false, path)
		}
		return n.Value, nil
	case KUnary:
		if lit, minus, neg, ok := signedNumber(n); ok {
			return c.number(lit, minus, neg, path)
		}
		return types.AV{}, errf("Unsupported data type: %s under key %s at %s", n.Op, path.brackets(), n.Pos)
	case KParam:
		if len(path) > 0 {
			return types.AV{}, errf("Unsupported data type: Parameter under key %s at %s", path.brackets(), n.Pos)
		}
		return c.a.param(n)
	case KMissing:
		if len(path) > 0 {
			return types.AV{}, errf("Unsupported data type: LiteralMissing under key %s at %s", path.brackets(), n.Pos)
		}
		if c.missingMsg {
			return types.AV{}, errf(MsgMissingCompare)
		}
		return types.AV{}, errf("Unsupported data type: MISSING under key %s at %s", path.brackets(), n.Pos)
	case KIon:
		return types.AV{}, errf("Ion Literals are not supported: %s under key %s at %s", ionType(n.Text), path.brackets(), n.Pos)
	case KList, KStruct:
		if n.Kind == KStruct {
			return c.structValue(n, path, depth)
		}
		out := make([]types.AV, 0, len(n.Kids))
		for i, k := range n.Kids {
			v, err := c.value(k, path.elem(i), depth+1)
			if err != nil {
				return types.AV{}, err
			}
			out = append(out, v)
		}
		return types.L(out...), nil
	case KBag:
		return c.bag(n, path, depth)
	case KIdent:
		return types.AV{}, errf("Unsupported data type: %s under key %s at %s", nestedKind(path, "Id", n.Name), path.brackets(), n.Pos)
	case KPath:
		return types.AV{}, errf("Unsupported data type: %s under key %s at %s", nestedKind(path, "Path", pathText(n)), path.brackets(), n.Pos)
	case KBinary:
		return types.AV{}, errf("Unsupported data type: %s under key %s at %s", n.Op, path.brackets(), n.OpPos)
	case KCall:
		return types.AV{}, errf("Unsupported data type: %s under key %s at %s", nestedKind(path, "Call", n.Name), path.brackets(), n.Pos)
	}
	return types.AV{}, errf("Unsupported data type: %s under key %s at %s", kindName(n), path.brackets(), n.Pos)
}

// number converts a number literal; minus tells a minus sign is in the run
// of signs before it, neg that the run negates it.
func (c valueCtx) number(n *Node, minus, neg bool, path vpath) (types.AV, error) {
	text := n.Text
	d, err := number.Parse(text)
	if err != nil {
		// A literal names its place (ExtendDB suite, measured on Amazon
		// DynamoDB; DynamoDB Local gives the bare message, as for a
		// parameter).
		msg := err.Error()
		switch msg {
		case number.MsgPrecision:
			msg = MsgLiteralPrecision
		case number.MsgOverflow:
			// One less than for a parameter (measured on 1e2147483646).
			if m, _ := number.Magnitude32(text); m >= math.MaxInt32 {
				msg = number.MsgUnderflow
			}
		}
		return types.AV{}, errf("%s under %s", msg, path.brackets())
	}
	if minus && d.IsZero() && strings.ContainsAny(text, ".eE") {
		return types.AV{}, errf("Negative zero decimal is not supported under key %s at %s", path.brackets(), n.Pos)
	}
	if neg {
		d = d.Neg()
	}
	return types.N(d.Canonical()), nil
}

// structValue converts {...}; its members are under path.
func (c valueCtx) structValue(n *Node, path vpath, depth int) (types.AV, error) {
	m, err := c.members(n, path, depth+1, &n.Pos)
	if err != nil {
		return types.AV{}, err
	}
	return types.M(m), nil
}

// members converts the members of a struct whose values sit at depth.
func (c valueCtx) members(n *Node, path vpath, depth int, brace *Pos) (map[string]types.AV, error) {
	m := make(map[string]types.AV, len(n.Kids)/2)
	where := path.brackets()
	for i := 0; i < len(n.Kids); i += 2 {
		k := n.Kids[i]
		if k.Kind != KLit || k.Value.Kind != types.KindS {
			return nil, errf("Tuple keys must be of type String. Actual type: %s under %s at %s", tupleKeyType(k), where, k.Pos)
		}
		name := k.Value.S
		if _, dup := m[name]; dup {
			at := k.Pos
			if brace != nil {
				at = *brace
			}
			return nil, errf("Duplicate keys in tuple. Key: %s under %s at %s", name, where, at)
		}
		if name == "" {
			return nil, errf(MsgEmptyPathName)
		}
		v, err := c.value(n.Kids[i+1], path.child(name), depth)
		if err != nil {
			return nil, err
		}
		m[name] = v
	}
	return m, nil
}

// item converts the VALUE of an INSERT: each attribute value is a root.
func (c valueCtx) item(n *Node) (types.Item, error) {
	out := make(types.Item, len(n.Kids)/2)
	for i := 0; i < len(n.Kids); i += 2 {
		k := n.Kids[i]
		if k.Kind != KLit || k.Value.Kind != types.KindS {
			return nil, errf("Tuple keys must be of type String. Actual type: %s under root at %s", tupleKeyType(k), k.Pos)
		}
		name := k.Value.S
		if _, dup := out[name]; dup {
			return nil, errf("Duplicate keys in tuple. Key: %s under root at %s", name, k.Pos)
		}
		if name == "" {
			return nil, errf(MsgEmptyPathName)
		}
		v, err := c.value(n.Kids[i+1], nil, 0)
		if err != nil {
			return nil, err
		}
		out[name] = v
	}
	return out, nil
}

// bag converts <<...>> to a string or number set.
func (c valueCtx) bag(n *Node, path vpath, depth int) (types.AV, error) {
	if len(n.Kids) == 0 {
		// No position (ExtendDB suite, measured on Amazon DynamoDB;
		// DynamoDB Local adds " at l:c:n").
		return types.AV{}, errf(MsgEmptyBag)
	}
	var kind types.Kind
	var ss, ns, written []string
	for _, k := range n.Kids {
		if k.Kind == KParam {
			return types.AV{}, errf("%s at %s", MsgBagTypes, k.Pos)
		}
		v, err := c.value(k, path, depth+1)
		if err != nil {
			return types.AV{}, err
		}
		switch v.Kind {
		case types.KindS, types.KindN:
		default:
			return types.AV{}, errf("%s at %s", MsgBagTypes, k.Pos)
		}
		if kind == 0 {
			kind = v.Kind
		} else if kind != v.Kind {
			return types.AV{}, errf(MsgBagTypes)
		}
		if v.Kind == types.KindS {
			ss = append(ss, v.S)
		} else {
			ns = append(ns, v.N)
			if lit, _, neg, ok := signedNumber(k); ok {
				written = append(written, javaDecimal(lit.Text, neg))
			} else {
				written = append(written, v.N)
			}
		}
	}
	// The members are listed in written order (ExtendDB suite, measured on
	// Amazon DynamoDB; DynamoDB Local answers MsgDuplicatesInBag).
	if kind == types.KindS {
		if hasDup(ss) {
			return types.AV{}, errf("One or more parameter values were invalid: Input collection [%s] contains duplicates.", strings.Join(ss, ", "))
		}
		return types.SS(ss...), nil
	}
	if hasDup(ns) {
		return types.AV{}, errf("One or more parameter values were invalid: Input collection [%s] contains duplicates! under %s", strings.Join(written, ", "), path.brackets())
	}
	return types.NS(ns...), nil
}

// javaDecimal prints a number literal (ASCII digits, optional point and
// exponent) as Java's BigDecimal.toString does: the digits as written
// without leading zeros, the scale kept, scientific notation when the scale
// is negative or the adjusted exponent below -6.
func javaDecimal(text string, neg bool) string {
	mant, exp := text, 0
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		mant = text[:i]
		e, err := strconv.Atoi(strings.TrimPrefix(text[i+1:], "+"))
		if err != nil {
			return text
		}
		exp = e
	}
	frac := 0
	if i := strings.IndexByte(mant, '.'); i >= 0 {
		frac = len(mant) - i - 1
		mant = mant[:i] + mant[i+1:]
	}
	coeff := strings.TrimLeft(mant, "0")
	if coeff == "" {
		coeff, neg = "0", false
	}
	scale := frac - exp
	sign := ""
	if neg {
		sign = "-"
	}
	if scale == 0 {
		return sign + coeff
	}
	adjusted := -scale + len(coeff) - 1
	if scale > 0 && adjusted >= -6 {
		if len(coeff) > scale {
			return sign + coeff[:len(coeff)-scale] + "." + coeff[len(coeff)-scale:]
		}
		return sign + "0." + strings.Repeat("0", scale-len(coeff)) + coeff
	}
	s := sign + coeff[:1]
	if len(coeff) > 1 {
		s += "." + coeff[1:]
	}
	s += "E"
	if adjusted > 0 {
		s += "+"
	}
	return s + strconv.Itoa(adjusted)
}

func hasDup(v []string) bool {
	s := append([]string(nil), v...)
	sort.Strings(s)
	for i := 1; i < len(s); i++ {
		if s[i] == s[i-1] {
			return true
		}
	}
	return false
}

func tupleKeyType(n *Node) string {
	switch n.Kind {
	case KLit:
		switch n.Value.Kind {
		case types.KindN:
			if strings.ContainsAny(n.Text, "eE") {
				return "FLOAT"
			}
			if strings.Contains(n.Text, ".") {
				return "DECIMAL"
			}
			return "INT"
		case types.KindBOOL:
			return "BOOL"
		case types.KindNULL:
			return "NULL"
		}
	case KIdent:
		return "Id"
	case KPath:
		return "Path"
	}
	return kindName(n)
}

// nestedKind names a term the service refuses as a value: by what it is
// inside a list, map or bag ("Id", "Path", "Call"), as written at the root
// (ExtendDB suite, measured on Amazon DynamoDB; DynamoDB Local names it as
// written everywhere).
func nestedKind(path vpath, kind, written string) string {
	if len(path) > 0 {
		return kind
	}
	return written
}

// ionType names the Ion type of a backtick literal, as the service's
// message does.
func ionType(text string) string {
	t := strings.TrimSpace(text)
	switch {
	case t == "":
		return "NULL"
	case strings.HasPrefix(t, "{{"):
		return "BLOB"
	case strings.HasPrefix(t, "{"):
		return "STRUCT"
	case strings.HasPrefix(t, "["):
		return "LIST"
	case strings.HasPrefix(t, "("):
		return "SEXP"
	case strings.HasPrefix(t, "\"") || strings.HasPrefix(t, "'''"):
		return "STRING"
	case strings.HasPrefix(t, "'"):
		return "SYMBOL"
	case t == "true" || t == "false":
		return "BOOL"
	case strings.HasPrefix(t, "null"):
		return "NULL"
	}
	if t[0] == '-' || t[0] == '+' || (t[0] >= '0' && t[0] <= '9') {
		switch {
		case strings.Count(t, "-") >= 2 || strings.Contains(t, "T"):
			return "TIMESTAMP"
		case strings.ContainsAny(t, "eE") && !strings.HasPrefix(strings.ToLower(t), "0x"):
			return "FLOAT"
		case strings.ContainsAny(t, ".dD"):
			return "DECIMAL"
		}
		return "INT"
	}
	return "SYMBOL"
}

// kindName names a node in "Unsupported data type" messages.
func kindName(n *Node) string {
	switch n.Kind {
	case KSelect:
		return "Select"
	case KOther:
		return n.Name
	case KIs:
		return "is"
	case KIn:
		return "in"
	case KBetween:
		return "between"
	case KUnary:
		return n.Op
	}
	return "expression"
}

// pathText prints a path as written (a.b[1]).
func pathText(n *Node) string {
	if n.Kind == KIdent {
		return n.Name
	}
	if n.Kind != KPath {
		return kindName(n)
	}
	var b strings.Builder
	b.WriteString(pathText(n.Kids[0]))
	for _, s := range n.Steps {
		switch {
		case s.Wildcard:
			b.WriteString(".*")
		case s.Bracket != nil:
			b.WriteByte('[')
			if s.Bracket.Kind == KLit && s.Bracket.Value.Kind == types.KindN {
				b.WriteString(s.Bracket.Text)
			} else if s.Bracket.Kind == KLit && s.Bracket.Value.Kind == types.KindS {
				b.WriteString("'" + s.Bracket.Value.S + "'")
			} else {
				b.WriteString("?")
			}
			b.WriteByte(']')
		default:
			b.WriteByte('.')
			b.WriteString(s.Name)
		}
	}
	return b.String()
}
