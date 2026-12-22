// Package expr: deterministic text form of the AST, for debugging and golden tests.

package expr

import (
	"encoding/base64"
	"sort"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

// String prints the path in expression syntax: a.b[3].c. Names that are not plain
// identifiers are quoted ("my attr").
func (p Path) String() string {
	var b strings.Builder
	for i, e := range p {
		switch {
		case e.IsIndex:
			b.WriteString("[" + strconv.Itoa(e.Index) + "]")
		default:
			if i > 0 {
				b.WriteByte('.')
			}
			if plainName(e.Name) {
				b.WriteString(e.Name)
			} else {
				b.WriteString(strconv.Quote(e.Name))
			}
		}
	}
	return b.String()
}

func plainName(s string) bool {
	if s == "" || !isLetter(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isWord(s[i]) {
			return false
		}
	}
	return true
}

// Format returns a deterministic, S-expression-like text form of a Condition, an
// Operand, an *Update, a *Projection, a *KeyCondition or a Path.
func Format(x any) string {
	var b strings.Builder
	format(&b, x)
	return b.String()
}

func format(b *strings.Builder, x any) {
	list := func(head string, items ...any) {
		b.WriteString("(" + head)
		for _, it := range items {
			b.WriteByte(' ')
			format(b, it)
		}
		b.WriteByte(')')
	}
	switch x := x.(type) {
	case Path:
		b.WriteString(x.String())
	case *PathOperand:
		b.WriteString(x.Path.String())
	case *ValueOperand:
		b.WriteString(x.Placeholder + "=")
		formatAV(b, x.Value)
	case *FuncOperand:
		list(x.Func.String(), operandsAny(x.Args)...)
	case *ArithOperand:
		list(x.Op.String(), x.Left, x.Right)
	case *CondOperand:
		format(b, x.Cond)
	case *AndCondition:
		list("AND", x.Left, x.Right)
	case *OrCondition:
		list("OR", x.Left, x.Right)
	case *NotCondition:
		list("NOT", x.Cond)
	case *CompareCondition:
		list(x.Op.String(), x.Left, x.Right)
	case *BetweenCondition:
		list("BETWEEN", x.Value, x.Low, x.High)
	case *InCondition:
		list("IN", append([]any{x.Value}, operandsAny(x.List)...)...)
	case *FuncCondition:
		list(x.Func.String(), operandsAny(x.Args)...)
	case *Update:
		for i, a := range x.Actions {
			if i > 0 {
				b.WriteString("; ")
			}
			b.WriteString(a.Kind.String() + " " + a.Path.String())
			if a.Value != nil {
				if a.Kind == ActionSet {
					b.WriteString(" =")
				}
				b.WriteByte(' ')
				format(b, a.Value)
			}
		}
	case *Projection:
		for i, p := range x.Paths {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(p.String())
		}
	case *KeyCondition:
		b.WriteString(x.PartitionKey + " = ")
		formatAV(b, x.PartitionValue)
		if s := x.Sort; s != nil {
			b.WriteString("; " + s.Name + " " + s.Op.String())
			for _, v := range s.Values {
				b.WriteByte(' ')
				formatAV(b, v)
			}
		}
	case nil:
		b.WriteString("<nil>")
	default:
		b.WriteString("<?>")
	}
}

func operandsAny(ops []Operand) []any {
	out := make([]any, len(ops))
	for i, o := range ops {
		out[i] = o
	}
	return out
}

// formatAV prints a value as TYPE:content, maps with sorted keys.
func formatAV(b *strings.Builder, v types.AV) {
	b.WriteString(v.Kind.String())
	switch v.Kind {
	case types.KindS:
		b.WriteString(":" + strconv.Quote(v.S))
	case types.KindN:
		b.WriteString(":" + v.N)
	case types.KindB:
		b.WriteString(":" + base64.StdEncoding.EncodeToString(v.B))
	case types.KindSS:
		qs := make([]string, len(v.SS))
		for i, s := range v.SS {
			qs[i] = strconv.Quote(s)
		}
		b.WriteString(":[" + strings.Join(qs, ",") + "]")
	case types.KindNS:
		b.WriteString(":[" + strings.Join(v.NS, ",") + "]")
	case types.KindBS:
		qs := make([]string, len(v.BS))
		for i, s := range v.BS {
			qs[i] = base64.StdEncoding.EncodeToString(s)
		}
		b.WriteString(":[" + strings.Join(qs, ",") + "]")
	case types.KindBOOL:
		b.WriteString(":" + strconv.FormatBool(v.BOOL))
	case types.KindL:
		b.WriteString(":[")
		for i, e := range v.L {
			if i > 0 {
				b.WriteByte(',')
			}
			formatAV(b, e)
		}
		b.WriteByte(']')
	case types.KindM:
		keys := make([]string, 0, len(v.M))
		for k := range v.M {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteString(":{")
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Quote(k) + ":")
			formatAV(b, v.M[k])
		}
		b.WriteByte('}')
	}
}
