// Package expr: evaluation of ConditionExpression and FilterExpression trees against
// an item, and the attribute-value helpers shared with the update and projection
// evaluators (path resolution, ordering, size).

package expr

import (
	"bytes"
	"strings"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Eval evaluates a condition returned by ParseCondition, ParseFilter or
// ParseKeyCondition against item. A nil item is an item that does not exist: every
// path is then absent. Evaluation never fails: an operand that cannot be computed
// (absent path, size of a number, ...) has no value, and every comparison or function
// that needs it is false (so "<>" and NOT of it are true).
func Eval(c Condition, item types.Item) bool {
	switch c := c.(type) {
	case *AndCondition:
		return Eval(c.Left, item) && Eval(c.Right, item)
	case *OrCondition:
		return Eval(c.Left, item) || Eval(c.Right, item)
	case *NotCondition:
		return !Eval(c.Cond, item)
	case *CompareCondition:
		l, lok := evalOperand(c.Left, item)
		r, rok := evalOperand(c.Right, item)
		if c.Op == CmpNE {
			return !(lok && rok && types.Equal(l, r))
		}
		if !lok || !rok {
			return false
		}
		if c.Op == CmpEQ {
			return types.Equal(l, r)
		}
		cmp, ok := compareOrdered(l, r)
		if !ok {
			return false
		}
		switch c.Op {
		case CmpLT:
			return cmp < 0
		case CmpLE:
			return cmp <= 0
		case CmpGT:
			return cmp > 0
		case CmpGE:
			return cmp >= 0
		}
		return false
	case *BetweenCondition:
		v, ok1 := evalOperand(c.Value, item)
		lo, ok2 := evalOperand(c.Low, item)
		hi, ok3 := evalOperand(c.High, item)
		if !ok1 || !ok2 || !ok3 {
			return false
		}
		a, okA := compareOrdered(lo, v)
		b, okB := compareOrdered(v, hi)
		return okA && okB && a <= 0 && b <= 0
	case *InCondition:
		v, ok := evalOperand(c.Value, item)
		if !ok {
			return false
		}
		for _, o := range c.List {
			if w, ok := evalOperand(o, item); ok && types.Equal(v, w) {
				return true
			}
		}
		return false
	case *FuncCondition:
		return evalFunc(c, item)
	}
	return false
}

func evalFunc(c *FuncCondition, item types.Item) bool {
	switch c.Func {
	case FuncAttributeExists:
		_, ok := evalOperand(c.Args[0], item)
		return ok
	case FuncAttributeNotExists:
		_, ok := evalOperand(c.Args[0], item)
		return !ok
	case FuncAttributeType:
		v, ok := evalOperand(c.Args[0], item)
		t, tok := evalOperand(c.Args[1], item)
		return ok && tok && t.Kind == types.KindS && v.Kind.String() == t.S
	case FuncBeginsWith:
		a, ok1 := evalOperand(c.Args[0], item)
		b, ok2 := evalOperand(c.Args[1], item)
		if !ok1 || !ok2 || a.Kind != b.Kind {
			return false
		}
		switch a.Kind {
		case types.KindS:
			return strings.HasPrefix(a.S, b.S)
		case types.KindB:
			return bytes.HasPrefix(a.B, b.B)
		}
		return false
	case FuncContains:
		a, ok1 := evalOperand(c.Args[0], item)
		b, ok2 := evalOperand(c.Args[1], item)
		return ok1 && ok2 && contains(a, b)
	}
	return false
}

// contains is the contains function: substring for S and B, membership for sets
// (element of the matching scalar type) and lists (any element equal to b).
func contains(a, b types.AV) bool {
	switch a.Kind {
	case types.KindS:
		return b.Kind == types.KindS && strings.Contains(a.S, b.S)
	case types.KindB:
		return b.Kind == types.KindB && bytes.Contains(a.B, b.B)
	case types.KindSS:
		if b.Kind != types.KindS {
			return false
		}
		for _, s := range a.SS {
			if s == b.S {
				return true
			}
		}
	case types.KindNS:
		if b.Kind != types.KindN {
			return false
		}
		for _, s := range a.NS {
			if numberEqual(s, b.N) {
				return true
			}
		}
	case types.KindBS:
		if b.Kind != types.KindB {
			return false
		}
		for _, x := range a.BS {
			if bytes.Equal(x, b.B) {
				return true
			}
		}
	case types.KindL:
		for _, x := range a.L {
			if types.Equal(x, b) {
				return true
			}
		}
	}
	return false
}

// evalOperand computes a condition operand. ok is false when it has no value.
func evalOperand(o Operand, item types.Item) (types.AV, bool) {
	switch o := o.(type) {
	case *PathOperand:
		return resolve(item, o.Path)
	case *ValueOperand:
		return o.Value, true
	case *CondOperand:
		return types.Bool(Eval(o.Cond, item)), true
	case *FuncOperand:
		if o.Func != FuncSize {
			return types.AV{}, false
		}
		v, ok := evalOperand(o.Args[0], item)
		if !ok {
			return types.AV{}, false
		}
		n, ok := sizeOf(v)
		if !ok {
			return types.AV{}, false
		}
		return types.N(number.FromInt64(int64(n)).Canonical()), true
	}
	return types.AV{}, false
}

// sizeOf is the size function: UTF-16 code units of an S (what DynamoDB Local
// counts: "é" is 1, "😀" is 2), bytes of a B, elements of a set, L or M. Other types
// have no size.
func sizeOf(v types.AV) (int, bool) {
	switch v.Kind {
	case types.KindS:
		return utf16Len(v.S), true
	case types.KindB:
		return len(v.B), true
	case types.KindSS:
		return len(v.SS), true
	case types.KindNS:
		return len(v.NS), true
	case types.KindBS:
		return len(v.BS), true
	case types.KindL:
		return len(v.L), true
	case types.KindM:
		return len(v.M), true
	}
	return 0, false
}

// resolve returns the value at path p in item, if any.
func resolve(item types.Item, p Path) (types.AV, bool) {
	if item == nil || len(p) == 0 {
		return types.AV{}, false
	}
	cur, ok := item[p[0].Name]
	if !ok {
		return types.AV{}, false
	}
	for _, e := range p[1:] {
		if cur, ok = step(cur, e); !ok {
			return types.AV{}, false
		}
	}
	return cur, true
}

// step descends one path element into v.
func step(v types.AV, e PathElement) (types.AV, bool) {
	if e.IsIndex {
		if v.Kind != types.KindL || e.Index < 0 || e.Index >= len(v.L) {
			return types.AV{}, false
		}
		return v.L[e.Index], true
	}
	if v.Kind != types.KindM {
		return types.AV{}, false
	}
	w, ok := v.M[e.Name]
	return w, ok
}

// compareOrdered orders two values of the same scalar type (S by UTF-8 bytes, which
// is code point order; N numerically; B as unsigned bytes). ok is false for other
// types or mixed types: the comparison is then false.
func compareOrdered(a, b types.AV) (int, bool) {
	if a.Kind != b.Kind {
		return 0, false
	}
	switch a.Kind {
	case types.KindS:
		return strings.Compare(a.S, b.S), true
	case types.KindB:
		return bytes.Compare(a.B, b.B), true
	case types.KindN:
		return compareNumber(a.N, b.N)
	}
	return 0, false
}

// compareNumber compares two number strings exactly. Values built by package types
// are canonical; anything number.Parse rejects is not comparable.
func compareNumber(a, b string) (int, bool) {
	if a == b {
		return 0, true
	}
	x, err := number.Parse(a)
	if err != nil {
		return 0, false
	}
	y, err := number.Parse(b)
	if err != nil {
		return 0, false
	}
	return x.Cmp(y), true
}

func numberEqual(a, b string) bool {
	c, ok := compareNumber(a, b)
	return ok && c == 0
}
