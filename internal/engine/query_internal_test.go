package engine

import (
	"testing"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// expr.KeyOp and keys.SortOp are declared separately: the conversion is an
// explicit switch, checked operator by operator, and against the ranges it
// produces.
func TestSortOpConversion(t *testing.T) {
	want := map[expr.KeyOp]keys.SortOp{
		expr.KeyEQ:         keys.SortEQ,
		expr.KeyLT:         keys.SortLT,
		expr.KeyLE:         keys.SortLE,
		expr.KeyGT:         keys.SortGT,
		expr.KeyGE:         keys.SortGE,
		expr.KeyBetween:    keys.SortBetween,
		expr.KeyBeginsWith: keys.SortBeginsWith,
	}
	if len(want) != 7 {
		t.Fatal("seven operators")
	}
	for k, w := range want {
		got, err := sortOp(k)
		if err != nil || got != w {
			t.Errorf("sortOp(%v) = %v, %v; want %v", k, got, err, w)
		}
	}
	if _, err := sortOp(0); err == nil {
		t.Error("sortOp(0) succeeded")
	}
	if _, err := sortOp(expr.KeyBeginsWith + 1); err == nil {
		t.Error("sortOp(8) succeeded")
	}

	// The range of every operator holds exactly the sort keys the
	// condition matches.
	prefix := []byte("T\x01p")
	values := []types.AV{types.S(""), types.S("a"), types.S("ab"), types.S("abc"), types.S("b"), types.S("b\x00"), types.S("ba"), types.S("é")}
	enc := func(v types.AV) []byte {
		k, err := keys.AppendKeyValue(append([]byte(nil), prefix...), v)
		if err != nil {
			t.Fatal(err)
		}
		return append(k, 0x14) // a chunk number follows the sort key
	}
	for op := expr.KeyEQ; op <= expr.KeyBeginsWith; op++ {
		for _, v := range values[1:] {
			cond := &expr.SortKeyCondition{Name: "sk", Op: op, Values: []types.AV{v}}
			if op == expr.KeyBetween {
				cond.Values = []types.AV{v, types.S("b")}
			}
			so, err := sortOp(op)
			if err != nil {
				t.Fatal(err)
			}
			lo, hi := cond.Bounds()
			b, e, err := keys.SortKeyRange(prefix, so, lo, hi)
			if err != nil {
				t.Fatal(err)
			}
			for _, x := range values[1:] {
				k := enc(x)
				in := string(k) >= string(b) && string(k) < string(e)
				if in != cond.Match(x) {
					t.Errorf("%v %q: key %q in range %v, Match %v", op, v.S, x.S, in, cond.Match(x))
				}
			}
		}
	}
}
