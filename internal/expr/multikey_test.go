package expr

import (
	"fmt"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages for key conditions on an index with HASH h and RANGE a, b, c, d
// (all S), and one with HASH h1, h2 (S) and RANGE r (N): DynamoDB Local's,
// probed 2026-12-21 (the engine's testdata/oracle_mgsi.json replays them end
// to end), but for the count, the missed element, the duplicate and a HASH
// attribute without equality, which are Amazon DynamoDB's (ExtendDB suite).
func TestCheckMultiKeyCondition(t *testing.T) {
	s := func(n string) types.KeyAttr { return types.KeyAttr{Name: n, Kind: types.KindS} }
	idxHash, idxRange := []types.KeyAttr{s("h")}, []types.KeyAttr{s("a"), s("b"), s("c"), s("d")}
	twoHash, twoRange := []types.KeyAttr{s("h1"), s("h2")}, []types.KeyAttr{{Name: "r", Kind: types.KindN}}
	const (
		typeMismatch = "One or more parameter values were invalid: Condition parameter type does not match schema type"
		dup          = "Invalid KeyConditionExpression: KeyConditionExpressions must only contain one condition per key"
	)
	missed := func(name string) string { return "Query condition missed key schema element: " + name }
	countMsg := func(n, max int) string {
		return fmt.Sprintf("The number of query conditions (%d) exceeds the number of key attributes defined in the schema (%d)", n, max)
	}
	rangeMsg := func(missing, at string) string {
		return "RANGE key attributes " + missing + " must have equality conditions specified in the query because a condition is present on key attribute " + at
	}
	hashMsg := func(missing string) string {
		return "HASH key attributes " + missing + " must have equality conditions specified in the query"
	}
	cases := []struct {
		two  bool
		src  string
		nums []string // placeholders bound to N values (the others are S)
		want string   // error message, or "" when accepted
		eq   int      // accepted: number of RANGE conditions
	}{
		{src: "h = :h", want: ""},
		{src: "h = :h AND a = :a AND b = :b", want: "", eq: 2},
		{src: "b = :b AND h = :h AND a = :a", want: "", eq: 2},
		{src: "h = :h AND a = :a AND b = :b AND c > :c", want: "", eq: 3},
		{src: "h = :h AND a = :a AND b = :b AND c = :c AND begins_with(d, :d)", want: "", eq: 4},
		{src: "h > :h", want: hashMsg("h")},
		{src: "a = :a", want: hashMsg("h")},
		{src: "z = :z", want: hashMsg("h")},
		{src: "h > :n", nums: []string{":n"}, want: hashMsg("h")},
		{src: "h = :h AND b = :b", want: rangeMsg("a", "b")},
		{src: "h = :h AND c = :c", want: rangeMsg("a, b", "c")},
		{src: "h = :h AND a > :a AND c = :c", want: rangeMsg("b", "c")},
		{src: "h = :h AND a > :a AND b > :b", want: rangeMsg("a", "b")},
		{src: "h = :h AND a = :a AND b > :b AND c > :c", want: rangeMsg("b", "c")},
		{src: "h = :h AND a > :a AND b = :b AND d = :d", want: rangeMsg("c", "d")},
		{src: "h = :h AND b = :b AND d = :d", want: rangeMsg("a", "b")},
		{src: "h = :h AND a > :a AND b = :b AND c = :c", want: rangeMsg("a", "c")},
		{src: "h = :h AND a > :a AND b > :b AND c = :c", want: rangeMsg("a, b", "c")},
		{src: "h = :h AND a > :a AND b = :b AND c > :c AND d = :d", want: rangeMsg("a, c", "d")},
		{src: "h = :h AND a > :a AND b > :b AND d = :d", want: rangeMsg("c", "d")},
		{src: "h = :h AND z = :z AND b = :b", want: rangeMsg("a", "b")},
		{src: "h = :x AND h = :y", want: dup},
		{src: "h = :h AND a = :a AND a > :x", want: dup},
		{src: "h = :h AND z = :z", want: missed("a")},
		{src: "h = :h AND a > :a AND z = :z", want: missed("b")},
		{src: "h = :h AND PK = :p", nums: []string{":p"}, want: missed("a")},
		{src: "h = :h AND a = :a AND b = :b AND c = :c AND d = :d AND z = :z", want: countMsg(6, 5)},
		{src: "h > :h AND a = :a AND b = :b AND c = :c AND d = :d AND z = :z", want: countMsg(6, 5)},
		{src: "h = :h", nums: []string{":h"}, want: typeMismatch},
		{src: "h = :h AND b = :b", nums: []string{":h"}, want: typeMismatch},
		{src: "h = :h AND z = :z", nums: []string{":h"}, want: typeMismatch},
		{src: "h = :h AND a = :a AND z = :z", nums: []string{":a"}, want: typeMismatch},
		{src: "h = :h AND a > :a AND b = :b", nums: []string{":a"}, want: rangeMsg("a", "b")},
		{src: "h = :h AND c = :c AND a = :a", nums: []string{":a"}, want: rangeMsg("b", "c")},
		{two: true, src: "h1 = :x", want: hashMsg("h2")},
		{two: true, src: "r = :r", nums: []string{":r"}, want: hashMsg("h1, h2")},
		{two: true, src: "h1 = :x AND h2 > :y", want: hashMsg("h2")},
		{two: true, src: "h1 > :x", want: hashMsg("h1, h2")},
		{two: true, src: "h2 > :x", want: hashMsg("h1, h2")},
		{two: true, src: "h1 > :x AND h2 > :y", want: hashMsg("h1, h2")},
		{two: true, src: "h1 = :x AND z = :z AND y = :w", want: hashMsg("h2")},
		{two: true, src: "h1 = :x AND h2 = :y AND z = :z", want: missed("r")},
		{two: true, src: "h1 = :x AND h2 = :y AND r = :r AND z = :z", nums: []string{":r"}, want: countMsg(4, 3)},
		{two: true, src: "h1 = :x AND h2 = :y AND r = :r", want: typeMismatch},
		{two: true, src: "h1 = :x AND h2 = :y AND r = :r", nums: []string{":r"}, want: "", eq: 1},
	}
	for _, c := range cases {
		env := &Env{Values: map[string]types.AV{}}
		for _, p := range []string{":h", ":a", ":b", ":c", ":d", ":x", ":y", ":z", ":p", ":n", ":r", ":w"} {
			env.Values[p] = types.S("v")
		}
		for _, p := range c.nums {
			env.Values[p] = types.N("1")
		}
		cond, err := ParseKeyCondition(c.src, env)
		if err != nil {
			t.Fatalf("%s: %v", c.src, err)
		}
		hash, rng := idxHash, idxRange
		if c.two {
			hash, rng = twoHash, twoRange
		}
		kc, err := CheckMultiKeyCondition(cond, hash, rng)
		got := ""
		if err != nil {
			got = err.(*Error).Message
		}
		if got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.src, got, c.want)
			continue
		}
		if err == nil && (len(kc.Hash) != len(hash) || len(kc.Range) != c.eq) {
			t.Errorf("%s: %d HASH and %d RANGE conditions", c.src, len(kc.Hash), len(kc.Range))
		}
	}
}

func TestMultiKeyConditionMatch(t *testing.T) {
	kc := &MultiKeyCondition{
		Hash: []KeyLeaf{{Name: "h1", Op: KeyEQ, Values: []types.AV{types.S("x")}}, {Name: "h2", Op: KeyEQ, Values: []types.AV{types.N("1")}}},
		Range: []KeyLeaf{{Name: "a", Op: KeyEQ, Values: []types.AV{types.S("a")}},
			{Name: "b", Op: KeyBetween, Values: []types.AV{types.S("b"), types.S("d")}}},
	}
	item := types.Item{"h1": types.S("x"), "h2": types.N("1"), "a": types.S("a"), "b": types.S("c")}
	if !kc.Match(item) {
		t.Fatal("matching item refused")
	}
	for _, change := range []types.Item{{"h2": types.N("2")}, {"a": types.S("b")}, {"b": types.S("e")}, {"h1": types.N("1")}} {
		it := types.Item{}
		for n, v := range item {
			it[n] = v
		}
		for n, v := range change {
			it[n] = v
		}
		if kc.Match(it) {
			t.Errorf("%v matched", change)
		}
	}
	if got := kc.RangeEq(); len(got) != 1 || got[0].S != "a" {
		t.Fatalf("RangeEq = %v", got)
	}
	if l := kc.Last(); l == nil || l.Name != "b" || l.Op != KeyBetween {
		t.Fatalf("Last = %+v", l)
	}
	if hv := kc.HashValues(); len(hv) != 2 || hv[1].N != "1" {
		t.Fatalf("HashValues = %v", hv)
	}
}
