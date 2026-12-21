// Package expr: robustness tests of the evaluators: every expression the parsers
// accept in the oracle corpora runs against random items without panicking, never
// modifies its inputs, and returns results that share no memory with them.

package expr

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

var randNames = append(strings.Split("abcdefghijklmnopqrstuvwxyz", ""), "status", "a.b", "é", "zz", "q")

func randAV(r *rand.Rand, d int) types.AV {
	k := r.Intn(10)
	if d > 3 && k >= 8 {
		k = r.Intn(8)
	}
	switch k {
	case 0:
		return types.S([]string{"", "a", "abc", "é", "😀", "x"}[r.Intn(6)])
	case 1:
		return types.N([]string{"0", "1", "-1.5", "1E+125", "99999999999999999999999999999999999999"}[r.Intn(5)])
	case 2:
		return types.B([][]byte{{}, {1}, {1, 2}, {0xff}}[r.Intn(4)])
	case 3:
		return types.SS([][]string{{"a"}, {"a", "b"}, {"x", "y", "z"}}[r.Intn(3)]...)
	case 4:
		return types.NS([][]string{{"1"}, {"1", "2"}, {"-3"}}[r.Intn(3)]...)
	case 5:
		return types.BS([][][]byte{{{1}}, {{1}, {2}}}[r.Intn(2)]...)
	case 6:
		return types.Bool(r.Intn(2) == 0)
	case 7:
		return types.Null()
	case 8:
		n := r.Intn(4)
		l := make([]types.AV, n)
		for i := range l {
			l[i] = randAV(r, d+1)
		}
		return types.L(l...)
	default:
		m := map[string]types.AV{}
		for i := r.Intn(4); i > 0; i-- {
			m[randNames[r.Intn(len(randNames))]] = randAV(r, d+1)
		}
		return types.M(m)
	}
}

func randItem(r *rand.Rand) types.Item {
	it := types.Item{"pk": types.S("k"), "sk": types.N("1")}
	for _, n := range randNames {
		if r.Intn(3) > 0 {
			it[n] = randAV(r, 0)
		}
	}
	return it
}

// scribble overwrites every map and slice reachable from it, to detect aliasing.
func scribble(it types.Item) {
	for k, v := range it {
		it[k] = scribbleAV(v)
	}
}

func scribbleAV(v types.AV) types.AV {
	for i := range v.B {
		v.B[i] ^= 0x5a
	}
	for i := range v.SS {
		v.SS[i] = "scribbled"
	}
	for i := range v.NS {
		v.NS[i] = "42"
	}
	for _, b := range v.BS {
		for i := range b {
			b[i] ^= 0x5a
		}
	}
	for i := range v.L {
		v.L[i] = scribbleAV(v.L[i])
	}
	for k, x := range v.M {
		v.M[k] = scribbleAV(x)
	}
	return v
}

func cloneValues(m map[string]types.AV) map[string]types.AV {
	out := map[string]types.AV{}
	for k, v := range m {
		out[k] = types.Clone(v)
	}
	return out
}

func sameValues(a, b map[string]types.AV) bool {
	return types.EqualItems(types.Item(a), types.Item(b))
}

func TestEvaluatorsOnOracleCorpus(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	var cases []oracleCase
	cases = append(cases, loadOracle(t, "testdata/oracle.json")...)
	cases = append(cases, loadOracle(t, "testdata/fuzz.json")...)
	ran := 0
	for _, c := range cases {
		env := &Env{}
		if c.hasNames {
			env.Names = map[string]string{}
			for _, kv := range c.Names {
				env.Names[kv[0]] = kv[1]
			}
		}
		if c.hasValues {
			env.Values = map[string]types.AV{}
			for _, kv := range c.Values {
				var k string
				mustJSON(t, kv[0], &k)
				env.Values[k] = decodeAV(t, kv[1])
			}
		}
		ks := schemas[c.Table]
		for i := 0; i < 3; i++ {
			item := randItem(r)
			if i == 0 {
				item = nil
			}
			snapshot := types.CloneItem(item)
			values := cloneValues(env.Values)
			switch c.Op {
			case "cond", "filter":
				cond, err := ParseCondition(c.Expr, env)
				if err != nil {
					continue
				}
				_ = Eval(cond, item)
			case "update":
				u, err := ParseUpdate(c.Expr, env)
				if err != nil || CheckUpdateKeys(u, ks) != nil {
					continue
				}
				old := item
				if old == nil {
					old = types.Item{"pk": types.S("k"), "sk": types.N("1")}
					snapshot = types.CloneItem(old)
				}
				out, err := u.ApplyUpdate(old, ks)
				if err == nil {
					_ = u.ReturnedAttributes(out)
					scribble(out)
				}
				ret := u.ReturnedAttributes(old)
				scribble(ret)
				item = old
			case "proj":
				p, err := ParseProjection(c.Expr, env)
				if err != nil {
					continue
				}
				scribble(p.Apply(item))
			case "key":
				cond, err := ParseKeyCondition(c.Expr, env)
				if err != nil {
					continue
				}
				kc, err := CheckKeyCondition(cond, ks)
				if err != nil {
					continue
				}
				_ = kc.Match(item)
				_ = Eval(cond, item)
			}
			ran++
			if !types.EqualItems(item, snapshot) {
				t.Fatalf("%s %q modified its input item", c.Op, c.Expr)
			}
			if !sameValues(env.Values, values) {
				t.Fatalf("%s %q: the result aliases ExpressionAttributeValues", c.Op, c.Expr)
			}
		}
	}
	if ran < 3000 {
		t.Fatalf("only %d evaluations ran", ran)
	}
	t.Logf("%d evaluations", ran)
}

func TestKeyConditionBounds(t *testing.T) {
	env := &Env{Values: map[string]types.AV{":p": types.S("x"), ":a": types.N("1"), ":b": types.N("5")}}
	ks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindN}
	for _, tc := range []struct {
		src    string
		op     KeyOp
		v, v2  string
		in     []string
		notIn  []string
		hasSrt bool
	}{
		{"pk = :p AND sk BETWEEN :a AND :b", KeyBetween, "1", "5", []string{"1", "3", "5"}, []string{"0.5", "6"}, true},
		{"pk = :p AND :a < sk", KeyGT, "1", "", []string{"1.5", "100"}, []string{"1", "-1"}, true},
		{"pk = :p AND sk <= :b", KeyLE, "5", "", []string{"5", "-1"}, []string{"5.01"}, true},
		{"pk = :p", 0, "", "", nil, nil, false},
	} {
		cond, err := ParseKeyCondition(tc.src, env)
		if err != nil {
			t.Fatal(err)
		}
		kc, err := CheckKeyCondition(cond, ks)
		if err != nil {
			t.Fatal(err)
		}
		if (kc.Sort != nil) != tc.hasSrt {
			t.Fatalf("%s: sort condition %v", tc.src, kc.Sort)
		}
		if !types.Equal(kc.PartitionValue, types.S("x")) {
			t.Fatalf("%s: partition value %v", tc.src, kc.PartitionValue)
		}
		if kc.Sort == nil {
			continue
		}
		v, v2 := kc.Sort.Bounds()
		if kc.Sort.Op != tc.op || v.N != tc.v || v2.N != tc.v2 {
			t.Errorf("%s: %v %v %v", tc.src, kc.Sort.Op, v, v2)
		}
		for _, n := range tc.in {
			if !kc.Match(types.Item{"pk": types.S("x"), "sk": types.N(n)}) {
				t.Errorf("%s: %s should match", tc.src, n)
			}
		}
		for _, n := range tc.notIn {
			if kc.Match(types.Item{"pk": types.S("x"), "sk": types.N(n)}) {
				t.Errorf("%s: %s should not match", tc.src, n)
			}
		}
		if kc.Match(types.Item{"pk": types.S("y"), "sk": types.N(tc.v)}) || kc.Match(nil) {
			t.Errorf("%s: matches another partition", tc.src)
		}
	}
}
