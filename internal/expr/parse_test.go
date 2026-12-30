// Package expr: unit tests complementing the oracle corpus (robustness, Java ordering,
// AST shapes the evaluator relies on).

package expr

import (
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/types"
)

func testEnv() *Env {
	return &Env{
		Names:  map[string]string{"#n": "name", "#d": "a.b"},
		Values: map[string]types.AV{":v": types.S("x"), ":w": types.N("1"), ":l": types.L(types.S("a"))},
	}
}

// TestNoPanic feeds random token soups to every parser.
func TestNoPanic(t *testing.T) {
	atoms := []string{"a", "b", "#n", ":v", ":w", "(", ")", "[", "]", "0", "1", ".", ",", "=", "<>", "<", ">=",
		"AND", "OR", "NOT", "BETWEEN", "IN", "SET", "REMOVE", "ADD", "DELETE", "+", "-", "size", "contains",
		"if_not_exists", "list_append", "attribute_exists", "begins_with", "status", "$", "é", " "}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		var b strings.Builder
		for j := rng.Intn(14); j >= 0; j-- {
			b.WriteString(atoms[rng.Intn(len(atoms))])
			if rng.Intn(2) == 0 {
				b.WriteByte(' ')
			}
		}
		src := b.String()
		_, _ = ParseCondition(src, testEnv())
		_, _ = ParseUpdate(src, testEnv())
		_, _ = ParseProjection(src, testEnv())
		if c, err := ParseKeyCondition(src, testEnv()); err == nil {
			_, _ = CheckKeyCondition(c, types.KeySchema{PartitionKey: "a", PartitionKind: types.KindS, SortKey: "b", SortKind: types.KindN})
		}
	}
}

// TestPathological checks that deeply nested input stays fast.
func TestPathological(t *testing.T) {
	inputs := []string{
		strings.Repeat("(", 1000) + "a = :v" + strings.Repeat(")", 1000),
		strings.Repeat("(", 1000) + "a" + strings.Repeat(")", 1000) + " = :v",
		strings.Repeat("(", 2000),
		strings.Repeat("NOT ", 1000) + "a = :v",
		strings.Repeat("a = :v AND (", 300) + "a = :v" + strings.Repeat(")", 300),
		strings.Repeat("size(", 600) + "a" + strings.Repeat(")", 600) + " = :w",
	}
	for _, in := range inputs {
		start := time.Now()
		_, err := ParseCondition(in, testEnv())
		if err == nil {
			t.Errorf("%.30q: expected an error", in)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("%.30q took %v", in, d)
		}
		start = time.Now()
		_, _ = ParseUpdate("SET a = "+in, testEnv())
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("update %.30q took %v", in, d)
		}
	}
}

func TestJavaOrder(t *testing.T) {
	// Observed on DynamoDB Local (unused ExpressionAttributeValues message).
	// The request sent :v, :w, :b, ... and only :v was used.
	in := []string{":v", ":w", ":b", ":l", ":ss", ":ns", ":m", ":nl", ":bin"}
	want := ":l, :m, :bin, :b, :nl, :ss, :w, :ns"
	var unused []string
	for _, k := range javaOrder(in) {
		if k != ":v" {
			unused = append(unused, k)
		}
	}
	if got := strings.Join(unused, ", "); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if javaCapacity(12) != 16 || javaCapacity(13) != 32 || javaCapacity(25) != 64 {
		t.Error("javaCapacity")
	}
	if javaStringHash("😀") != int32(0xD83D)*31+int32(0xDE00) {
		t.Error("hash of a supplementary character")
	}
}

func TestSyntaxErrorNear(t *testing.T) {
	for _, tc := range []struct{ src, want string }{
		{"a = ", `Syntax error; token: "<EOF>", near: "= "`},
		{"  _a", `Syntax error; token: "_", near: "  _a"`},
		{"a = 3  ", `Syntax error; token: "3", near: "= 3  "`},
		{"😀", `Syntax error; token: "😀", near: "😀"`},
		{"= 😀x", `Syntax error; token: "=", near: "= 😀"`},
		{"a \x00 = b", `Syntax error; token: "", near: "a  ="`},
	} {
		_, err := ParseCondition(tc.src, testEnv())
		if err == nil || err.Error() != "Invalid ConditionExpression: "+tc.want {
			t.Errorf("%q: got %v, want %s", tc.src, err, tc.want)
		}
	}
}

// TestASTShapes pins the node types the evaluator receives.
func TestASTShapes(t *testing.T) {
	c, err := ParseCondition("NOT (#n.x[2] BETWEEN :w AND size(b)) OR contains(#d, :v)", testEnv())
	if err != nil {
		t.Fatal(err)
	}
	or := c.(*OrCondition)
	bt := or.Left.(*NotCondition).Cond.(*BetweenCondition)
	p := bt.Value.(*PathOperand).Path
	if len(p) != 3 || p[0].Name != "name" || p[1].Name != "x" || !p[2].IsIndex || p[2].Index != 2 {
		t.Errorf("path %#v", p)
	}
	if bt.Low.(*ValueOperand).Value.N != "1" || bt.High.(*FuncOperand).Func != FuncSize {
		t.Errorf("between %s", Format(bt))
	}
	fc := or.Right.(*FuncCondition)
	if fc.Func != FuncContains || fc.Args[0].(*PathOperand).Path[0].Name != "a.b" {
		t.Errorf("contains %s", Format(fc))
	}

	env := testEnv()
	u, err := ParseUpdate("REMOVE z SET a = list_append(if_not_exists(a, :l), :l), b = b - :w ADD c :w", env)
	if err != nil {
		t.Fatal(err)
	}
	if got := Format(u); got != `REMOVE z; SET a = (list_append (if_not_exists a :l=L:[S:"a"]) :l=L:[S:"a"]); SET b = (- b :w=N:1); ADD c :w=N:1` {
		t.Errorf("update %s", got)
	}
	if !env.Used.Values[":l"] || !env.Used.Values[":w"] || env.Used.Values[":v"] {
		t.Errorf("usage %v", env.Used.Values)
	}
	if err := env.CheckUnused(); err == nil || err.Error() != "Value provided in ExpressionAttributeNames unused in expressions: keys: {#d, #n}" {
		t.Errorf("unused: %v", err)
	}

	k, err := ParseKeyCondition(":w <= sk AND pk = :v", testEnv())
	if err != nil {
		t.Fatal(err)
	}
	kc, err := CheckKeyCondition(k, types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindN})
	if err != nil {
		t.Fatal(err)
	}
	if kc.PartitionValue.S != "x" || kc.Sort == nil || kc.Sort.Op != KeyGE || kc.Sort.Values[0].N != "1" {
		t.Errorf("key condition %s", Format(kc))
	}
}

func TestValidateEnv(t *testing.T) {
	for _, tc := range []struct {
		env  Env
		want string
	}{
		{Env{Names: map[string]string{}}, "ExpressionAttributeNames must not be empty"},
		{Env{Values: map[string]types.AV{}}, "ExpressionAttributeValues must not be empty"},
		{Env{Names: map[string]string{"#a": "x", "b": "y"}}, `ExpressionAttributeNames contains invalid key: Syntax error; key: "b"`},
		{Env{Names: map[string]string{"#a": ""}}, "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a"},
		{Env{Values: map[string]types.AV{":a-b": types.S("x")}}, `ExpressionAttributeValues contains invalid key: Syntax error; key: ":a-b"`},
		{Env{Names: map[string]string{"#a_1": "x"}, Values: map[string]types.AV{":_": types.S("x")}}, ""},
	} {
		err := tc.env.Validate()
		got := ""
		if err != nil {
			got = err.Error()
		}
		if got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}
