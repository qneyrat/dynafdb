// Package expr: replays the DynamoDB Local corpus (testdata/oracle.json, written by
// tmp/expr/corpus.py) and checks every error message and every successful parse.

package expr

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/servicetest"
	"github.com/qneyrat/dynafdb/internal/types"
)

var update = flag.Bool("update", false, "rewrite testdata/valid.golden")

type oracleCase struct {
	Op     string              `json:"op"`
	Table  string              `json:"table"`
	Expr   string              `json:"expr"`
	Cond   string              `json:"cond"`
	Filter string              `json:"filter"`
	Proj   string              `json:"proj"`
	Names  [][2]string         `json:"names"`
	Values [][]json.RawMessage `json:"values"`
	Result struct {
		OK    bool   `json:"ok"`
		Code  string `json:"code"`
		Error string `json:"error"`
	} `json:"result"`
	// hasNames/hasValues tell an absent map from an empty one.
	hasNames, hasValues bool
}

func loadOracle(t *testing.T, path string) []oracleCase {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cases []oracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	var probe []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatal(err)
	}
	for i := range cases {
		_, cases[i].hasNames = probe[i]["names"]
		_, cases[i].hasValues = probe[i]["values"]
	}
	return cases
}

// decodeAV decodes DynamoDB JSON. Numbers are kept as sent (package number is not
// involved), which is what DynamoDB Local echoes in its messages.
func decodeAV(t *testing.T, raw json.RawMessage) types.AV {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for k, v := range m {
		switch k {
		case "S":
			var s string
			mustJSON(t, v, &s)
			return types.S(s)
		case "N":
			var s string
			mustJSON(t, v, &s)
			return types.N(s)
		case "B":
			// corpus.py hands these base64 strings to boto3 as str, which sends their
			// characters as the bytes: "AQ==" reached DynamoDB Local as 4 bytes.
			var s string
			mustJSON(t, v, &s)
			return types.B([]byte(s))
		case "SS":
			var s []string
			mustJSON(t, v, &s)
			return types.SS(s...)
		case "NS":
			var s []string
			mustJSON(t, v, &s)
			return types.NS(s...)
		case "BS":
			var s []string
			mustJSON(t, v, &s)
			var bs [][]byte
			for _, x := range s {
				bs = append(bs, []byte(x)) // see "B"
			}
			return types.BS(bs...)
		case "BOOL":
			var b bool
			mustJSON(t, v, &b)
			return types.Bool(b)
		case "NULL":
			return types.Null()
		case "L":
			var l []json.RawMessage
			mustJSON(t, v, &l)
			var out []types.AV
			for _, x := range l {
				out = append(out, decodeAV(t, x))
			}
			return types.L(out...)
		case "M":
			var mm map[string]json.RawMessage
			mustJSON(t, v, &mm)
			out := map[string]types.AV{}
			for kk, x := range mm {
				out[kk] = decodeAV(t, x)
			}
			return types.M(out)
		}
	}
	t.Fatalf("bad attribute value %s", raw)
	return types.AV{}
}

func mustJSON(t *testing.T, raw json.RawMessage, v any) {
	t.Helper()
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatal(err)
	}
}

var schemas = map[string]types.KeySchema{
	"hash":   {PartitionKey: "pk", PartitionKind: types.KindS},
	"range":  {PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindN},
	"srange": {PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindS},
	"brange": {PartitionKey: "pk", PartitionKind: types.KindN, SortKey: "sk", SortKind: types.KindB},
}

// runCase reproduces the order in which DynamoDB processes the expressions of each
// operation, and returns the first error and a text form of what was parsed.
func runCase(t *testing.T, c oracleCase) (string, error) {
	env := &Env{ReportSize: true} // DynamoDB Local always gives the size
	if c.hasNames {
		env.Names = map[string]string{}
		env.NameKeys = []string{}
		for _, kv := range c.Names {
			env.Names[kv[0]] = kv[1]
			env.NameKeys = append(env.NameKeys, kv[0])
		}
	}
	if c.hasValues {
		env.Values = map[string]types.AV{}
		env.ValueKeys = []string{}
		for _, kv := range c.Values {
			var k string
			mustJSON(t, kv[0], &k)
			env.Values[k] = decodeAV(t, kv[1])
			env.ValueKeys = append(env.ValueKeys, k)
		}
	}
	if err := env.Validate(); err != nil {
		return "", err
	}
	var parts []string
	// after lists, in DynamoDB's order, what is checked against the key schema once the
	// unused placeholder check has passed.
	var after []any
	ks := schemas[c.Table]
	switch c.Op {
	case "cond", "filter":
		parse := ParseCondition
		if c.Op == "filter" {
			parse = ParseFilter
		}
		cond, err := parse(c.Expr, env)
		if err != nil {
			return "", err
		}
		parts = append(parts, Format(cond))
		after = []any{cond}
	case "update":
		u, err := ParseUpdate(c.Expr, env)
		if err != nil {
			return "", err
		}
		parts = append(parts, Format(u))
		if c.Cond != "" {
			cond, err := ParseCondition(c.Cond, env)
			if err != nil {
				return "", err
			}
			parts = append(parts, "if "+Format(cond))
			after = append(after, cond)
		}
		after = append(after, updateKeys{u}, u)
	case "proj":
		p, err := ParseProjection(c.Expr, env)
		if err != nil {
			return "", err
		}
		parts = append(parts, Format(p))
		after = []any{p}
	case "key":
		if c.Filter != "" {
			f, err := ParseFilter(c.Filter, env)
			if err != nil {
				return "", err
			}
			parts = append(parts, "filter "+Format(f))
			after = append(after, f)
		}
		// The order of the engine's Query.
		cond, err := ParseKeyCondition(c.Expr, env)
		if err != nil {
			return "", err
		}
		leaves, err := KeyLeaves(cond)
		if err != nil {
			return "", err
		}
		if c.Proj != "" {
			p, err := ParseProjection(c.Proj, env)
			if err != nil {
				return "", err
			}
			parts = append(parts, "proj "+Format(p))
			after = append(after, p)
		}
		if err := env.CheckUnused(); err != nil {
			return "", err
		}
		kc, err := CheckKeyLeaves(leaves, ks)
		if err != nil {
			return "", err
		}
		if err := checkAfter(after, ks); err != nil {
			return "", err
		}
		parts = append([]string{Format(kc)}, parts...)
	default:
		t.Fatalf("unknown op %q", c.Op)
	}
	if err := env.CheckUnused(); err != nil {
		return "", err
	}
	if c.Op != "key" {
		if err := checkAfter(after, ks); err != nil {
			return "", err
		}
	}
	return strings.Join(parts, " | "), nil
}

type updateKeys struct{ u *Update }

func checkAfter(xs []any, ks types.KeySchema) error {
	for _, x := range xs {
		var err error
		if uk, ok := x.(updateKeys); ok {
			err = CheckUpdateKeys(uk.u, ks)
		} else {
			err = CheckKeyPaths(x, ks)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// expectedError returns the message the expression layer must produce, or "" when the
// oracle accepted the expressions (it may still have failed later, on the item).
func expectedError(c oracleCase) string {
	if c.Result.OK || c.Result.Code != "ValidationException" {
		return ""
	}
	for _, runtime := range []string{
		// Raised once the item is known: the evaluator's errors.
		"The document path provided in the update expression is invalid for update",
		"The provided expression refers to an attribute that does not exist in the item",
		"An operand in the update expression has an incorrect data type",
	} {
		if strings.Contains(c.Result.Error, runtime) {
			return ""
		}
	}
	return c.Result.Error
}

// knownDivergences lists corpus expressions whose oracle message this package does
// not reproduce yet, with the reason. The test fails if one of them starts to match,
// so the list stays accurate.
var knownDivergences = map[string]string{}

func shorten(s string) string {
	if len(s) > 120 {
		return fmt.Sprintf("%s…(%d bytes)…%s", s[:60], len(s), s[len(s)-40:])
	}
	return s
}

func TestOracle(t *testing.T) {
	golden, invalid := replay(t, "oracle", loadOracle(t, "testdata/oracle.json"))
	if invalid < 150 {
		t.Errorf("corpus has only %d invalid cases", invalid)
	}
	checkGolden(t, "testdata/valid.golden", golden)
}

// TestAdvOracle replays testdata/adv_oracle.json: adversarial cases (syntax errors,
// placeholders, overlapping paths, static type checks) answered by DynamoDB Local.
func TestAdvOracle(t *testing.T) {
	replay(t, "adv_oracle", loadOracle(t, "testdata/adv_oracle.json"))
}

// TestFuzzOracle replays testdata/fuzz.json (or $EXPR_FUZZ_JSON): random mutations of
// the valid corpus entries, answered by DynamoDB Local.
func TestFuzzOracle(t *testing.T) {
	path, golden := "testdata/fuzz.json", "fuzz"
	if p := os.Getenv("EXPR_FUZZ_JSON"); p != "" {
		path, golden = p, "fuzz_other"
	}
	replay(t, golden, loadOracle(t, path))
}

// replay checks every case and returns the printed ASTs of the valid ones and the
// number of invalid cases. Where the service answers otherwise than DynamoDB Local,
// testdata/service/<name> has our answer (package servicetest).
func replay(t *testing.T, name string, cases []oracleCase) (string, int) {
	service := servicetest.Load(t, name)
	answer := func(message string) servicetest.Answer {
		if message == "" {
			return servicetest.Answer{}
		}
		return servicetest.Answer{Type: "ValidationException", Message: message}
	}
	var golden strings.Builder
	failures, invalidCount := 0, 0
	for n, c := range cases {
		want := expectedError(c)
		if want != "" {
			invalidCount++
		}
		got, err := runCase(t, c)
		gotErr := ""
		if err != nil {
			gotErr = err.Error()
		}
		if strings.HasSuffix(want, "Expression: Internal server error") {
			// DynamoDB Local crashes on a :value path element after '.' that is defined in
			// ExpressionAttributeValues; this package reports the name as undefined.
			t.Logf("oracle internal error on %q, got %q", shorten(c.Expr), shorten(gotErr))
			continue
		}
		if reason, ok := knownDivergences[c.Expr]; ok {
			if gotErr == want {
				t.Errorf("%q now matches the oracle; remove it from knownDivergences", c.Expr)
			} else {
				t.Logf("known divergence on %q: %s", shorten(c.Expr), reason)
			}
			continue
		}
		diff, done := service.Check(fmt.Sprintf("#%d %s %s", n, c.Op, shorten(c.Expr)), answer(want), answer(gotErr))
		if diff != "" {
			failures++
			t.Errorf("#%d %s %s %q (cond=%q filter=%q proj=%q)\n%s", n, c.Op, c.Table, shorten(c.Expr), c.Cond, c.Filter, c.Proj, diff)
		}
		if done {
			continue
		}
		if err == nil {
			extra := ""
			if c.Cond+c.Filter+c.Proj != "" {
				extra = fmt.Sprintf(" [cond=%q filter=%q proj=%q]", c.Cond, c.Filter, c.Proj)
			}
			fmt.Fprintf(&golden, "%s %s %q%s\n\t%s\n", c.Op, c.Table, shorten(c.Expr), extra, shorten(got))
		}
	}
	t.Logf("%d cases, %d invalid, %d failures", len(cases), invalidCount, failures)
	return golden.String(), invalidCount
}

func checkGolden(t *testing.T, path, got string) {
	t.Helper()
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test -update)", err)
	}
	if string(want) != got {
		gl, wl := strings.Split(got, "\n"), strings.Split(string(want), "\n")
		for i := 0; i < len(gl) || i < len(wl); i++ {
			var g, w string
			if i < len(gl) {
				g = gl[i]
			}
			if i < len(wl) {
				w = wl[i]
			}
			if g != w {
				t.Fatalf("%s differs at line %d:\n got: %s\nwant: %s", path, i+1, g, w)
			}
		}
	}
}
