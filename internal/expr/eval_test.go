// Package expr: replays the evaluation corpus of DynamoDB Local (testdata/eval.json,
// written by testdata/eval_corpus.py) through the whole pipeline: parse, checks,
// then Eval, ApplyUpdate, ReturnedAttributes or Project.

package expr

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/servicetest"
	"github.com/qneyrat/dynafdb/internal/types"
)

type evalCase struct {
	Op     string            `json:"op"`
	Table  string            `json:"table"`
	Item   json.RawMessage   `json:"item"`
	Expr   string            `json:"expr"`
	Names  map[string]string `json:"names"`
	Values json.RawMessage   `json:"values"`
	Items  []json.RawMessage `json:"items"` // query: the items of the table
	Result struct {
		Items      []json.RawMessage `json:"items"`
		Cond       json.RawMessage   `json:"cond"`
		Filter     json.RawMessage   `json:"filter"`
		Item       json.RawMessage   `json:"item"`
		UpdatedOld json.RawMessage   `json:"updated_old"`
		UpdatedNew json.RawMessage   `json:"updated_new"`
		Code       string            `json:"code"`
		Error      string            `json:"error"`
	} `json:"result"`
}

var repRE = regexp.MustCompile(`^@@rep:(.):(\d+)$`)

// expandAV replaces the "@@rep:<c>:<n>" strings of the corpus by <c> repeated n times.
func expandAV(v types.AV) types.AV {
	switch v.Kind {
	case types.KindS:
		if m := repRE.FindStringSubmatch(v.S); m != nil {
			n, _ := strconv.Atoi(m[2])
			v.S = strings.Repeat(m[1], n)
		}
	case types.KindL:
		for i := range v.L {
			v.L[i] = expandAV(v.L[i])
		}
	case types.KindM:
		for k, x := range v.M {
			v.M[k] = expandAV(x)
		}
	}
	return v
}

// parseItemJSON decodes an item of the corpus; JSON null gives nil.
func parseItemJSON(t *testing.T, raw json.RawMessage) types.Item {
	t.Helper()
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	it, err := types.ParseItem(raw)
	if err != nil {
		t.Fatalf("bad item %s: %v", raw, err)
	}
	for k, v := range it {
		it[k] = expandAV(v)
	}
	return it
}

func loadEvalCases(t *testing.T, path string) []evalCase {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cases []evalCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

func (c *evalCase) env(t *testing.T) *Env {
	env := &Env{Names: c.Names}
	if len(c.Values) > 0 && string(c.Values) != "null" {
		vals, err := types.ParseValues(c.Values)
		if err != nil {
			t.Fatalf("bad values %s: %v", c.Values, err)
		}
		env.Values = map[string]types.AV{}
		for k, v := range vals {
			env.Values[k] = expandAV(v)
		}
	}
	return env
}

// evalKey is the key of the corpus items.
func evalKey(table string) types.Item {
	k := types.Item{"pk": types.S("k")}
	if table == "range" {
		k["sk"] = types.N("1")
	}
	return k
}

func outcome(ok bool, err error) string {
	if err != nil {
		return "error: " + err.Error()
	}
	return strconv.FormatBool(ok)
}

func expectedOutcome(t *testing.T, raw json.RawMessage) string {
	var b bool
	if json.Unmarshal(raw, &b) == nil {
		return strconv.FormatBool(b)
	}
	var e struct {
		Code, Error string
	}
	if err := json.Unmarshal(raw, &e); err != nil {
		t.Fatalf("bad outcome %s", raw)
	}
	return "error: " + e.Error
}

// runEvalCondition runs the PutItem (ConditionExpression) or Scan (FilterExpression)
// pipeline.
func runEvalCondition(t *testing.T, c *evalCase, filter bool, item types.Item) (bool, error) {
	env := c.env(t)
	if err := env.Validate(); err != nil {
		return false, err
	}
	parse := ParseCondition
	if filter {
		parse = ParseFilter
	}
	cond, err := parse(c.Expr, env)
	if err != nil {
		return false, err
	}
	if err := env.CheckUnused(); err != nil {
		return false, err
	}
	if err := CheckKeyPaths(cond, schemas[c.Table]); err != nil {
		return false, err
	}
	return Eval(cond, item), nil
}

func sameItem(want, got types.Item) bool {
	return (want == nil) == (got == nil) && types.EqualItems(want, got)
}

func itemString(it types.Item) string {
	if it == nil {
		return "null"
	}
	b, err := json.Marshal(it)
	if err != nil {
		return fmt.Sprint(err)
	}
	if len(b) > 400 {
		return string(b[:400]) + "..."
	}
	return string(b)
}

// serviceText is the service's text for a message recorded on DynamoDB
// Local: too many digits has its own sentence (ExtendDB suite,
// tests/test_scan_number_values.py).
func serviceText(local string) string {
	if local == "DynamoDB only supports precision up to 38 digits" {
		return number.MsgPrecision
	}
	return local
}

func TestEvalCorpus(t *testing.T) { replayEval(t, "eval") }

// TestAdvEvalCorpus replays testdata/adv_eval.json: adversarial evaluation cases
// (written by tmp/exprverif/probe.py) answered by DynamoDB Local.
func TestAdvEvalCorpus(t *testing.T) { replayEval(t, "adv_eval") }

func replayEval(t *testing.T, golden string) {
	cases := loadEvalCases(t, "testdata/"+golden+".json")
	service := servicetest.Load(t, golden)
	// same compares an outcome (outcome, expectedOutcome) with DynamoDB Local's, or
	// with the service's when testdata/service has one.
	same := func(key, got, want string) {
		t.Helper()
		answer := func(s string) servicetest.Answer {
			if m, ok := strings.CutPrefix(s, "error: "); ok {
				return servicetest.Answer{Type: "ValidationException", Message: serviceText(m)}
			}
			return servicetest.Answer{}
		}
		diff, done := service.Check(key, answer(want), answer(got))
		if !done && answer(got) == (servicetest.Answer{}) && got != want {
			diff = fmt.Sprintf(" got %s\nwant %s", got, want)
		}
		if diff != "" {
			t.Errorf("%s\n%s", key, diff)
		}
	}
	failure := func(err error) string {
		if err == nil {
			return "success"
		}
		return "error: " + err.Error()
	}
	counts := map[string]int{}
	for i := range cases {
		c := &cases[i]
		item := parseItemJSON(t, c.Item)
		ks := schemas[c.Table]
		name := fmt.Sprintf("%d %s %q", i, c.Op, c.Expr)
		switch c.Op {
		case "cond":
			same("#"+name, outcome(runEvalCondition(t, c, false, item)), expectedOutcome(t, c.Result.Cond))
			counts["condition"]++
			if len(c.Result.Filter) > 0 {
				same("#"+name+" filter", outcome(runEvalCondition(t, c, true, item)), expectedOutcome(t, c.Result.Filter))
				counts["filter"]++
			}
		case "update":
			counts["update"]++
			env := c.env(t)
			var upd *Update
			err := env.Validate()
			if err == nil {
				upd, err = ParseUpdate(c.Expr, env)
			}
			if err == nil {
				err = env.CheckUnused()
			}
			if err == nil {
				err = CheckUpdateKeys(upd, ks)
			}
			if err == nil {
				err = CheckKeyPaths(upd, ks)
			}
			old := item
			if old == nil {
				old = evalKey(c.Table)
			}
			var got types.Item
			if err == nil && item == nil && upd.OnlyRemoves() {
				// The service writes nothing (engine.Check), whatever Local answers.
				continue
			}
			if err == nil {
				got, err = upd.ApplyUpdate(old, ks)
			}
			if c.Result.Error != "" {
				same("#"+name, failure(err), "error: "+c.Result.Error)
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error %v", name, err)
				continue
			}
			if want := parseItemJSON(t, c.Result.Item); !sameItem(want, got) {
				t.Errorf("%s:\n got  %s\n want %s", name, itemString(got), itemString(want))
			}
			var oldItem types.Item
			if item != nil {
				oldItem = old
			}
			// Local returns whole attributes, the service the parts the paths name.
			part := func(raw json.RawMessage) types.Item {
				whole := parseItemJSON(t, raw)
				var paths []Path
				for _, a := range upd.Actions {
					paths = append(paths, a.Path)
				}
				if it := Project(whole, paths); len(it) > 0 {
					return it
				}
				return nil
			}
			if want, got := part(c.Result.UpdatedOld), upd.ReturnedAttributes(oldItem); !sameItem(want, got) {
				t.Errorf("%s: UPDATED_OLD\n got  %s\n want %s", name, itemString(got), itemString(want))
			}
			if want, got := part(c.Result.UpdatedNew), upd.ReturnedAttributes(got); !sameItem(want, got) {
				t.Errorf("%s: UPDATED_NEW\n got  %s\n want %s", name, itemString(got), itemString(want))
			}
		case "proj":
			counts["projection"]++
			env := c.env(t)
			var proj *Projection
			err := env.Validate()
			if err == nil {
				proj, err = ParseProjection(c.Expr, env)
			}
			if err == nil {
				err = env.CheckUnused()
			}
			if err == nil {
				err = CheckKeyPaths(proj, ks)
			}
			if c.Result.Error != "" {
				same("#"+name, failure(err), "error: "+c.Result.Error)
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error %v", name, err)
				continue
			}
			if want, got := parseItemJSON(t, c.Result.Item), proj.Apply(item); !sameItem(want, got) {
				t.Errorf("%s:\n got  %s\n want %s", name, itemString(got), itemString(want))
			}
		case "query":
			counts["query"]++
			env := c.env(t)
			var kc *KeyCondition
			err := env.Validate()
			var cond Condition
			if err == nil {
				cond, err = ParseKeyCondition(c.Expr, env)
			}
			if err == nil {
				err = env.CheckUnused()
			}
			if err == nil {
				kc, err = CheckKeyCondition(cond, ks)
			}
			if c.Result.Error != "" {
				same("#"+name, failure(err), "error: "+c.Result.Error)
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error %v", name, err)
				continue
			}
			var got []types.Item
			for _, raw := range c.Items {
				if it := parseItemJSON(t, raw); kc.Match(it) {
					got = append(got, it)
				}
			}
			sort.SliceStable(got, func(i, j int) bool {
				r, _ := compareOrdered(got[i]["sk"], got[j]["sk"])
				return r < 0
			})
			var want []types.Item
			for _, raw := range c.Result.Items {
				want = append(want, parseItemJSON(t, raw))
			}
			if len(got) != len(want) {
				t.Errorf("%s: %d items, want %d", name, len(got), len(want))
				continue
			}
			for j := range got {
				if !types.EqualItems(got[j], want[j]) {
					t.Errorf("%s: item %d is %s, want %s", name, j, itemString(got[j]), itemString(want[j]))
				}
			}
		default:
			t.Fatalf("unknown op %q", c.Op)
		}
	}
	t.Logf("replayed %d cases: %v", len(cases), counts)
}
