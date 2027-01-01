package txn

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Two members of one meaning must do the same: random conditions and
// updates of a small grammar, written with random parentheses, placeholders
// and orders, are grouped by meaning and run on random items.
func TestMeaningIsEffect(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	names := []string{"x", "y", "m.x", "l[0]", "l[1]", "m.y"}
	vals := []types.AV{types.N("1"), types.N("2"), types.S("1"), types.S("ab"), types.SS("a", "b"), types.NS("1", "2"), types.L(types.N("1")), types.Bool(true), types.Null(), types.B([]byte("1"))}
	type member struct {
		a    *action
		text string
	}
	var vs types.Values
	nv := 0
	val := func(k int) string {
		p := fmt.Sprintf(":v%d", nv)
		nv++
		vs[p] = vals[k]
		return p
	}
	name := func() string { return names[rng.IntN(len(names))] }
	operand := func() string {
		switch rng.IntN(5) {
		case 0:
			return "size(" + name() + ")"
		case 1, 2:
			return name()
		}
		return val(rng.IntN(4))
	}
	var cond func(d int) string
	cond = func(d int) string {
		if d == 0 || rng.IntN(4) == 0 {
			switch rng.IntN(7) {
			case 0:
				return "attribute_exists(" + name() + ")"
			case 1:
				return "attribute_not_exists(" + name() + ")"
			case 2:
				return "contains(" + name() + ", " + val(rng.IntN(4)) + ")"
			case 3:
				return name() + " BETWEEN " + val(0) + " AND " + val(1)
			case 4:
				return name() + " IN (" + val(rng.IntN(4)) + "," + operand() + ")"
			}
			return operand() + []string{"=", "<>", "<", ">=", "<=", ">"}[rng.IntN(6)] + operand()
		}
		s := ""
		switch rng.IntN(5) {
		case 0:
			s = "NOT " + cond(d-1)
		case 1, 2:
			s = cond(d-1) + " AND " + cond(d-1)
		default:
			s = cond(d-1) + " OR " + cond(d-1)
		}
		if rng.IntN(2) == 0 {
			s = "(" + s + ")"
		}
		return s
	}
	setv := func() string {
		switch rng.IntN(6) {
		case 0:
			return "if_not_exists(" + name() + ", " + val(rng.IntN(len(vals))) + ")"
		case 1:
			return name() + " + " + val(rng.IntN(2))
		case 2:
			return name() + " - " + val(rng.IntN(2))
		case 3:
			return "list_append(" + name() + ", " + val(6) + ")"
		case 4:
			return name()
		}
		return val(rng.IntN(len(vals)))
	}
	update := func() string {
		cl := map[string][]string{}
		for range 1 + rng.IntN(2) {
			n := name()
			switch rng.IntN(5) {
			case 0:
				cl["REMOVE"] = append(cl["REMOVE"], n)
			case 1:
				cl["ADD"] = append(cl["ADD"], n+" "+val([]int{0, 1, 4, 5}[rng.IntN(4)]))
			case 2:
				cl["DELETE"] = append(cl["DELETE"], n+" "+val(4+rng.IntN(2)))
			default:
				cl["SET"] = append(cl["SET"], n+" = "+setv())
			}
		}
		out := ""
		for k, v := range cl { // random order
			rng.Shuffle(len(v), func(i, j int) { v[i], v[j] = v[j], v[i] })
			out += k + " " + strings.Join(v, ", ") + " "
		}
		return out
	}
	ks := types.KeySchema{PartitionKey: "id", PartitionKind: types.KindS}
	var items []types.Item
	rv := func() types.AV { return vals[rng.IntN(len(vals))] }
	for range 40 {
		it := types.Item{"id": types.S("k")}
		if rng.IntN(4) > 0 {
			it["x"] = rv()
		}
		if rng.IntN(4) > 0 {
			it["y"] = rv()
		}
		if rng.IntN(4) > 0 {
			it["m"] = types.M(map[string]types.AV{"x": rv(), "y": rv()})
		}
		if rng.IntN(4) > 0 {
			it["l"] = types.L(rv(), rv())
		}
		items = append(items, it)
	}
	effect := func(a *action) string {
		var b strings.Builder
		for _, it := range items {
			if a.condTree != nil {
				fmt.Fprint(&b, expr.Eval(a.condTree, it))
			}
			if a.updateTree != nil {
				n, err := a.updateTree.ApplyUpdate(it, ks)
				j, _ := json.Marshal(n)
				if err != nil {
					j = []byte("error") // which of two errors comes first depends on the order
				}
				b.Write(j)
			}
			b.WriteByte(';')
		}
		return b.String()
	}
	seen := map[string]member{}
	valid, collisions, texts := 0, 0, 0
	for i := range 100_000 {
		vs, nv = types.Values{}, 0
		a := &action{member: "update", key: types.Item{"id": types.S("k")}, tableName: api.Ptr("t")}
		if i%2 == 0 {
			a.cond = api.Ptr(cond(rng.IntN(3)))
		} else {
			a.update = api.Ptr(update())
		}
		a.values = vs
		if a.parseExpressions() != nil {
			continue
		}
		valid++
		m := string(writeIdentity(nil, &api.TransactWriteItemsInput{}, []*action{a}).meaning)
		cur := member{a: a}
		if a.cond != nil {
			cur.text = *a.cond
		} else {
			cur.text = *a.update
		}
		old, ok := seen[m]
		if !ok {
			seen[m] = cur
			continue
		}
		collisions++
		if old.text != cur.text {
			texts++
		}
		if x, y := effect(old.a), effect(a); x != y {
			t.Fatalf("one meaning, two effects:\n%s %v\n%s %v", old.text, old.a.values, cur.text, a.values)
		}
	}
	if texts < 1000 {
		t.Errorf("only %d pairs written differently: the test compares nothing", texts)
	}
	t.Logf("%d valid members, %d meanings, %d pairs of one meaning (%d written differently)", valid, len(seen), collisions, texts)
}
