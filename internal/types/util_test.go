// Tests of Equal, Clone, KeyOf, key validation and the number size rule.

package types

import (
	"errors"
	"strings"
	"testing"
)

func TestEqual(t *testing.T) {
	m := func(kv ...any) AV {
		mm := map[string]AV{}
		for i := 0; i < len(kv); i += 2 {
			mm[kv[i].(string)] = kv[i+1].(AV)
		}
		return M(mm)
	}
	for _, c := range []struct {
		a, b AV
		eq   bool
	}{
		{S("a"), S("a"), true},
		{S("a"), S("b"), false},
		{S("1"), N("1"), false},
		{N("1.5"), N("1.5"), true},
		{B(nil), B([]byte{}), true},
		{B([]byte{1}), B([]byte{2}), false},
		{SS("a", "b", "c"), SS("c", "a", "b"), true},
		{SS("a", "b"), SS("a", "b", "c"), false},
		{SS("a", "a"), SS("a", "b"), false},
		{NS("1", "2"), NS("2", "1"), true},
		{BS([]byte{1}, []byte{2}), BS([]byte{2}, []byte{1}), true},
		{BS([]byte{1}, []byte{2}), BS([]byte{2}, []byte{3}), false},
		{Bool(true), Bool(true), true},
		{Bool(true), Bool(false), false},
		{Null(), AV{Kind: KindNULL}, true},
		{L(S("a"), N("1")), L(S("a"), N("1")), true},
		{L(S("a"), N("1")), L(N("1"), S("a")), false},
		{L(), AV{Kind: KindL}, true},
		{m("a", S("1"), "b", SS("x", "y")), m("b", SS("y", "x"), "a", S("1")), true},
		{m("a", S("1")), m("a", S("1"), "b", Null()), false},
		{m("a", S("1")), m("b", S("1")), false},
	} {
		if got := Equal(c.a, c.b); got != c.eq {
			t.Errorf("Equal(%+v, %+v) = %v", c.a, c.b, got)
		}
		if got := Equal(c.b, c.a); got != c.eq {
			t.Errorf("Equal(%+v, %+v) = %v (reversed)", c.b, c.a, got)
		}
	}
	big1, big2 := make([]string, 20), make([]string, 20)
	for i := range big1 {
		big1[i] = string(rune('a' + i))
		big2[19-i] = big1[i]
	}
	if !Equal(SS(big1...), SS(big2...)) {
		t.Errorf("large sets")
	}
	big2[0] = "zz"
	if Equal(SS(big1...), SS(big2...)) {
		t.Errorf("large sets differ")
	}
	if !EqualItems(Item{"a": S("1")}, Item{"a": S("1")}) || EqualItems(Item{"a": S("1")}, Item{}) {
		t.Errorf("EqualItems")
	}
}

func TestClone(t *testing.T) {
	for _, it := range sampleItems(t) {
		c := CloneItem(it)
		if !EqualItems(it, c) {
			t.Fatalf("clone differs")
		}
	}
	orig := Item{
		"b":  B([]byte{1}),
		"bs": BS([]byte{1}),
		"ss": SS("a"),
		"ns": NS("1"),
		"l":  L(S("x")),
		"m":  M(map[string]AV{"k": L(B([]byte{1}))}),
	}
	c := CloneItem(orig)
	c["b"].B[0] = 9
	c["bs"].BS[0][0] = 9
	c["ss"].SS[0] = "z"
	c["ns"].NS[0] = "9"
	c["l"].L[0] = S("y")
	c["m"].M["k"].L[0].B[0] = 9
	c["m"].M["new"] = Null()
	if !EqualItems(orig, Item{
		"b": B([]byte{1}), "bs": BS([]byte{1}), "ss": SS("a"), "ns": NS("1"), "l": L(S("x")),
		"m": M(map[string]AV{"k": L(B([]byte{1}))}),
	}) {
		t.Fatalf("clone shares memory with the original: %+v", orig)
	}
	if CloneItem(nil) != nil {
		t.Errorf("CloneItem(nil)")
	}
}

func TestKeyOf(t *testing.T) {
	it := Item{"pk": S("a"), "sk": N("1"), "x": Null()}
	k := KeyOf(it, KeySchema{PartitionKey: "pk", PartitionKind: KindS, SortKey: "sk", SortKind: KindN})
	if !EqualItems(k, Item{"pk": S("a"), "sk": N("1")}) {
		t.Errorf("KeyOf hash+range: %v", k)
	}
	k = KeyOf(it, KeySchema{PartitionKey: "pk", PartitionKind: KindS})
	if !EqualItems(k, Item{"pk": S("a")}) {
		t.Errorf("KeyOf hash: %v", k)
	}
	k = KeyOf(Item{"x": S("1")}, KeySchema{PartitionKey: "pk", PartitionKind: KindS})
	if len(k) != 0 {
		t.Errorf("KeyOf missing: %v", k)
	}
}

func TestValidateKeyReasons(t *testing.T) {
	ks := KeySchema{PartitionKey: "pk", PartitionKind: KindS, SortKey: "sk", SortKind: KindB}
	for _, c := range []struct {
		key    Item
		reason Reason
		name   string
		msg    string
	}{
		{Item{"pk": S("a")}, ReasonKeyCount, "", MsgKeySchema},
		{Item{"pk": S("a"), "x": B([]byte{1})}, ReasonKeyMissing, "sk", MsgKeySchema},
		{Item{"pk": L(), "sk": B([]byte{1})}, ReasonKeyInvalidType, "pk", MsgKeySchema},
		{Item{"pk": N("1"), "sk": B([]byte{1})}, ReasonKeyTypeMismatch, "pk", MsgKeySchema},
		{Item{"pk": S("a"), "sk": B(nil)}, ReasonKeyEmpty, "sk",
			"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty binary value. Key: sk"},
		{Item{"pk": S(""), "sk": B(nil)}, ReasonKeyEmpty, "pk",
			"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk"},
	} {
		err := ValidateKey(c.key, ks)
		var e *Error
		if !errors.As(err, &e) || e.Reason != c.reason || e.Name != c.name || e.Message != c.msg || e.Code != CodeValidation {
			t.Errorf("%v: got %#v", c.key, err)
		}
	}
	// An item to put has its key attributes named.
	const invalid = "One or more parameter values were invalid: "
	for _, c := range []struct {
		item Item
		msg  string
	}{
		{Item{"pk": S("a"), "x": S("b")}, invalid + "Missing the key sk in the item"},
		{Item{"pk": N("1"), "sk": B([]byte{1})}, invalid + "Type mismatch for key pk expected: S actual: N"},
		{Item{"pk": S("a"), "sk": L()}, invalid + "Type mismatch for key sk expected: B actual: L"},
		{Item{"pk": S(strings.Repeat("a", 2049)), "sk": B([]byte{1})}, invalid + "Size of hashkey has exceeded the maximum size limit of2048 bytes"},
		{Item{"pk": S("a"), "sk": B(make([]byte, 1025))}, invalid + "Aggregated size of all range keys has exceeded the size limit of1024 bytes"},
	} {
		if err := ValidateItemKey(c.item, ks); err == nil || err.Error() != c.msg {
			t.Errorf("item to put: got %v, want %s", err, c.msg)
		}
	}
	if err := ValidateKey(Item{"pk": S("a"), "sk": B([]byte{0})}, ks); err != nil {
		t.Errorf("valid key: %v", err)
	}
	if err := ValidateItemKey(Item{"pk": S("a"), "sk": B([]byte{0}), "other": Null()}, ks); err != nil {
		t.Errorf("valid item: %v", err)
	}
}

func TestNumberSize(t *testing.T) {
	for in, want := range map[string]int{
		"0": 1, "1": 2, "-1": 3, "99": 2, "100": 2, "101": 3, "1.5": 3, "0.5": 2, "-0.5": 3,
		"0.001": 2, "1e10": 2, "12345678901234567890123456789012345678": 20,
		"-12345678901234567890123456789012345678":  21,
		"1.0000000000000000000000000000000000001":  21,
		"-1.0000000000000000000000000000000000001": 21, // 20 pairs: no sign byte
		"-1.2345678901234567890123456789012345678": 21,
		// non-canonical input is canonicalized first
		"+1.50": 3, "1E2": 2, "-0": 1, "00012": 2,
		// garbage is sized by its length rather than rejected
		"abc": 3,
	} {
		if got := NumberSize(in); got != want {
			t.Errorf("NumberSize(%q) = %d, want %d", in, got, want)
		}
	}
}

// TooDeep: more than MaxNesting wrappers around a scalar.
func TestTooDeep(t *testing.T) {
	v := AV{Kind: KindS, S: "x"}
	for n := 1; n <= MaxNesting+1; n++ {
		if n%2 == 0 {
			v = AV{Kind: KindL, L: []AV{v}}
		} else {
			v = AV{Kind: KindM, M: map[string]AV{"a": v}}
		}
		if got := TooDeep(v); got != (n > MaxNesting) {
			t.Errorf("%d wrappers: %v", n, got)
		}
	}
}
