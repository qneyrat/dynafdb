package types

import "testing"

// Number sets are written in numeric order, exact decimal comparison
// (ExtendDB tests/test_number_set_order.py, same on DynamoDB Local).
func TestNumberSetOrder(t *testing.T) {
	in := NS("10", "9", "-1", "1.5", "0", "100", "0.001", "-0.5",
		"12345678901234567890123456789012345679", "12345678901234567890123456789012345678",
		"1.0000000000000001", "0.99999999999999999", "1")
	got, err := AppendJSON(nil, in)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"NS":["-1","-0.5","0","0.001","0.99999999999999999","1","1.0000000000000001","1.5","9","10","100",` +
		`"12345678901234567890123456789012345678","12345678901234567890123456789012345679"]}`
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if in.NS[0] != "10" {
		t.Fatal("the set itself was reordered")
	}
}

// String sets are written in byte order (UTF-8 code points), binary sets
// as given.
func TestSetByteOrder(t *testing.T) {
	got, err := AppendJSON(nil, SS("b", "a", "B", "\uff5e", "\U0001F600", "c", ""))
	if err != nil {
		t.Fatal(err)
	}
	if want := "{\"SS\":[\"\",\"B\",\"a\",\"b\",\"c\",\"\uff5e\",\"\U0001F600\"]}"; string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	// Binary sets keep their order.
	got, err = AppendJSON(nil, AV{Kind: KindBS, BS: [][]byte{{2}, {1}}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"BS":["Ag==","AQ=="]}`; string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// PartiQL answers and stream records list a number set in the order of its
// text, at any level; the item itself keeps its numeric order.
func TestTextOrder(t *testing.T) {
	it := Item{
		"n": NS("9", "10"), "one": NS("5"), "s": SS("b", "a"),
		"l": {Kind: KindL, L: []AV{NS("-1", "-0.5"), S("x")}},
		"m": {Kind: KindM, M: map[string]AV{"x": NS("10", "9")}},
	}
	encode := func(v Item) string {
		b, err := v.MarshalJSON()
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	numeric := encode(it)
	const want = `{"l":{"L":[{"NS":["-0.5","-1"]},{"S":"x"}]},"m":{"M":{"x":{"NS":["10","9"]}}},"n":{"NS":["10","9"]},"one":{"NS":["5"]},"s":{"SS":["a","b"]}}`
	if got := encode(TextOrder(it)); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if got := encode(it); got != numeric {
		t.Errorf("the item changed: %s", got)
	}
	if TextOrder(nil) != nil {
		t.Error("nil item")
	}
}
