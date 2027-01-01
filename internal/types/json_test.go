// Tests of the wire JSON encoding beyond the DynamoDB Local goldens: output
// format, string escaping, the encoding/json integration and a fuzz test of
// the decoder.

package types

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestMarshalFormat(t *testing.T) {
	for _, c := range []struct {
		v    AV
		want string
	}{
		{S("x"), `{"S":"x"}`},
		{S(""), `{"S":""}`},
		{N("-1.5"), `{"N":"-1.5"}`},
		{B([]byte{1, 2, 3}), `{"B":"AQID"}`},
		{B(nil), `{"B":""}`},
		{SS("b", "a"), `{"SS":["a","b"]}`}, // sets are written sorted
		{NS("1", "2"), `{"NS":["1","2"]}`},
		{BS([]byte{1}, nil), `{"BS":["AQ==",""]}`},
		{Bool(false), `{"BOOL":false}`},
		{Bool(true), `{"BOOL":true}`},
		{Null(), `{"NULL":true}`},
		{AV{Kind: KindNULL}, `{"NULL":true}`},
		{L(), `{"L":[]}`},
		{AV{Kind: KindL}, `{"L":[]}`},
		{AV{Kind: KindM}, `{"M":{}}`},
		{M(map[string]AV{"b": S("1"), "a": L(Null())}), `{"M":{"a":{"L":[{"NULL":true}]},"b":{"S":"1"}}}`},
		{S("q\"\\\n\r\t\b\f\x01<>&\u2028\u2029é😀"), `{"S":"q\"\\\n\r\t\b\f\u0001<>&\u2028\u2029é😀"}`},
		{S("a\xffb"), `{"S":"a\ufffdb"}`},
	} {
		got, err := c.v.MarshalJSON()
		if err != nil || string(got) != c.want {
			t.Errorf("%+v: got %s %v, want %s", c.v, got, err, c.want)
		}
	}
	if _, err := (AV{}).MarshalJSON(); err == nil {
		t.Errorf("KindInvalid marshals")
	}
	got, _ := json.Marshal(Item{"z": S("1"), "a": N("2")})
	if string(got) != `{"a":{"N":"2"},"z":{"S":"1"}}` {
		t.Errorf("item: %s", got)
	}
	got, _ = json.Marshal(Item(nil))
	if string(got) != `null` {
		t.Errorf("nil item: %s", got)
	}
}

// appendString must produce what encoding/json produces without HTML escaping.
func FuzzAppendString(f *testing.F) {
	for _, s := range []string{"", "abc", "\x00\x1f\"\\", "\u2028é", "\xff\xfe", "<&>", "\b\f\n\r\t"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(s); err != nil {
			t.Fatal(err)
		}
		want := strings.TrimSuffix(buf.String(), "\n")
		if got := string(appendString(nil, s)); got != want {
			t.Fatalf("appendString(%q) = %s, encoding/json %s", s, got, want)
		}
	})
}

func TestParseStrings(t *testing.T) {
	for in, want := range map[string]string{
		`"abc"`:            "abc",
		`"a\"b\\c\/d"`:     `a"b\c/d`,
		`"\b\f\n\r\t"`:     "\b\f\n\r\t",
		`"\u00e9\u20AC"`:   "é€",
		`"\ud83d\ude00"`:   "😀",
		`"\ud83d"`:         "\ufffd",
		`"\ude00x"`:        "\ufffdx",
		`"\ud83d\u0041"`:   "\ufffdA",
		"\"a\xffb\"":       "a\ufffdb",
		"\"\xed\xa0\x80\"": "\ufffd\ufffd\ufffd",
	} {
		v, err := ParseAV([]byte(`{"S":` + in + `}`))
		if err != nil || v.S != want {
			t.Errorf("%s: got %q %v, want %q", in, v.S, err, want)
		}
		var std string
		if err := json.Unmarshal([]byte(in), &std); err != nil || std != want {
			t.Errorf("%s: encoding/json reads %q", in, std)
		}
	}
	for _, in := range []string{`"a`, `"\x"`, `"\u12"`, "\"a\x01\"", `"\`} {
		if _, err := ParseAV([]byte(`{"S":` + in + `}`)); err == nil {
			t.Errorf("%q accepted", in)
		}
	}
}

func TestParseSyntax(t *testing.T) {
	for _, in := range []string{
		``, ` `, `{`, `{"S":"a"`, `{"S":"a"}x`, `{"S" "a"}`, `{"S":"a",}`, `{,}`, `[]`, `"S"`,
		`{"X":tru}`, `{"X":nul}`, `{"X":-}`, `{"X":1.}`, `{"X":1e}`, `{"X":01}`, `{"X":[1,]}`, `{"X":{"a"}}`,
		`{"L":[{"S":"a"},]}`, `{"M":{"a":{"S":"a"},}}`, `{"S":"a"}{}`, `nul`, `nullx`,
	} {
		_, err := ParseAV([]byte(in))
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeSerialization {
			t.Errorf("%q: got %v, want a serialization error", in, err)
		}
	}
	// Unknown members of any JSON type are skipped.
	v, err := ParseAV([]byte(` {"X":{"a":[1,-2.5e+3,true,false,null,"s",{}]}, "S" : "a" , "Y":0} `))
	if err != nil || v.Kind != KindS || v.S != "a" {
		t.Errorf("unknown members: %+v %v", v, err)
	}
	// Item null is a nil item; ParseAV null is an error.
	if it, err := ParseItem([]byte(" null ")); it != nil || err != nil {
		t.Errorf("null item: %v %v", it, err)
	}
	if _, err := ParseAV([]byte("null")); err == nil || err.(*Error).Reason != ReasonNullValue {
		t.Errorf("null AV: %v", err)
	}
}

func TestNumbersCanonical(t *testing.T) {
	it, err := ParseItem([]byte(`{"a":{"N":"+001.500e1"},"b":{"NS":["-0","1E2","0.50"]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if it["a"].N != "15" || strings.Join(it["b"].NS, ",") != "0,100,0.5" {
		t.Errorf("not canonical: %+v", it)
	}
}

func TestErrorTyped(t *testing.T) {
	_, err := ParseItem([]byte(`{"a":{"M":{"b":null}}}`))
	var e *Error
	if !errors.As(err, &e) || e.Reason != ReasonNullValue || e.Name != "b" {
		t.Fatalf("got %#v", err)
	}
	if got := e.InExpressionValues(":v"); got != "ExpressionAttributeValues contains invalid value: The supplied Item contains a null AttributeValue: b is null for key :v" {
		t.Errorf("InExpressionValues: %s", got)
	}
	// Errors from encoding/json keep their type when nested in a struct.
	var req struct {
		Item Item
		EAV  map[string]AV
	}
	err = json.Unmarshal([]byte(`{"Item":{"a":{"S":"x"}},"EAV":{":v":{"NS":[]}}}`), &req)
	if !errors.As(err, &e) || e.Reason != ReasonEmptySet {
		t.Errorf("nested: %#v", err)
	}
}

func TestNestingLimits(t *testing.T) {
	nest := func(n int, leaf string) string {
		return strings.Repeat(`{"L":[`, n) + leaf + strings.Repeat(`]}`, n)
	}
	// Item attributes: 31 levels.
	if _, err := ParseItem([]byte(`{"a":` + nest(31, `{"S":"x"}`) + `}`)); err != nil {
		t.Errorf("31 levels rejected: %v", err)
	}
	_, err := ParseItem([]byte(`{"a":` + nest(32, `{"S":"x"}`) + `}`))
	if e, ok := err.(*Error); !ok || e.Reason != ReasonNesting || e.Message != MsgNesting {
		t.Errorf("32 levels: %v", err)
	}
	// Standalone values: 32 levels.
	if _, err := ParseAV([]byte(nest(32, `{"S":"x"}`))); err != nil {
		t.Errorf("standalone 32 levels rejected: %v", err)
	}
	if _, err := ParseAV([]byte(nest(33, `{"S":"x"}`))); err == nil {
		t.Errorf("standalone 33 levels accepted")
	}
	// Very deep input is rejected without deep recursion in validation.
	deep := nest(100000, `{"S":"x"}`)
	if _, err := ParseItem([]byte(`{"a":` + deep + `}`)); err == nil {
		t.Errorf("100000 levels accepted")
	}
	if _, err := ParseAV([]byte(`{"X":` + strings.Repeat("[", 20000) + strings.Repeat("]", 20000) + `,"S":"a"}`)); err == nil {
		t.Errorf("unknown member nested 20000 deep accepted")
	}
}

func FuzzParseItem(f *testing.F) {
	for _, s := range []string{
		`{"a":{"S":"x"}}`, `{"a":{"N":"1.50"},"b":{"NS":["1","2"]}}`, `{"a":{"B":"AQID"},"b":{"BS":["AQ=="]}}`,
		`{"a":{"L":[{"M":{"x":{"NULL":true}}},{"BOOL":false}]}}`, `{"a":{"SS":["a","b"]},"X":{"S":"y"}}`,
		`{"a":{"S":"\u00e9\ud83d\ude00"}}`, `{"a":{}}`, `null`, `{"a":{"M":{"":{"S":"1"}}}}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		it, err := ParseItem(data)
		if err != nil {
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("error %T is not *Error", err)
			}
			return
		}
		if !json.Valid(data) {
			t.Fatalf("accepted invalid JSON %q", data)
		}
		out, err := json.Marshal(it)
		if err != nil {
			t.Fatal(err)
		}
		back, err := ParseItem(out)
		if err != nil || !EqualItems(it, back) {
			t.Fatalf("round trip of %q via %s: %v", data, out, err)
		}
		for name, v := range it {
			if name == "" || !utf8.ValidString(name) {
				t.Fatalf("bad name %q", name)
			}
			_ = AttrSize(name, v)
		}
		enc := EncodeItem(it)
		dec, err := DecodeItem(enc)
		if err != nil || !EqualItems(it, dec) {
			t.Fatalf("codec round trip: %v", err)
		}
		if !bytes.Equal(EncodeItem(dec), enc) {
			t.Fatalf("codec re-encoding differs for %q", data)
		}
		if ItemSize(dec) != ItemSize(it) || ItemSize(back) != ItemSize(it) {
			t.Fatalf("size changed by a round trip: %d, %d, %d", ItemSize(it), ItemSize(dec), ItemSize(back))
		}
	})
}

func TestDuplicateNames(t *testing.T) {
	var b strings.Builder
	b.WriteString(`{`)
	for i := range 20 {
		b.WriteString(`"a` + string(rune('a'+i)) + `":{"S":"first"},`)
	}
	// The duplicate replaces the value; with an index map (more than 16
	// names) and without.
	b.WriteString(`"ac":{"N":"2"},"ac":{"N":"3"}}`)
	it, err := ParseItem([]byte(b.String()))
	if err != nil || len(it) != 20 || it["ac"].N != "3" {
		t.Fatalf("got %d attributes, ac=%+v, %v", len(it), it["ac"], err)
	}
	it, err = ParseItem([]byte(`{"a":{"S":"1"},"b":{"S":"x"},"a":{"S":"2"}}`))
	if err != nil || len(it) != 2 || it["a"].S != "2" {
		t.Fatalf("small: %v %v", it, err)
	}
	// Only the last value is validated, as in DynamoDB Local.
	if _, err := ParseItem([]byte(`{"a":{},"a":{"S":"2"}}`)); err != nil {
		t.Fatalf("replaced invalid value still reported: %v", err)
	}
}

func TestDeepFlagsPerMember(t *testing.T) {
	deep := strings.Repeat(`{"L":[`, 40) + `{"S":"x"}` + strings.Repeat(`]}`, 40)
	// M is checked before L: the empty value inside M is reported first.
	_, err := ParseAV([]byte(`{"L":[` + deep + `],"M":{"a":{}}}`))
	if e, ok := err.(*Error); !ok || e.Reason != ReasonEmptyValue {
		t.Errorf("M before deep L: %v", err)
	}
	// A duplicate L member replaces a too deep one.
	v, err := ParseAV([]byte(`{"L":[` + deep + `],"L":[]}`))
	if err != nil || v.Kind != KindL || len(v.L) != 0 {
		t.Errorf("duplicate L: %+v %v", v, err)
	}
}

func TestValuesKey(t *testing.T) {
	vals, err := ParseValues([]byte(`{":a":{"S":"1"},":b":{"N":"01"}}`))
	if err != nil || len(vals) != 2 || vals[":b"].N != "1" {
		t.Fatalf("%v %v", vals, err)
	}
	_, err = ParseValues([]byte(`{":a":{"S":"1"},":b":{"SS":[]},":c":{"NS":["1","1"]}}`))
	var e *Error
	if !errors.As(err, &e) || e.Key != ":b" || e.ClientMessage() != MsgEmptySS {
		t.Fatalf("got %#v", err)
	}
	// A value of no single type comes first, and names every fault by its
	// entry.
	for in, want := range map[string]string{
		`{":a":{"S":"1"},":b":{"SS":[]},":c":{}}`:         MsgEmptyValue + " for key :c",
		`{":a":{"N":"bob"},":b":{"M":{"k":null}}}`:        MsgNullValue + ": k is null for key :b",
		`{":a":{"S":"x","X":"1"},":b":{"N":"\uff11bob"}}`: "The parameter cannot be converted to a numeric value: \uff11bob for key :b",
		`{":a":{"S":"x","X":"1"},":b":{"N":""}}`:          "The parameter cannot be converted to a numeric value for key :b",
	} {
		_, err = ParseValues([]byte(in))
		if !errors.As(err, &e) || !e.Untyped || e.ClientMessage() != "ExpressionAttributeValues contains invalid value: "+want {
			t.Errorf("%s: %#v", in, err)
		}
	}
	_, err = ParseValues([]byte(`{":a":null}`))
	if !errors.As(err, &e) || e.ClientMessage() != "ExpressionAttributeValues contains invalid value: "+MsgNullValue+" for key :a" {
		t.Fatalf("null: %#v", err)
	}
	if v, err := ParseValues([]byte(`null`)); v != nil || err != nil {
		t.Fatalf("null map: %v %v", v, err)
	}
	out, _ := json.Marshal(Values{":z": S("1"), ":a": Null()})
	if string(out) != `{":a":{"NULL":true},":z":{"S":"1"}}` {
		t.Fatalf("marshal: %s", out)
	}
	// Errors outside Values have no key.
	_, err = ParseItem([]byte(`{"a":{}}`))
	if !errors.As(err, &e) || e.Key != "" || e.ClientMessage() != MsgEmptyValue {
		t.Fatalf("item: %#v", err)
	}
}
