// Package protocol tests: strict decoding of request bodies.
package protocol

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

type avStub struct{ raw string }

func (a *avStub) UnmarshalJSON(b []byte) error {
	if string(b) == `"bad"` {
		return errors.New("Supplied AttributeValue is empty")
	}
	if string(b) == `"validation"` {
		return NewValidationException("nested validation")
	}
	a.raw = string(b)
	return nil
}

type inner struct {
	N int `json:"N"`
}

type embedded struct {
	Region string
}

type sample struct {
	embedded
	TableName      string            `json:"TableName"`
	Limit          *int              `json:"Limit"`
	ConsistentRead *bool             `json:"ConsistentRead"`
	Segment        int32             `json:"Segment"`
	Ratio          float64           `json:"Ratio"`
	Names          []string          `json:"Names"`
	Attrs          map[string]string `json:"ExpressionAttributeNames"`
	Key            map[string]avStub `json:"Key"`
	Item           *avStub           `json:"Item"`
	Blob           []byte            `json:"Blob"`
	Nested         *inner            `json:"Nested"`
	List           []inner           `json:"List"`
	Any            any               `json:"Any"`
	Raw            json.RawMessage   `json:"Raw"`
	Num            json.Number       `json:"Num"`
	Big            int64             `json:"Big"`
	Skipped        string            `json:"-"`
	unexported     string
}

func TestUnmarshalOK(t *testing.T) {
	body := `{"TableName":"t1","Limit":5.9,"ConsistentRead":true,"Segment":3,"Ratio":0.5,
	"Names":["a","b"],"ExpressionAttributeNames":{"#a":"x"},"Key":{"pk":{"S":"a"}},
	"Item":{"N":"1"},"Blob":"AAE=","Nested":{"N":7},"List":[{"N":1},{"N":2}],
	"Any":{"x":[1,"2"]},"Raw":{"keep":true},"Num":12345678901234567890123456789,
	"Unknown":{"deep":[1,2,{"x":null}]},"tablename":"ignored","Region":"r","Skipped":"no"} trailing`
	var s sample
	if err := Unmarshal([]byte(body), &s); err != nil {
		t.Fatal(err)
	}
	five := 5
	if s.TableName != "t1" || s.Limit == nil || *s.Limit != five || s.ConsistentRead == nil || !*s.ConsistentRead ||
		s.Segment != 3 || s.Ratio != 0.5 || !reflect.DeepEqual(s.Names, []string{"a", "b"}) ||
		s.Attrs["#a"] != "x" || s.Key["pk"].raw != `{"S":"a"}` || s.Item == nil || s.Item.raw != `{"N":"1"}` ||
		!reflect.DeepEqual(s.Blob, []byte{0, 1}) || s.Nested == nil || s.Nested.N != 7 || len(s.List) != 2 ||
		s.List[1].N != 2 || string(s.Raw) != `{"keep":true}` || s.Num != "12345678901234567890123456789" ||
		s.Region != "r" || s.Skipped != "" {
		t.Errorf("decoded %+v", s)
	}
	anyWant := map[string]any{"x": []any{json.Number("1"), "2"}}
	if !reflect.DeepEqual(s.Any, anyWant) {
		t.Errorf("Any = %#v", s.Any)
	}
}

func TestUnmarshalNullAndEmpty(t *testing.T) {
	for _, body := range []string{"null", "{}", " null "} {
		var s sample
		if err := Unmarshal([]byte(body), &s); err != nil {
			t.Errorf("%q: %v", body, err)
		}
	}
	s := sample{TableName: "x"}
	five := 5
	s.Limit = &five
	if err := Unmarshal([]byte(`{"TableName":null,"Limit":null,"Item":null,"Any":null,"Nested":null}`), &s); err != nil {
		t.Fatal(err)
	}
	if s.TableName != "" || s.Limit != nil || s.Item != nil || s.Any != nil || s.Nested != nil {
		t.Errorf("nulls not zeroed: %+v", s)
	}
}

// The strings Amazon DynamoDB reads as a boolean (stringBools).
func TestUnmarshalStringBool(t *testing.T) {
	for in, want := range map[string]bool{"true": true, "TRUE": true, "T": true, "1": true, "false": false, "no": false, "0": false} {
		var s sample
		if err := Unmarshal([]byte(`{"ConsistentRead":"`+in+`"}`), &s); err != nil || s.ConsistentRead == nil || *s.ConsistentRead != want {
			t.Errorf("%q: %v, %v; want %v", in, s.ConsistentRead, err, want)
		}
	}
}

// A malformed number under too many levels: named in a legacy condition, not
// reached anywhere else. Then the entry of ExpressionAttributeValues named:
// the order of a Java HashMap, not the body's.
func TestUnmarshalFaultOrder(t *testing.T) {
	deep := strings.Repeat(`{"L":[`, 33) + `{"N":"bob"}` + strings.Repeat(`]}`, 33)
	type cond struct {
		List []types.AV `json:"AttributeValueList"`
	}
	type in struct {
		ScanFilter map[string]cond   `json:"ScanFilter"`
		Item       types.Item        `json:"Item"`
		Names      map[string]string `json:"ExpressionAttributeNames"`
		Values     types.Values      `json:"ExpressionAttributeValues"`
	}
	const nan = "The parameter cannot be converted to a numeric value: bob"
	const invalid = "ExpressionAttributeValues contains invalid value: "
	for body, want := range map[string]string{
		`{"ScanFilter":{"a":{"AttributeValueList":[` + deep + `]}}}`:                                                                 nan,
		`{"Item":{"a":` + deep + `}}`:                                                                                                types.MsgNesting,
		`{"ExpressionAttributeValues":{":p":{"S":"a"},":a":{"N":"x"},":b":{"NS":["1","1"]}}}`:                                        types.MsgDuplicatesNS,
		`{"ExpressionAttributeNames":{"#a":null},"ExpressionAttributeValues":{":p":{"S":"a"},":a":{"N":"x"},":b":{"NS":["1","1"]}}}`: invalid + types.MsgDuplicatesNS + " for key :b",
		`{"ExpressionAttributeValues":{":a":{},":b":{"X":"1"}}}`:                                                                     invalid + types.MsgEmptyValue + " for key :b",
		`{"ExpressionAttributeValues":{":z":{"N":"bob","S":null}}}`:                                                                  invalid + nan + " for key :z",
	} {
		member := "ExpressionAttributeValues"
		for _, m := range []string{"ScanFilter", "Item"} {
			if strings.HasPrefix(body, `{"`+m) {
				member = m
			}
		}
		var x in
		e, ok := AsError(InvalidMember(Unmarshal([]byte(body), &x), member))
		if !ok || e.Message != want {
			t.Errorf("%.120s: got %v, want %q", body, e, want)
		}
	}
}

func TestUnmarshalErrors(t *testing.T) {
	cases := []struct {
		body, msg string
	}{
		{`{"TableName":123}`, "NUMBER_VALUE cannot be converted to String"},
		{`{"TableName":true}`, "TRUE_VALUE cannot be converted to String"},
		{`{"TableName":{"a":1}}`, "Start of structure or map found where not expected"},
		{`{"TableName":["a"]}`, ""},
		{`{"Limit":"5"}`, "STRING_VALUE cannot be converted to Integer"},
		{`{"Big":"5"}`, "STRING_VALUE cannot be converted to Integer"},
		{`{"Segment":"5"}`, "STRING_VALUE cannot be converted to Integer"},
		{`{"ConsistentRead":"x"}`, "Unexpected token received from parser"},
		{`{"ConsistentRead":""}`, "Unexpected token received from parser"},
		{`{"ConsistentRead":1}`, "NUMBER_VALUE cannot be converted to Boolean"},
		{`{"Names":"a"}`, "Unexpected field type"},
		{`{"ExpressionAttributeNames":[]}`, ""},
		{`{"Names":{"a":1}}`, "Start of structure or map found where not expected"},
		{`{"Names":["a",5]}`, "NUMBER_VALUE cannot be converted to String"},
		{`{"Nested":"x"}`, "Unexpected field type"},
		{`{"Nested":[]}`, ""},
		{`{"List":["x"]}`, "Unexpected value type in payload"},
		{`{"List":[[]]}`, ""},
		{`{"Blob":"abcde"}`, "Base64 encoded length is expected a multiple of 4 bytes but found: 5"},
		{`{"Blob":"!!!!"}`, ""},
		{`{"Blob":5}`, "only base-64-encoded strings are convertible to bytes"},
		{`{"Limit":"0","ConsistentRead":"x"}`, "STRING_VALUE cannot be converted to Integer"},
		{`{"ConsistentRead":"x","Limit":"0"}`, "Unexpected token received from parser"},
		{`{"Num":"1"}`, "STRING_VALUE cannot be converted to BigDecimal"},
		{`{"Item":"bad"}`, "Supplied AttributeValue is empty"},
		{`[]`, ""},
		{`"x"`, "Unexpected value type in payload"},
		{"", ""},
		{`{"TableName":"a"`, ""},
		{`{not json`, ""},
	}
	for _, c := range cases {
		var s sample
		err := Unmarshal([]byte(c.body), &s)
		e, ok := AsError(err)
		if !ok || e.Name() != "SerializationException" || e.Message != c.msg {
			t.Errorf("%s: got %v, want SerializationException %q", c.body, err, c.msg)
		}
	}
	var s sample
	if err := Unmarshal([]byte(`{"Key":{"pk":"validation"}}`), &s); !IsError(err, "ValidationException") {
		t.Errorf("*Error from Unmarshaler not passed through: %v", err)
	}
	if err := Unmarshal([]byte(`{}`), s); err == nil {
		t.Error("non-pointer accepted")
	}
}

func TestCheckSyntax(t *testing.T) {
	for _, ok := range []string{"", "{}", "null", "[]", "{} xx", "{}{}", "{\"a\":\"\xff\"}", `"s"`, `"\u12G4"`, "01"} {
		if err := CheckSyntax([]byte(ok)); err != nil {
			t.Errorf("%q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{"{not json", `{"a":1`, "{", "]", `"\u000/"`, `"\u000h"`, "+1", ".5"} {
		if err := CheckSyntax([]byte(bad)); !IsError(err, "SerializationException") {
			t.Errorf("%q accepted: %v", bad, err)
		}
	}
}

// What the first reader leaves to the older one, and the numbers held to the
// bounds of their member.
func TestUnmarshalLenient(t *testing.T) {
	for _, c := range []struct {
		body string
		want sample
	}{
		{`{"ConsistentRead":"TRUE"}`, sample{ConsistentRead: ptr(true)}},
		{`{"ConsistentRead":"false"}`, sample{ConsistentRead: ptr(false)}},
		{`{"Blob":"AAE"}`, sample{Blob: []byte{0, 1}}},
		{`{"Blob":"Y=Q="}`, sample{Blob: []byte{0xff, 0xf4}}},
		{`{"Segment":99999999999}`, sample{Segment: math.MaxInt32}},
		{`{"Segment":-1e300,"Big":1e300}`, sample{Segment: math.MinInt32, Big: math.MaxInt64}},
		{`{"Big":-9223372036854775809}`, sample{Big: math.MinInt64}},
		{`{"Big":1e-99999999999999999999}`, sample{}},
		{`{"Big":007}`, sample{Big: 7}},
		{`{"Big":-01.9}`, sample{Big: -1}},
		{`{"Big":2.,"Names":["a" "b"]}`, sample{Big: 2, Names: []string{"a", "b"}}},
		{"{\"Big\":\x0b-\x00}", sample{}},
		{`{"TableName":"a\u12G4b"}`, sample{TableName: "a\ufffdb"}},
	} {
		var s sample
		if err := Unmarshal([]byte(c.body), &s); err != nil || !reflect.DeepEqual(s, c.want) {
			t.Errorf("%s: %+v, %v", c.body, s, err)
		}
	}
}

func ptr[T any](v T) *T { return &v }

func TestStrictJSON(t *testing.T) {
	for in, want := range map[string]string{
		`{"a":01,"b":[1 2 "x"],"c":{}} xx`:      `{"a":1,"b":[1,2,"x"],"c":{}}`,
		`[-00.50,1.,1e,1e+,01E5,1.2.3,-]`:       `[-0.50,1,1,1,1e+5,1.2,-0]`,
		`["\uZZZZ`:                              "",
		`["\u000/"]`:                            "",
		`["\u000h"]`:                            "",
		`["\ugggg\u0041"]`:                      `["\ufffd\u0041"]`,
		"{ \"a\xa0\" \x00:\ttrue , \"b\":null}": "{\"a\xa0\":true,\"b\":null}",
	} {
		got, ok := strictJSON([]byte(in))
		if ok != (want != "") || ok && string(got) != want {
			t.Errorf("%s: %s %v", in, got, ok)
		}
		if ok && !json.Valid(got) {
			t.Errorf("%s: %s is not JSON", in, got)
		}
	}
}

func TestBodyKeys(t *testing.T) {
	body := []byte(`{"x":{"q":1},"E":{"old":1},"E":{"b":{"c":1},"a":[],"b":2},"y":1}`)
	if got := BodyKeys(body, "E"); !reflect.DeepEqual(got, []string{"b", "a"}) {
		t.Error(got)
	}
	if got := BodyKeys(body, "y"); got != nil {
		t.Error(got)
	}
}
