// Package protocol tests: strict decoding of request bodies.
package protocol

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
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
	for _, body := range []string{"", "  ", "null", "{}"} {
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

func TestUnmarshalErrors(t *testing.T) {
	cases := []struct {
		body, msg string
	}{
		{`{"TableName":123}`, "NUMBER_VALUE cannot be converted to String"},
		{`{"TableName":true}`, "TRUE_VALUE cannot be converted to String"},
		{`{"TableName":{"a":1}}`, "Start of structure or map found where not expected."},
		{`{"TableName":["a"]}`, "Start of list found where not expected"},
		{`{"Limit":"5"}`, "STRING_VALUE cannot be converted to Integer"},
		{`{"Big":"5"}`, "STRING_VALUE cannot be converted to Long"},
		{`{"Segment":"5"}`, "STRING_VALUE cannot be converted to Integer"},
		{`{"Segment":99999999999}`, "NUMBER_VALUE cannot be converted to Integer"},
		{`{"ConsistentRead":"true"}`, "STRING_VALUE cannot be converted to Boolean"},
		{`{"ConsistentRead":1}`, "NUMBER_VALUE cannot be converted to Boolean"},
		{`{"Names":"a"}`, "STRING_VALUE cannot be converted to List"},
		{`{"ExpressionAttributeNames":[]}`, "Start of list found where not expected"},
		{`{"Nested":"x"}`, "STRING_VALUE cannot be converted to Structure"},
		{`{"Blob":"abc"}`, "Base64 encoded length is expected a multiple of 4 bytes but found: 3"},
		{`{"Blob":"!!!!"}`, "Invalid Base64 character"},
		{`{"Num":"1"}`, "STRING_VALUE cannot be converted to BigDecimal"},
		{`{"Item":"bad"}`, "Supplied AttributeValue is empty"},
		{`[]`, "Start of list found where not expected"},
		{`"x"`, "STRING_VALUE cannot be converted to Structure"},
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
	for _, ok := range []string{"", "{}", "null", "[]", "{} xx", "{}{}", "{\"a\":\"\xff\"}", `"s"`} {
		if err := CheckSyntax([]byte(ok)); err != nil {
			t.Errorf("%q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{"{not json", `{"a":1`, "{", "]"} {
		if err := CheckSyntax([]byte(bad)); !IsError(err, "SerializationException") {
			t.Errorf("%q accepted: %v", bad, err)
		}
	}
}
