package protocol

import (
	"errors"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
)

func TestConstraints(t *testing.T) {
	var c Constraints
	if err := c.Err(); err != nil {
		t.Fatalf("no fault: %v", err)
	}
	message := func() string {
		e, ok := AsError(c.Err())
		if !ok || e.Name() != "ValidationException" {
			t.Fatalf("%v", c.Err())
		}
		return e.Message
	}
	c.At("Limit", AtLeast(1))
	const limit = "Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1"
	if got := message(); got != "1 validation error detected: "+limit {
		t.Error(got)
	}
	c.Value("X", "select", Enum("A", "B"))
	c.Null("key")
	want := "3 validation errors detected: " + limit +
		"; Value 'X' at 'select' failed to satisfy constraint: Member must satisfy enum value set: [A, B]" +
		"; Value null at 'key' failed to satisfy constraint: Member must not be null"
	if got := message(); got != want {
		t.Error(got)
	}
}

func TestWithValidationPrefix(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"Invalid UpdateExpression", "1 validation error detected: Invalid UpdateExpression"},
		{"1 validation error detected: x", "1 validation error detected: x"},
		{"12 validation errors detected: x; y", "12 validation errors detected: x; y"},
	} {
		in := NewValidationException(c.in)
		e, _ := AsError(WithValidationPrefix(in))
		if e == nil || e.Message != c.want || e.Name() != "ValidationException" {
			t.Errorf("%q: %v", c.in, e)
		}
		if src, _ := AsError(in); src.Message != c.in {
			t.Errorf("%q: the original error changed", c.in)
		}
	}
	other := errors.New("x")
	if WithValidationPrefix(other) != other {
		t.Error("a foreign error changed")
	}
	nf := NewResourceNotFoundException("x")
	if e, _ := AsError(WithValidationPrefix(nf)); e.Message != "x" {
		t.Error("only a ValidationException has the prefix")
	}
}

// OlderChecks: the bodies the service answers with its older checks, and the
// member each fault belongs to.
func TestOlderChecks(t *testing.T) {
	deep := func(n int) string { return strings.Repeat(`{"L":[`, n) + `{"S":"x"}` + strings.Repeat(`]}`, n) }
	for _, c := range []struct {
		name, body, member string
		older              bool
	}{
		{"bad number", `{"ExpressionAttributeValues":{":v":{"N":"bob"}}}`, "ExpressionAttributeValues", false},
		{"no type", `{"ExpressionAttributeValues":{":v":{}}}`, "ExpressionAttributeValues", true},
		{"null value", `{"ExpressionAttributeValues":{":v":null}}`, "ExpressionAttributeValues", true},
		{"unknown type", `{"Item":{"a":{"X":"1"}}}`, "Item", true},
		{"two types", `{"Item":{"a":{"S":"1","N":"1"}}}`, "Item", true},
		{"no type, nested", `{"Item":{"a":{"M":{"b":{"L":[{}]}}}}}`, "Item", true},
		{"nested over the limit", `{"Item":{"a":` + deep(40) + `}}`, "Item", false},
		{"128 JSON levels", `{"Item":{"a":` + deep(64) + `}}`, "Item", true},
	} {
		var in api.PutItemInput
		err := Unmarshal([]byte(c.body), &in)
		if err == nil {
			t.Errorf("%s: accepted", c.name)
			continue
		}
		if got := OlderChecks(err); got != c.older {
			t.Errorf("%s: older %v (%v)", c.name, got, err)
		}
		for _, m := range []string{"Item", "ExpressionAttributeValues"} {
			if got := InvalidMember(err, m) != nil; got != (m == c.member) {
				t.Errorf("%s: fault in %s: %v", c.name, m, got)
			}
		}
	}
	if OlderChecks(nil) || OlderChecks(NewValidationException("x")) {
		t.Error("older checks without an undecodable body")
	}
}
