package txn

import (
	"bytes"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// meaningOf is what a token binds of a TransactWriteItems with one member,
// {"Update": {...}} without its table and its key.
func meaningOf(t *testing.T, member, returns string) []byte {
	t.Helper()
	target := `"TableName": "t", `
	if !strings.HasPrefix(member, `{"Put"`) {
		target += `"Key": {"id": {"S": "k"}}, `
	}
	i := strings.Index(member, ": {") + 3
	var in api.TransactWriteItemsInput
	if err := protocol.Unmarshal([]byte(`{"TransactItems": [`+member[:i]+target+member[i:]+`]`+returns+`}`), &in); err != nil {
		t.Fatalf("%s: %v", member, err)
	}
	a, err := newAction(0, in.TransactItems[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := a.parseExpressions(); err != nil {
		t.Fatalf("%s: %v", member, err)
	}
	return writeIdentity(nil, &in, []*action{a}).meaning
}

func sameMeaning(t *testing.T, a, b string, want bool) {
	t.Helper()
	if got := bytes.Equal(meaningOf(t, a, ""), meaningOf(t, b, "")); got != want {
		t.Errorf("%s\n%s\nequal: %v, want %v", a, b, got, want)
	}
}

// Conditions are compared as nested from the right (ExtendDB suite,
// tests/test_transact_token_return_fields.py).
func TestMeaningCondition(t *testing.T) {
	del := func(c string) string {
		return `{"Delete": {"ConditionExpression": "` + c + `"}}`
	}
	p := func(n string) string { return "attribute_exists(" + n + ")" }
	w, x, y, z := p("w"), p("x"), p("y"), p("z")
	for _, c := range []struct {
		a, b string
		same bool
	}{
		{w + " AND " + x, w + "  and (" + x + ")", true},
		{w + " AND " + x, x + " AND " + w, false},
		{w + " AND " + x, w + " OR " + x, false},
		{w + " AND " + x + " AND " + y, w + " AND (" + x + " AND " + y + ")", true},
		{w + " AND " + x + " AND " + y, "(" + w + " AND " + x + ") AND " + y, false},
		{w + " AND " + x + " AND " + y + " AND " + z, w + " AND (" + x + " AND (" + y + " AND " + z + "))", true},
		{w + " AND " + x + " AND " + y + " AND " + z, w + " AND (" + x + " AND " + y + ") AND " + z, false},
		{w + " OR " + x + " OR " + y, w + " OR (" + x + " OR " + y + ")", true},
		{w + " OR " + x + " OR " + y, "(" + w + " OR " + x + ") OR " + y, false},
		{w + " AND " + x + " OR " + y, "(" + w + " AND " + x + ") OR " + y, true},
		{w + " AND " + x + " OR " + y, w + " AND (" + x + " OR " + y + ")", false},
		{"NOT " + w + " AND " + x, "NOT (" + w + " AND " + x + ")", false},
		{"NOT NOT " + w, w, false},
		{"size(x) = size(y)", "size(y) = size(x)", false},
		{"x BETWEEN y AND z", "x BETWEEN z AND y", false},
		{"x IN (y, z)", "x IN (z, y)", false},
		{"x.y = z", "x = z", false},
		{"x[1] = z", "x[2] = z", false},
	} {
		sameMeaning(t, del(c.a), del(c.b), c.same)
	}
}

func TestMeaningMember(t *testing.T) {
	for _, c := range []struct {
		a, b string
		same bool
	}{
		{`{"Put": {"Item": {"id": {"S": "k"}, "n": {"L": [{"N": "10"}]}}}}`, `{"Put": {"Item": {"n": {"L": [{"N": "1e1"}]}, "id": {"S": "k"}}}}`, true},
		{`{"Put": {"Item": {"id": {"S": "k"}, "s": {"NS": ["1", "2"]}}}}`, `{"Put": {"Item": {"id": {"S": "k"}, "s": {"NS": ["2.0", "1"]}}}}`, true},
		{`{"Put": {"Item": {"id": {"S": "k"}, "s": {"SS": ["1", "2"]}}}}`, `{"Put": {"Item": {"id": {"S": "k"}, "s": {"NS": ["1", "2"]}}}}`, false},
		{`{"Put": {"Item": {"id": {"S": "k"}, "s": {"L": [{"S": "1"}, {"S": "2"}]}}}}`, `{"Put": {"Item": {"id": {"S": "k"}, "s": {"L": [{"S": "2"}, {"S": "1"}]}}}}`, false},
		{`{"Put": {"Item": {"id": {"S": "k"}, "b": {"B": "YQ=="}}}}`, `{"Put": {"Item": {"id": {"S": "k"}, "b": {"B": "YQ"}}}}`, true},
		{`{"Put": {"Item": {"id": {"S": "k"}, "b": {"S": "a"}}}}`, `{"Put": {"Item": {"id": {"S": "k"}, "b": {"B": "YQ"}}}}`, false},
		{`{"Put": {"Item": {"id": {"S": "k"}, "a": {"S": "bc"}}}}`, `{"Put": {"Item": {"id": {"S": "k"}, "ab": {"S": "c"}}}}`, false},
		{`{"Delete": {"ReturnValuesOnConditionCheckFailure": "NONE"}}`, `{"Delete": {"ExpressionAttributeNames": {"#a": "b"}}}`, true},
		{`{"Delete": {"ReturnValuesOnConditionCheckFailure": "ALL_OLD"}}`, `{"Delete": {"ReturnValuesOnConditionCheckFailure": "NONE"}}`, false},
		{`{"Delete": {"ConditionExpression": "attribute_exists(x)"}}`, `{"ConditionCheck": {"ConditionExpression": "attribute_exists(x)"}}`, false},
		{`{"Update": {"UpdateExpression": "SET a = :v, b = :v REMOVE c", "ExpressionAttributeValues": {":v": {"N": "1"}}}}`,
			`{"Update": {"UpdateExpression": "remove #c set b=:x, a=(:y)", "ExpressionAttributeNames": {"#c": "c"}, "ExpressionAttributeValues": {":x": {"N": "1.0"}, ":y": {"N": "1"}}}}`, true},
		{`{"Update": {"UpdateExpression": "ADD a :v", "ExpressionAttributeValues": {":v": {"N": "1"}}}}`,
			`{"Update": {"UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": {"N": "1"}}}}`, false},
		{`{"Update": {"UpdateExpression": "SET a = b - :v", "ExpressionAttributeValues": {":v": {"N": "1"}}}}`,
			`{"Update": {"UpdateExpression": "SET a = b + :v", "ExpressionAttributeValues": {":v": {"N": "1"}}}}`, false},
	} {
		sameMeaning(t, c.a, c.b, c.same)
	}
}

func TestMeaningReturns(t *testing.T) {
	const m = `{"Delete": {}}`
	member := strings.Replace(m, "{}}", `{"ConditionExpression": "attribute_exists(x)"}}`, 1)
	none := meaningOf(t, member, "")
	if !bytes.Equal(none, meaningOf(t, member, `, "ReturnConsumedCapacity": "NONE", "ReturnItemCollectionMetrics": "NONE"`)) {
		t.Error("an absent Return member is NONE")
	}
	for _, r := range []string{`"ReturnConsumedCapacity": "TOTAL"`, `"ReturnConsumedCapacity": "INDEXES"`, `"ReturnItemCollectionMetrics": "SIZE"`} {
		if bytes.Equal(none, meaningOf(t, member, ", "+r)) {
			t.Errorf("%s: same as without", r)
		}
	}
}
