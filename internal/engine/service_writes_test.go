package engine_test

import (
	"context"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Answers of the service that DynamoDB Local does not give (decision D13),
// measured by the ExtendDB suite.

const confLSI = `{"TableName":"%","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},` +
	`{"AttributeName":"l","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],` +
	`"LocalSecondaryIndexes":[{"IndexName":"lsi","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],` +
	`"Projection":{"ProjectionType":"ALL"}}],"BillingMode":"PAY_PER_REQUEST"}`

// jsonCall runs one request and returns its answer, or its error, as JSON.
func jsonCaller(t *testing.T, creates ...string) func(op, body string) string {
	t.Helper()
	ctx := context.Background()
	e, cat := newEngine(t)
	for _, c := range creates {
		var in api.CreateTableInput
		if err := protocol.Unmarshal([]byte(c), &in); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.CreateTable(ctx, &in); err != nil {
			t.Fatal(err)
		}
	}
	return func(op, body string) string {
		t.Helper()
		out, err := callConf(ctx, e, op, []byte(body))
		if err != nil {
			pe, ok := protocol.AsError(err)
			if !ok {
				t.Fatalf("%s %s: %v", op, body, err)
			}
			return pe.Message
		}
		return jsonString(asJSON(t, out))
	}
}

// An update made only of REMOVE does not create the item; a DELETE or a SET
// does.
func TestServiceRemoveOnlyUpdate(t *testing.T) {
	call := jsonCaller(t, confCreateSK)
	for _, c := range []struct{ name, update, want string }{
		{"REMOVE", `"UpdateExpression":"REMOVE a, b.c"`, `{}`},
		{"REMOVE and SET", `"UpdateExpression":"REMOVE a SET b = :v","ExpressionAttributeValues":{":v":{"S":"x"}}`,
			`{"Item":{"b":{"S":"x"},"pk":{"S":"REMOVE and SET"},"sk":{"S":"1"}}}`},
	} {
		key := `"TableName":"conf","Key":{"pk":{"S":"` + c.name + `"},"sk":{"S":"1"}}`
		if got := call("UpdateItem", `{`+key+`,`+c.update+`}`); got != `{}` {
			t.Errorf("%s: %s", c.name, got)
		}
		if got := call("GetItem", `{`+key+`}`); got != c.want {
			t.Errorf("%s: item %s, want %s", c.name, got, c.want)
		}
	}
	// The condition is still checked.
	got := call("UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"x"},"sk":{"S":"1"}},"UpdateExpression":"REMOVE a","ConditionExpression":"attribute_exists(pk)"}`)
	if got != "The conditional request failed" {
		t.Errorf("failed condition: %s", got)
	}
}

// UPDATED_OLD and UPDATED_NEW return the paths of the actions, not the whole
// top-level attributes.
func TestServiceUpdatedAttributes(t *testing.T) {
	call := jsonCaller(t, confCreateSK)
	const key = `"TableName":"conf","Key":{"pk":{"S":"a"},"sk":{"S":"1"}}`
	for _, c := range []struct{ values, want string }{
		{"UPDATED_OLD", `{"Attributes":{"l":{"L":[{"S":"z"}]},"m":{"M":{"a":{"S":"1"}}}}}`},
		{"UPDATED_NEW", `{"Attributes":{"l":{"L":[{"S":"n"}]},"m":{"M":{"a":{"S":"n"}}}}}`},
	} {
		call("PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"sk":{"S":"1"},"m":{"M":{"a":{"S":"1"},"b":{"S":"2"}}},"l":{"L":[{"S":"y"},{"S":"z"}]}}}`)
		got := call("UpdateItem", `{`+key+`,"UpdateExpression":"SET m.a = :n, l[1] = :n","ExpressionAttributeValues":{":n":{"S":"n"}},"ReturnValues":"`+c.values+`"}`)
		if got != c.want {
			t.Errorf("%s: %s, want %s", c.values, got, c.want)
		}
	}
}

// ItemCollectionMetrics: one entry per collection written, for a table with
// a local index only.
func TestServiceItemCollectionMetrics(t *testing.T) {
	lsi := strings.Replace(confLSI, "%", "lsi", 1)
	call := jsonCaller(t, confCreateSK, lsi)
	one := `{"ItemCollectionKey":{"pk":{"S":"a"}},"SizeEstimateRangeGB":[0,1]}`
	const size = `"ReturnItemCollectionMetrics":"SIZE"`
	put := func(pk, sk string) string {
		return `{"PutRequest":{"Item":{"pk":{"S":"` + pk + `"},"sk":{"S":"` + sk + `"}}}}`
	}
	for _, c := range []struct{ name, op, body, want string }{
		{"put", "PutItem", `{"TableName":"lsi","Item":{"pk":{"S":"a"},"sk":{"S":"1"}},` + size + `}`, `{"ItemCollectionMetrics":` + one + `}`},
		{"update that writes nothing", "UpdateItem", `{"TableName":"lsi","Key":{"pk":{"S":"a"},"sk":{"S":"2"}},"UpdateExpression":"REMOVE x",` + size + `}`, `{"ItemCollectionMetrics":` + one + `}`},
		{"delete of nothing", "DeleteItem", `{"TableName":"lsi","Key":{"pk":{"S":"a"},"sk":{"S":"3"}},` + size + `}`, `{"ItemCollectionMetrics":` + one + `}`},
		{"not asked", "PutItem", `{"TableName":"lsi","Item":{"pk":{"S":"a"},"sk":{"S":"1"}}}`, `{}`},
		{"no local index", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"sk":{"S":"1"}},` + size + `}`, `{}`},
		{"batch", "BatchWriteItem", `{"RequestItems":{"lsi":[` + put("a", "1") + `,` + put("a", "2") + `],"conf":[` + put("a", "1") + `]},` + size + `}`,
			`{"ItemCollectionMetrics":{"lsi":[` + one + `]},"UnprocessedItems":{}}`},
		{"batch without local index", "BatchWriteItem", `{"RequestItems":{"conf":[` + put("a", "1") + `]},` + size + `}`,
			`{"ItemCollectionMetrics":{},"UnprocessedItems":{}}`},
	} {
		if got := call(c.op, c.body); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}

// deep is a value of n lists around a string.
func deep(n int) string {
	return strings.Repeat(`{"L":[`, n) + `{"S":"x"}` + strings.Repeat(`]}`, n)
}

// A value one level deeper than an item allows, legacy Expected operators,
// and the length of attribute names.
func TestServiceWriteChecks(t *testing.T) {
	const pfx = "1 validation error detected: "
	long, limit := s(types.MaxAttributeName+1), s(types.MaxAttributeName)
	upd := func(vals string) string {
		return `{"TableName":"conf","Key":{"pk":{"S":"a"}},"ConditionExpression":"a = :v","ExpressionAttributeValues":{":v":` + vals + `}}`
	}
	expected := func(cond string) string {
		return `{"TableName":"conf","Item":{"pk":{"S":"a"}},"Expected":{"a":` + cond + `}}`
	}
	runConfCases(t, nil, []confCase{
		{"value at the depth limit", "DeleteItem", upd(deep(types.MaxNesting)), "The conditional request failed"},
		{"value too deep", "DeleteItem", upd(deep(types.MaxNesting + 1)), pfx + types.MsgNesting},
		{"unknown operator", "PutItem", expected(`{"ComparisonOperator":"LIKE","AttributeValueList":[{"S":"x"}]}`),
			pfx + "Value 'LIKE' at 'expected.a.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: " +
				"[IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]"},
		{"inverted range", "PutItem", expected(`{"ComparisonOperator":"BETWEEN","AttributeValueList":[{"N":"2"},{"N":"1"}]}`),
			pfx + "One or more parameter values were invalid: The BETWEEN condition was provided a range where the lower bound is greater than the upper bound"},
		{"name at the limit", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"` + limit + `":{"S":"x"}}}`, ""},
		{"long name", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"` + long + `":{"S":"x"}}}`, types.MsgNameTooLarge},
		{"long map key", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"l":{"L":[{"M":{"` + long + `":{"S":"x"}}}]}}}`, types.MsgNameTooLarge},
		{"long name of a legacy update", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"AttributeUpdates":{"` + long + `":{"Action":"PUT","Value":{"S":"x"}}}}`,
			pfx + types.MsgNameTooLarge},
		{"long placeholder value", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"UpdateExpression":"REMOVE #n","ExpressionAttributeNames":{"#n":"` + long + `"}}`,
			pfx + types.MsgNameTooLarge + " for key #n"},
		{"long placeholder value of a read", "GetItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"ProjectionExpression":"#n","ExpressionAttributeNames":{"#n":"` + long + `"}}`,
			"ExpressionAttributeNames contains invalid value: " + types.MsgNameTooLarge + " for key #n"},
	})
}
