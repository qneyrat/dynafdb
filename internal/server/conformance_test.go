package server_test

import (
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/server"
)

// Checks DynamoDB makes before it rejects an invalid attribute value (found
// by the external suites, test/conformance; every answer checked on
// DynamoDB Local).
func TestConfChecksBeforeValues(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	if code, out := post(t, e.url, "CreateTable", []byte(`{"TableName":"conf","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`)); code != 200 {
		t.Fatal(out)
	}
	const (
		mixQuery = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributesToGet} Expression parameters: {KeyConditionExpression}"
		mixScan  = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {ScanFilter} Expression parameters: {FilterExpression}"
		mixUpd   = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {UpdateExpression}"
		badName  = `ExpressionAttributeNames contains invalid key: Syntax error; key: "a"`
		empty    = "ExpressionAttributeNames must not be empty"
		noExpr   = "ExpressionAttributeNames can only be specified when using expressions"
		notNum   = "A value provided cannot be converted into a number"
		longKey  = "ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256"
	)
	long := "#" + strings.Repeat("a", 255)
	deep := strings.Repeat(`{"M":{"a":`, 62) + `{"S":"x"}` + strings.Repeat(`}}`, 62)
	for _, c := range []struct{ name, op, body, want string }{
		{"query mix", "Query", `{"TableName":"conf","KeyConditionExpression":"pk = :p","AttributesToGet":["pk"],"ExpressionAttributeValues":{":p":{"N":"bob"}}}`, mixQuery},
		{"query bad name key", "Query", `{"TableName":"conf","KeyConditionExpression":"pk = :p","ExpressionAttributeNames":{"a":"x"},"ExpressionAttributeValues":{":p":{"N":"bob"}}}`, badName},
		{"query empty names", "Query", `{"TableName":"conf","KeyConditionExpression":"pk = :p","ExpressionAttributeNames":{},"ExpressionAttributeValues":{":p":{"N":"bob"}}}`, empty},
		{"query empty name after the values", "Query", `{"TableName":"conf","KeyConditionExpression":"pk = :p","ExpressionAttributeNames":{"#a":""},"ExpressionAttributeValues":{":p":{"N":"bob"}}}`,
			"ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :p"},
		{"scan mix", "Scan", `{"TableName":"conf","FilterExpression":"a = :n","ScanFilter":{"a":{"ComparisonOperator":"NULL"}},"ExpressionAttributeValues":{":n":{"N":"bob"}}}`, mixScan},
		{"put bad name key", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"}},"ConditionExpression":"#a = :v","ExpressionAttributeNames":{"a":"x"},"ExpressionAttributeValues":{":v":{"N":"bob"}}}`, badName},
		{"put bad item first", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"x":{"N":"bob"}},"ConditionExpression":"#a = :v","ExpressionAttributeNames":{"a":"x"},"ExpressionAttributeValues":{":v":{"S":"q"}}}`, notNum},
		{"update mix", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET a = :c","Expected":{"a":{"Exists":false}},"ExpressionAttributeValues":{":c":{}}}`, mixUpd},
		{"update mix before bad key", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"N":"bob"}},"UpdateExpression":"SET a = :c","Expected":{"a":{"Exists":false}},"ExpressionAttributeValues":{":c":{"S":"x"}}}`, mixUpd},
		{"update empty names", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET a = :c","ExpressionAttributeNames":{},"ExpressionAttributeValues":{":c":{}}}`, empty},
		{"delete names without expression", "DeleteItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"ExpressionAttributeNames":{"#a":"x"},"ExpressionAttributeValues":{":c":{}}}`, noExpr},
		{"Expected structure before the nesting", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"}},"Expected":{"a":{"Value":{"S":"x"},"AttributeValueList":[` + deep + `]}}}`,
			"One or more parameter values were invalid: Value and AttributeValueList cannot be used together for Attribute: a"},
		{"mixed operator before the nesting", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET m = :d","ConditionalOperator":"AND","ExpressionAttributeValues":{":d":` + deep + `}}`,
			"Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {ConditionalOperator} Expression parameters: {UpdateExpression}"},
		{"get bad name key before bad key", "GetItem", `{"TableName":"conf","Key":{"pk":{"N":"bob"}},"ProjectionExpression":"#a","ExpressionAttributeNames":{"a":"x"}}`, badName},
		{"get long name key", "GetItem", `{"TableName":"conf","Key":{"pk":{"S":"a"}},"ProjectionExpression":"#a","ExpressionAttributeNames":{"#a":"","` + long + `":"foo"}}`, longKey},
	} {
		code, out := post(t, e.url, c.op, []byte(c.body))
		msg, _ := out["message"].(string)
		if msg == "" {
			msg, _ = out["Message"].(string)
		}
		if code != 400 || msg != c.want {
			t.Errorf("%s: %d %q, want %q", c.name, code, msg, c.want)
		}
	}
}
