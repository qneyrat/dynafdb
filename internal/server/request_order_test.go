package server_test

import (
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/server"
)

// The checks the service makes before it looks the table up (engine,
// request.go) answer the same on a table and on a missing one; those that
// need the table come after ResourceNotFoundException. The three writes
// prefix the former. Expectations measured on Amazon DynamoDB by the ExtendDB
// suite.
func TestRequestStageBeforeTheTable(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "stage", "")
	const (
		prefix   = "1 validation error detected: "
		notFound = "Requested resource not found"
		key      = `"Key":{"pk":{"S":"a"}}`
		emptyExp = "Expression: The expression can not be empty;"
		mix      = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: "
	)
	for _, c := range []struct{ name, op, members, want string }{
		{"empty condition", "PutItem", `"Item":{"pk":{"S":"a"}},"ConditionExpression":""`, prefix + "Invalid Condition" + emptyExp},
		{"empty condition", "DeleteItem", key + `,"ConditionExpression":""`, prefix + "Invalid Condition" + emptyExp},
		{"empty update", "UpdateItem", key + `,"UpdateExpression":""`, prefix + "Invalid Update" + emptyExp},
		{"condition before update", "UpdateItem", key + `,"UpdateExpression":"","ConditionExpression":""`, prefix + "Invalid Condition" + emptyExp},
		{"empty projection", "GetItem", key + `,"ProjectionExpression":""`, "Invalid Projection" + emptyExp},
		{"empty filter", "Query", `"KeyConditionExpression":"pk = :p","FilterExpression":"","ExpressionAttributeValues":{":p":{"S":"a"}}`, "Invalid Filter" + emptyExp},
		{"empty filter", "Scan", `"FilterExpression":""`, "Invalid Filter" + emptyExp},
		{"mixed parameters have no prefix", "DeleteItem", key + `,"ConditionExpression":"attribute_exists(pk)","Expected":{"a":{"Exists":false}}`,
			mix + "{Expected} Expression parameters: {ConditionExpression}"},
		{"ReturnValues has no prefix", "PutItem", `"Item":{"pk":{"S":"a"}},"ReturnValues":"UPDATED_NEW"`, "ReturnValues can only be ALL_OLD or NONE"},
		{"enum", "GetItem", key + `,"ReturnConsumedCapacity":"X"`,
			prefix + "Value 'X' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"},
		{"ranges reported together", "Scan", `"Limit":0,"Segment":-1,"TotalSegments":2`,
			"2 validation errors detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1; " +
				"Value at 'Segment' failed to satisfy constraint: Member must have value greater than or equal to 0"},
		{"over the maximum", "Scan", `"Segment":1000000,"TotalSegments":1000000`,
			prefix + "Value '1000000' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 999999"},
		{"names without expression", "GetItem", key + `,"ExpressionAttributeNames":{"#a":"a"}`, "ExpressionAttributeNames can only be specified when using expressions"},
	} {
		for _, table := range []string{"stage", "stage_missing"} {
			st, _, m := confCall(t, e.url, "DynamoDB_20120810."+c.op, `{"TableName":"`+table+`",`+c.members+`}`)
			checkAnswer(t, c.op+" "+c.name+" on "+table, st, m, confAnswer{400, "ValidationException", c.want, nil})
		}
	}
	// What needs the table: on a missing one, the lookup answers.
	for _, c := range []struct{ name, op, members string }{
		{"key of the wrong type", "PutItem", `"Item":{"pk":{"N":"1"}}`},
		{"key of the wrong type", "GetItem", `"Key":{"pk":{"N":"1"}}`},
		{"no key attribute", "DeleteItem", `"Key":{"x":{"S":"1"}}`},
		{"oversized item", "PutItem", `"Item":{"pk":{"S":"a"},"x":{"S":"` + strings.Repeat("x", 410000) + `"}}`},
		{"missing index", "Scan", `"IndexName":"nope"`},
		{"condition on no key", "Query", `"KeyConditionExpression":"zz = :p","ExpressionAttributeValues":{":p":{"S":"a"}}`},
	} {
		st, _, m := confCall(t, e.url, "DynamoDB_20120810."+c.op, `{"TableName":"stage",`+c.members+`}`)
		if typ, _ := m["__type"].(string); st != 400 || !strings.HasSuffix(typ, "#ValidationException") {
			t.Errorf("%s %s on the table: %d %v", c.op, c.name, st, m)
		}
		st, _, m = confCall(t, e.url, "DynamoDB_20120810."+c.op, `{"TableName":"stage_missing",`+c.members+`}`)
		checkAnswer(t, c.op+" "+c.name+" on a missing table", st, m, confAnswer{400, "ResourceNotFoundException", notFound, nil})
	}
}
