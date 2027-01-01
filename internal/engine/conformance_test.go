package engine_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Cases found by the external suites (test/conformance), each checked on
// DynamoDB Local: request body -> expected error message ("" = accepted).
type confCase struct {
	name string
	op   string
	body string
	want string
}

func runConfCases(t *testing.T, setup []confCase, cases []confCase) {
	t.Helper()
	runConfCasesOn(t, `{"TableName":"conf","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`, setup, cases)
}

// confCreate is a table "conf" with an S partition key pk and an S sort key sk.
const confCreateSK = `{"TableName":"conf","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},` +
	`{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},` +
	`{"AttributeName":"sk","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST"}`

func runConfCasesOn(t *testing.T, create string, setup []confCase, cases []confCase) {
	t.Helper()
	ctx := context.Background()
	e, cat := newEngine(t)
	var in api.CreateTableInput
	if err := protocol.Unmarshal([]byte(create), &in); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateTable(ctx, &in); err != nil {
		t.Fatal(err)
	}
	for _, c := range append(setup, cases...) {
		_, err := callConf(ctx, e, c.op, []byte(c.body))
		got := ""
		if err != nil {
			pe, ok := protocol.AsError(err)
			if !ok {
				t.Fatalf("%s: %v", c.name, err)
			}
			got = pe.Message
		}
		if got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

func callConf(ctx context.Context, e *engine.Engine, op string, body []byte) (any, error) {
	dec := func(v any) error { return protocol.Unmarshal(body, v) }
	switch op {
	case "Query":
		var in api.QueryInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.Query(ctx, &in)
	case "Scan":
		var in api.ScanInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.Scan(ctx, &in)
	case "BatchGetItem":
		var in api.BatchGetItemInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.BatchGetItem(ctx, &in)
	case "BatchWriteItem":
		var in api.BatchWriteItemInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.BatchWriteItem(ctx, &in)
	}
	return callItem(ctx, e, op, body)
}

func s(n int) string { return strings.Repeat("x", n) }

func js(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// UpdateItem's statement limit (expr.Update.StatementSize): checked after the
// expressions, with the table, whatever the item holds.
func TestConfUpdateStatementSize(t *testing.T) {
	const tooLarge = "Item size to update has exceeded the maximum allowed size"
	put := func(item map[string]any) string {
		return js(map[string]any{"TableName": "conf", "Item": item})
	}
	upd := func(ue string, vals map[string]any, extra map[string]any) string {
		m := map[string]any{"TableName": "conf", "Key": map[string]any{"pk": map[string]any{"S": "a"}}, "UpdateExpression": ue, "ExpressionAttributeValues": vals}
		for k, v := range extra {
			m[k] = v
		}
		return js(m)
	}
	sv := func(n int) map[string]any { return map[string]any{"S": s(n)} }
	setup := []confCase{{name: "seed", op: "PutItem", body: put(map[string]any{"pk": map[string]any{"S": "a"}, "c": map[string]any{"S": "z"}, "d": map[string]any{"S": "z"}})}}
	cases := []confCase{
		{"held, at limit", "UpdateItem", upd("SET c = if_not_exists(c, :v)", map[string]any{":v": sv(409599)}, nil), ""},
		{"held, one more", "UpdateItem", upd("SET c = if_not_exists(c, :v)", map[string]any{":v": sv(409600)}, nil), tooLarge},
		{"value used twice", "UpdateItem", upd("SET c = if_not_exists(c, :v), d = if_not_exists(d, :v)", map[string]any{":v": sv(204800)}, nil), tooLarge},
		{"value used twice, at limit", "UpdateItem", upd("SET c = if_not_exists(c, :v), d = if_not_exists(d, :v)", map[string]any{":v": sv(204799)}, nil), ""},
		{"after the condition", "UpdateItem", upd("SET c = if_not_exists(c, :v)", map[string]any{":v": sv(409600)}, map[string]any{"ConditionExpression": "c <>"}),
			`1 validation error detected: Invalid ConditionExpression: Syntax error; token: "<EOF>", near: "<>"`},
		{"before a missing operand", "UpdateItem", upd("SET c = if_not_exists(c, :v), e = f + :one", map[string]any{":v": sv(409600), ":one": map[string]any{"N": "1"}}, nil), tooLarge},
		{"DELETE counts nothing", "UpdateItem", upd("DELETE s :v", map[string]any{":v": map[string]any{"SS": []string{s(409600)}}}, nil), ""},
		{"legacy PUT", "UpdateItem", js(map[string]any{"TableName": "conf", "Key": map[string]any{"pk": map[string]any{"S": "a"}},
			"AttributeUpdates": map[string]any{"c": map[string]any{"Action": "PUT", "Value": sv(409600)}}}), tooLarge},
		{"legacy DELETE", "UpdateItem", js(map[string]any{"TableName": "conf", "Key": map[string]any{"pk": map[string]any{"S": "a"}},
			"AttributeUpdates": map[string]any{"s": map[string]any{"Action": "DELETE", "Value": map[string]any{"SS": []string{s(409600)}}}}}), ""},
	}
	runConfCases(t, setup, cases)
}

// Query key condition values: empty key values, then the sort key size,
// after the key schema checks and before ExclusiveStartKey.
func TestConfQueryKeyValues(t *testing.T) {
	const (
		emptyPK  = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk"
		emptySK  = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: sk"
		rangeBig = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
		mismatch = "One or more parameter values were invalid: Condition parameter type does not match schema type"
	)
	q := func(kce string, vals map[string]any, extra map[string]any) string {
		m := map[string]any{"TableName": "conf", "KeyConditionExpression": kce, "ExpressionAttributeValues": vals}
		for k, v := range extra {
			m[k] = v
		}
		return js(m)
	}
	str := func(v string) map[string]any { return map[string]any{"S": v} }
	kc := func(op string, vals ...any) map[string]any {
		return map[string]any{"ComparisonOperator": op, "AttributeValueList": vals}
	}
	legacy := func(conds map[string]any) string {
		return js(map[string]any{"TableName": "conf", "KeyConditions": conds})
	}
	cases := []confCase{
		{"empty pk", "Query", q("pk = :p", map[string]any{":p": str("")}, nil), emptyPK},
		{"empty sk", "Query", q("pk = :p AND sk > :e", map[string]any{":p": str("p"), ":e": str("")}, nil), emptySK},
		{"empty between bound", "Query", q("pk = :p AND sk BETWEEN :e AND :a", map[string]any{":p": str("p"), ":e": str(""), ":a": str("a")}, nil), emptySK},
		{"empty pk before big sk", "Query", q("pk = :p AND sk = :b", map[string]any{":p": str(""), ":b": str(s(1025))}, nil), emptyPK},
		{"type before empty", "Query", q("pk = :p AND sk = :n", map[string]any{":p": str(""), ":n": map[string]any{"N": "1"}}, nil), mismatch},
		{"empty before start key", "Query", q("pk = :p", map[string]any{":p": str("")}, map[string]any{"ExclusiveStartKey": map[string]any{"zz": str("x")}}), emptyPK},
		{"legacy empty sk", "Query", legacy(map[string]any{"pk": kc("EQ", str("p")), "sk": kc("BEGINS_WITH", str(""))}), emptySK},
		{"sk 1024", "Query", q("pk = :p AND sk = :b", map[string]any{":p": str("p"), ":b": str(s(1024))}, nil), ""},
		{"sk 1025", "Query", q("pk = :p AND begins_with(sk, :b)", map[string]any{":p": str("p"), ":b": str(s(1025))}, nil), rangeBig},
		{"between larger bound", "Query", q("pk = :p AND sk BETWEEN :a AND :b", map[string]any{":p": str("p"), ":a": str("a"), ":b": str(s(1025))}, nil), rangeBig},
		{"between two 600-byte bounds", "Query", q("pk = :p AND sk BETWEEN :a AND :b", map[string]any{":p": str("p"), ":a": str(s(600)), ":b": str(s(600) + "y")}, nil), ""},
		{"big sk before start key", "Query", q("pk = :p AND sk = :b", map[string]any{":p": str("p"), ":b": str(s(1025))}, map[string]any{"ExclusiveStartKey": map[string]any{"zz": str("x")}}), rangeBig},
		{"legacy sk 1025", "Query", legacy(map[string]any{"pk": kc("EQ", str("p")), "sk": kc("EQ", str(s(1025)))}), rangeBig},
	}
	runConfCasesOn(t, confCreateSK, nil, cases)
}

// A table Query page cut by Limit on the far bound of the key condition has
// no LastEvaluatedKey, and a start key at that bound is refused.
func TestConfQueryFarBound(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	var in api.CreateTableInput
	if err := protocol.Unmarshal([]byte(confCreateSK), &in); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateTable(ctx, &in); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		body := js(map[string]any{"TableName": "conf", "Item": map[string]any{"pk": map[string]any{"S": "p"}, "sk": map[string]any{"S": "s" + string(rune('0'+i))}}})
		if _, err := callConf(ctx, e, "PutItem", []byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	query := func(kce string, vals map[string]string, limit int, forward bool, esk string) (*api.QueryOutput, error) {
		v := map[string]any{":p": map[string]any{"S": "p"}}
		for k, x := range vals {
			v[k] = map[string]any{"S": x}
		}
		m := map[string]any{"TableName": "conf", "KeyConditionExpression": kce, "ExpressionAttributeValues": v, "Limit": limit, "ScanIndexForward": forward}
		if esk != "" {
			m["ExclusiveStartKey"] = map[string]any{"pk": map[string]any{"S": "p"}, "sk": map[string]any{"S": esk}}
		}
		out, err := callConf(ctx, e, "Query", []byte(js(m)))
		if err != nil {
			return nil, err
		}
		return out.(*api.QueryOutput), nil
	}
	for _, c := range []struct {
		kce     string
		vals    map[string]string
		limit   int
		forward bool
		lek     bool
	}{
		{"pk = :p AND sk BETWEEN :lo AND :hi", map[string]string{":lo": "s1", ":hi": "s3"}, 3, true, false},
		{"pk = :p AND sk BETWEEN :lo AND :hi", map[string]string{":lo": "s1", ":hi": "s3"}, 2, false, true},
		{"pk = :p AND sk <= :v", map[string]string{":v": "s3"}, 3, true, false},
		{"pk = :p AND sk < :v", map[string]string{":v": "s4"}, 3, true, true},
		{"pk = :p AND sk >= :v", map[string]string{":v": "s3"}, 3, false, false},
		{"pk = :p AND sk = :v", map[string]string{":v": "s3"}, 1, true, false},
		{"pk = :p AND begins_with(sk, :v)", map[string]string{":v": "s"}, 5, true, true},
	} {
		out, err := query(c.kce, c.vals, c.limit, c.forward, "")
		if err != nil {
			t.Fatalf("%s: %v", c.kce, err)
		}
		if got := out.LastEvaluatedKey != nil; got != c.lek {
			t.Errorf("%s limit %d forward %v: LastEvaluatedKey %v, want %v", c.kce, c.limit, c.forward, got, c.lek)
		}
	}
	const predicate = "The provided starting key does not match the range key predicate"
	for _, c := range []struct {
		kce     string
		vals    map[string]string
		forward bool
		esk     string
		want    string
	}{
		{"pk = :p AND sk <= :v", map[string]string{":v": "s3"}, true, "s3", predicate},
		{"pk = :p AND sk <= :v", map[string]string{":v": "s3"}, false, "s3", ""},
		{"pk = :p AND sk >= :v", map[string]string{":v": "s3"}, false, "s3", predicate},
		{"pk = :p AND sk >= :v", map[string]string{":v": "s3"}, true, "s3", ""},
		{"pk = :p AND sk BETWEEN :lo AND :hi", map[string]string{":lo": "s1", ":hi": "s3"}, true, "s3", predicate},
		{"pk = :p AND sk BETWEEN :lo AND :hi", map[string]string{":lo": "s1", ":hi": "s3"}, false, "s1", predicate},
		{"pk = :p AND sk BETWEEN :lo AND :hi", map[string]string{":lo": "s1", ":hi": "s3"}, true, "s1", ""},
		{"pk = :p AND sk = :v", map[string]string{":v": "s3"}, true, "s3", engine.MsgStartKeyExclusive}, // DynamoDB Local: an empty page
		{"pk = :p AND sk = :v", map[string]string{":v": "s3"}, false, "s3", engine.MsgStartKeyExclusive},
	} {
		_, err := query(c.kce, c.vals, 10, c.forward, c.esk)
		got := ""
		if pe, ok := protocol.AsError(err); ok {
			got = pe.Message
		} else if err != nil {
			t.Fatal(err)
		}
		if got != c.want {
			t.Errorf("%s forward %v esk %s: %q, want %q", c.kce, c.forward, c.esk, got, c.want)
		}
	}
}

// BatchGetItem: ExpressionAttributeNames without a ProjectionExpression,
// then projections mixed across tables, come before every other check.
func TestConfBatchGetProjectionMix(t *testing.T) {
	const (
		mix     = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"
		noExpr  = "ExpressionAttributeNames can only be specified when using expressions"
		tooMany = "Too many items requested for the BatchGetItem call"
	)
	key := func(v string) map[string]any { return map[string]any{"pk": map[string]any{"S": v}} }
	keys := func(n int) []any {
		out := make([]any, n)
		for i := range out {
			out[i] = key(strings.Repeat("k", i+1))
		}
		return out
	}
	bg := func(ri map[string]any) string { return js(map[string]any{"RequestItems": ri}) }
	cases := []confCase{
		{"mixed across tables", "BatchGetItem", bg(map[string]any{
			"conf":  map[string]any{"Keys": []any{key("a")}, "ProjectionExpression": "pk"},
			"other": map[string]any{"Keys": []any{key("b")}, "AttributesToGet": []string{"pk"}}}), mix},
		{"mixed before duplicates", "BatchGetItem", bg(map[string]any{
			"conf":  map[string]any{"Keys": []any{key("a")}, "ProjectionExpression": "pk"},
			"other": map[string]any{"Keys": []any{key("b"), key("b")}, "AttributesToGet": []string{"pk"}}}), mix},
		{"mixed before the key count", "BatchGetItem", bg(map[string]any{
			"conf":  map[string]any{"Keys": keys(51), "ProjectionExpression": "pk"},
			"other": map[string]any{"Keys": keys(50), "AttributesToGet": []string{"pk"}}}), mix},
		{"names without expression first", "BatchGetItem", bg(map[string]any{
			"conf":  map[string]any{"Keys": []any{key("a")}, "ExpressionAttributeNames": map[string]string{"#x": "x"}, "AttributesToGet": []string{"pk"}},
			"other": map[string]any{"Keys": []any{key("b")}, "ProjectionExpression": "pk"}}), noExpr},
		{"projection before the key count", "BatchGetItem", bg(map[string]any{
			"conf":  map[string]any{"Keys": keys(51), "ProjectionExpression": "#y"},
			"other": map[string]any{"Keys": keys(50)}}), "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #y"},
		{"key count before the tables", "BatchGetItem", bg(map[string]any{
			"conf":   map[string]any{"Keys": keys(51)},
			"absent": map[string]any{"Keys": keys(50)}}), tooMany},
		{"key count of a table", "BatchGetItem", bg(map[string]any{"conf": map[string]any{"Keys": keys(101)}, "other": map[string]any{"Keys": []any{}}}),
			"2 validation errors detected: Value at 'RequestItems.conf.member.Keys' failed to satisfy constraint: Member must have length less than or equal to 100; " +
				"Value at 'RequestItems.other.member.Keys' failed to satisfy constraint: Member must have length greater than or equal to 1"},
	}
	runConfCases(t, nil, cases)
}

// BatchWriteItem: the numbers of tables and of requests per table, then every
// body, then the number of requests, then the tables.
func TestConfBatchWriteCounts(t *testing.T) {
	const (
		tooMany = "Too many items requested for the BatchWriteItem call"
		most    = "Member must have length less than or equal to 25"
		perList = "Map value must satisfy constraint: [" + most + ", Member must have length greater than or equal to 1]"
	)
	puts := func(n int, attrs ...string) []any {
		out := make([]any, n)
		for i := range out {
			item := map[string]any{"pk": map[string]any{"S": strings.Repeat("k", i+1)}}
			for _, a := range attrs {
				item[a] = map[string]any{"S": "v"}
			}
			out[i] = map[string]any{"PutRequest": map[string]any{"Item": item}}
		}
		return out
	}
	bw := func(ri map[string]any) string { return js(map[string]any{"RequestItems": ri}) }
	quoted := func(n int) string { return strings.TrimSuffix(strings.Repeat("WriteRequest, ", n), ", ") }
	tables, value := map[string]any{}, ""
	for c := 'a'; c <= 'z'; c++ {
		tables["absent-"+string(c)] = puts(1)
		value += "absent-" + string(c) + "=[WriteRequest], "
	}
	runConfCases(t, nil, []confCase{
		{"a list too long and an empty one", "BatchWriteItem", bw(map[string]any{"conf": puts(26), "absent": []any{}}),
			"1 validation error detected: Value '{absent=[], conf=[" + quoted(26) + "]}' at 'requestItems' failed to satisfy constraint: " + perList},
		{"tables", "BatchWriteItem", bw(tables),
			"1 validation error detected: Value '{" + strings.TrimSuffix(value, ", ") + "}' at 'requestItems' failed to satisfy constraint: " + most},
		{"total before the tables", "BatchWriteItem", bw(map[string]any{"conf": puts(13), "absent": puts(13)}), tooMany},
		{"a body before the total", "BatchWriteItem", bw(map[string]any{"conf": puts(13, strings.Repeat("a", 65536)), "absent": puts(13)}),
			"Attribute name is too large, must be less than 65536 bytes"},
	})
}

// Legacy conditions: operand types, ConditionalOperator in the mixing
// message, empty maps, the size of Expected.
func TestConfLegacyConditions(t *testing.T) {
	const (
		sameType = "One or more parameter values were invalid: AttributeValues inside AttributeValueList must be of same type"
		withoutE = "ConditionalOperator cannot be used without Filter or Expected"
		tooLarge = "Item size has exceeded the maximum allowed size"
		mixPrefx = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: "
		prefix   = "1 validation error detected: "
	)
	str := func(v string) map[string]any { return map[string]any{"S": v} }
	num := map[string]any{"N": "1"}
	list := map[string]any{"L": []any{}}
	scan := func(filter map[string]any, extra map[string]any) string {
		m := map[string]any{"TableName": "conf", "ScanFilter": filter}
		for k, v := range extra {
			m[k] = v
		}
		return js(m)
	}
	cond := func(op string, vals ...any) map[string]any {
		return map[string]any{"ComparisonOperator": op, "AttributeValueList": vals}
	}
	key := map[string]any{"pk": str("a")}
	big := map[string]any{"v": map[string]any{"ComparisonOperator": "EQ", "AttributeValueList": []any{str(s(409599))}}}
	cases := []confCase{
		{"empty filter with operator", "Scan", scan(map[string]any{}, map[string]any{"ConditionalOperator": "AND"}), withoutE},
		{"IN of two types", "Scan", scan(map[string]any{"f": cond("IN", str("a"), num)}, nil), sameType},
		{"BETWEEN, a list first", "Scan", scan(map[string]any{"f": cond("BETWEEN", list, num)}, nil), "One or more parameter values were invalid: ComparisonOperator BETWEEN is not valid for L AttributeValue type"},
		{"BETWEEN of two types", "Scan", scan(map[string]any{"f": cond("BETWEEN", num, list)}, nil), sameType},
		{"IN of 300 values", "Scan", scan(map[string]any{"f": cond("IN", func() []any {
			out := make([]any, 300)
			for i := range out {
				out[i] = map[string]any{"N": strings.Repeat("1", i%30+1) + "0" + string(rune('0'+i%10))}
			}
			return out
		}()...)}, nil), ""},
		{"CONTAINS a BOOL", "Scan", scan(map[string]any{"f": cond("CONTAINS", map[string]any{"BOOL": true})}, nil), ""},
		{"NOT_CONTAINS a NULL", "Scan", scan(map[string]any{"f": cond("NOT_CONTAINS", map[string]any{"NULL": true})}, nil), ""},
		{"put operator and expression", "PutItem", js(map[string]any{"TableName": "conf", "Item": key, "ConditionalOperator": "AND", "ConditionExpression": "attribute_exists(x)"}),
			mixPrefx + "{ConditionalOperator} Expression parameters: {ConditionExpression}"},
		{"update every member", "UpdateItem", js(map[string]any{"TableName": "conf", "Key": key, "ConditionalOperator": "OR",
			"Expected": map[string]any{"x": map[string]any{"Exists": false}}, "AttributeUpdates": map[string]any{"x": map[string]any{"Action": "PUT", "Value": str("q")}},
			"UpdateExpression": "SET x = :v", "ConditionExpression": "attribute_exists(x)", "ExpressionAttributeValues": map[string]any{":v": str("q")}}),
			mixPrefx + "{AttributeUpdates, Expected, ConditionalOperator} Expression parameters: {UpdateExpression, ConditionExpression}"},
		{"empty Expected with operator", "PutItem", js(map[string]any{"TableName": "conf", "Item": key, "Expected": map[string]any{}, "ConditionalOperator": "AND"}), prefix + withoutE},
		{"empty Expected", "PutItem", js(map[string]any{"TableName": "conf", "Item": key, "Expected": map[string]any{}}), ""},
		{"AttributeValueList without an operator", "PutItem", js(map[string]any{"TableName": "conf", "Item": key, "Expected": map[string]any{"a": map[string]any{"Exists": true, "AttributeValueList": []any{str("x")}}}}),
			prefix + "One or more parameter values were invalid: AttributeValueList can only be used with a ComparisonOperator for Attribute: a"},
		{"AttributeValueList and Value", "PutItem", js(map[string]any{"TableName": "conf", "Item": key, "Expected": map[string]any{"a": map[string]any{"Value": str("x"), "AttributeValueList": []any{str("x")}}}}),
			prefix + "One or more parameter values were invalid: Value and AttributeValueList cannot be used together for Attribute: a"},
		{"Expected at the limit", "DeleteItem", js(map[string]any{"TableName": "conf", "Key": key, "Expected": big}), "The conditional request failed"},
		{"Expected over the limit", "DeleteItem", js(map[string]any{"TableName": "conf", "Key": key,
			"Expected": map[string]any{"vv": big["v"]}}), tooLarge},
	}
	runConfCases(t, nil, cases)
}

// Nested paths into secondary index keys, and values of the wrong type for
// them, in the service's order (keypaths.go).
func TestConfIndexKeyPaths(t *testing.T) {
	const create = `{"TableName":"conf","BillingMode":"PAY_PER_REQUEST",` +
		`"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},` +
		`{"AttributeName":"lsk","AttributeType":"S"},{"AttributeName":"gk","AttributeType":"S"}],` +
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],` +
		`"LocalSecondaryIndexes":[{"IndexName":"lx1","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"lsk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],` +
		`"GlobalSecondaryIndexes":[{"IndexName":"gx1","KeySchema":[{"AttributeName":"gk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}`
	const scalar = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: "
	key := `"Key":{"pk":{"S":"a"},"sk":{"S":"b"}}`
	upd := func(rest string) string { return `{"TableName":"conf",` + key + `,` + rest + `}` }
	cases := []confCase{
		{"operands, local index first", "UpdateItem", upd(`"UpdateExpression":"SET n = if_not_exists(gk.x, :v), m = if_not_exists(lsk.x, :v)","ExpressionAttributeValues":{":v":{"S":"q"}}`), scalar + "IndexKey: lsk"},
		{"list index", "UpdateItem", upd(`"UpdateExpression":"SET n = gk[0]"`), scalar + "Key: gk"},
		{"condition first", "UpdateItem", upd(`"UpdateExpression":"SET n = lsk.x","ConditionExpression":"attribute_exists(gk.x)"`), scalar + "Key: gk"},
		{"put condition", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"sk":{"S":"b"}},"ConditionExpression":"attribute_exists(gk.x)"}`, scalar + "Key: gk"},
		{"put condition, table key first", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"sk":{"S":"b"}},"ConditionExpression":"attribute_exists(gk.x) AND attribute_exists(pk.x)"}`, scalar + "Key: pk"},
		{"delete condition", "DeleteItem", `{"TableName":"conf",` + key + `,"ConditionExpression":"lsk[0] = :v","ExpressionAttributeValues":{":v":{"S":"q"}}}`, scalar + "Key: lsk"},
		{"function of the table key", "UpdateItem", upd(`"UpdateExpression":"SET n = if_not_exists(sk.x, :v)","ExpressionAttributeValues":{":v":{"S":"q"}}`), ""},
		{"function of the partition key, a local index", "UpdateItem", upd(`"UpdateExpression":"SET n = if_not_exists(pk.x, :v)","ExpressionAttributeValues":{":v":{"S":"q"}}`), scalar + "IndexKey: pk"},
		{"index type before the paths", "UpdateItem", upd(`"UpdateExpression":"SET gk = :n, m = gk.x","ConditionExpression":"attribute_exists(pk.x)","ExpressionAttributeValues":{":n":{"N":"1"}}`),
			"One or more parameter values were invalid: Type mismatch for Index Key gk Expected: S Actual: N IndexName: gx1"},
		{"index type of a computed value", "UpdateItem", upd(`"UpdateExpression":"SET gk = list_append(m, :l)","ConditionExpression":"attribute_exists(zz)","ExpressionAttributeValues":{":l":{"L":[]}}`),
			"One or more parameter values were invalid: Type mismatch for Index Key gk Expected: S Actual: L IndexName: gx1"},
		{"index type known from the item, condition first", "UpdateItem", upd(`"UpdateExpression":"SET lsk = if_not_exists(nope, :n)","ConditionExpression":"attribute_exists(zz)","ExpressionAttributeValues":{":n":{"N":"1"}}`), "The conditional request failed"},
		{"top-level index keys", "UpdateItem", upd(`"UpdateExpression":"SET n = if_not_exists(lsk, :v), m = if_not_exists(gk, :v)","ConditionExpression":"attribute_not_exists(gk)","ExpressionAttributeValues":{":v":{"S":"q"}}`), ""},
	}
	runConfCasesOn(t, create, nil, cases)
}

// Query and Scan: ExpressionAttributeValues over 2 MiB (before the
// expressions are parsed), a FilterExpression over 1 MiB once resolved.
func TestConfExpressionSizes(t *testing.T) {
	const (
		values = "ExpressionAttributeValues exceeds max size"
		filter = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"
	)
	str := func(n int) map[string]any { return map[string]any{"S": s(n)} }
	scan := func(fe string, vals map[string]any, names map[string]string) string {
		m := map[string]any{"TableName": "conf", "FilterExpression": fe, "ExpressionAttributeValues": vals}
		if names != nil {
			m["ExpressionAttributeNames"] = names
		}
		return js(m)
	}
	cases := []confCase{
		{"values over 2 MiB", "Scan", scan("foo = :big", map[string]any{":big": str(2<<20 + 1)}, nil), values},
		{"values before the empty filter", "Query", js(map[string]any{"TableName": "conf", "KeyConditionExpression": "pk = :p", "FilterExpression": "",
			"ExpressionAttributeValues": map[string]any{":big": str(2<<20 + 1), ":p": str(1)}}), values},
		{"filter at the bound", "Scan", scan("foo = :a", map[string]any{":a": str(1<<20 - 8)}, nil), ""},
		{"filter past the bound", "Scan", scan("foo = :a", map[string]any{":a": str(1<<20 - 7)}, nil), filter},
		{"names counted per use", "Scan", scan(strings.Repeat("#f = :a OR ", 16)+"#f = :a", map[string]any{":a": str(1)}, map[string]string{"#f": strings.Repeat("f", 65535)}), filter},
		{"names counted per use, under", "Scan", scan(strings.Repeat("#f = :a OR ", 14)+"#f = :a", map[string]any{":a": str(1)}, map[string]string{"#f": strings.Repeat("f", 65535)}), ""},
	}
	runConfCases(t, nil, cases)
}

// UpdateItem of a key attribute is refused before the item is read, whatever
// the condition: the service refuses it even before a condition whose paths
// are wrong (ExtendDB suite, tests/test_key_attribute_paths.py). DynamoDB
// Local evaluates the condition first, and answered the cases whose
// condition fails with ConditionalCheckFailedException (probed 2026-12-21).
func TestConfUpdateKeyBeforeCondition(t *testing.T) {
	const (
		keyPK  = "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"
		keySK  = "One or more parameter values were invalid: Cannot update attribute sk. This attribute is part of the key"
		keyTbl = `"TableName":"conf","Key":{"pk":{"S":"a"},"sk":{"S":"b"}}`
	)
	setup := []confCase{{"seed", "PutItem", `{"TableName":"conf","Item":{"pk":{"S":"a"},"sk":{"S":"b"},"x":{"N":"1"}}}`, ""}}
	cases := []confCase{
		{"condition would fail", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v","ConditionExpression":"x = :two","ExpressionAttributeValues":{":v":{"S":"z"},":two":{"N":"2"}}}`, keyPK},
		{"condition holds", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v","ConditionExpression":"x = :one","ExpressionAttributeValues":{":v":{"S":"z"},":one":{"N":"1"}}}`, keyPK},
		{"missing item, condition fails", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"nope"},"sk":{"S":"b"}},"UpdateExpression":"SET sk = :v","ConditionExpression":"attribute_exists(pk)","ExpressionAttributeValues":{":v":{"S":"z"}}}`, keySK},
		{"no condition", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v","ExpressionAttributeValues":{":v":{"S":"z"}}}`, keyPK},
		{"missing item, no condition", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"nope"},"sk":{"S":"b"}},"UpdateExpression":"SET sk = :v","ExpressionAttributeValues":{":v":{"S":"z"}}}`, keySK},
		{"REMOVE, condition fails", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"REMOVE sk","ConditionExpression":"x = :two","ExpressionAttributeValues":{":two":{"N":"2"}}}`, keySK},
		{"legacy, Expected fails", "UpdateItem", `{` + keyTbl + `,"AttributeUpdates":{"pk":{"Value":{"S":"q"},"Action":"PUT"}},"Expected":{"x":{"Value":{"N":"2"}}}}`, keyPK},
		{"legacy, Expected holds", "UpdateItem", `{` + keyTbl + `,"AttributeUpdates":{"pk":{"Value":{"S":"q"},"Action":"PUT"}},"Expected":{"x":{"Value":{"N":"1"}}}}`, keyPK},
		{"both keys, condition fails", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET sk = :v, pk = :v","ConditionExpression":"x = :two","ExpressionAttributeValues":{":v":{"S":"z"},":two":{"N":"2"}}}`, keyPK},
		{"run-time error first", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v, y = x + :v","ExpressionAttributeValues":{":v":{"S":"z"}}}`,
			"1 validation error detected: Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: +, operand type: S"},
		{"nested key path", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk.leaf = :v","ExpressionAttributeValues":{":v":{"S":"z"}}}`, keyPK},
		{"DELETE of the wrong type", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"DELETE pk :s","ExpressionAttributeValues":{":s":{"SS":["a"]}}}`, keyPK},
		{"ADD of the wrong type, missing item", "UpdateItem", `{"TableName":"conf","Key":{"pk":{"S":"nope"},"sk":{"S":"b"}},"UpdateExpression":"ADD sk :n","ExpressionAttributeValues":{":n":{"N":"4"}}}`, keySK},
		{"item-dependent type error", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v, y = pk + :n","ExpressionAttributeValues":{":v":{"S":"z"},":n":{"N":"1"}}}`, keyPK},
		{"missing operand", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v, y = nope + :n","ExpressionAttributeValues":{":v":{"S":"z"},":n":{"N":"1"}}}`, keyPK},
		{"ALL_OLD", "UpdateItem", `{` + keyTbl + `,"UpdateExpression":"SET pk = :v","ConditionExpression":"attribute_not_exists(x)","ExpressionAttributeValues":{":v":{"S":"z"}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD"}`, keyPK},
	}
	runConfCasesOn(t, confCreateSK, setup, cases)

	// The ALL_OLD failure of an update that is allowed carries the item.
	ctx := context.Background()
	e, cat := newEngine(t)
	var in api.CreateTableInput
	if err := protocol.Unmarshal([]byte(confCreateSK), &in); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateTable(ctx, &in); err != nil {
		t.Fatal(err)
	}
	if _, err := callConf(ctx, e, "PutItem", []byte(setup[0].body)); err != nil {
		t.Fatal(err)
	}
	_, err := callConf(ctx, e, "UpdateItem", []byte(strings.Replace(cases[len(cases)-1].body, "SET pk", "SET y", 1)))
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "ConditionalCheckFailedException" || pe.Extra["Item"] == nil {
		t.Fatalf("ALL_OLD: %v %+v", err, pe)
	}
	// Nothing was written by any of the refused updates.
	out, err := callConf(ctx, e, "GetItem", []byte(`{"TableName":"conf","Key":{"pk":{"S":"a"},"sk":{"S":"b"}}}`))
	if err != nil || len(out.(*api.GetItemOutput).Item) != 3 {
		t.Fatalf("item %+v %v", out, err)
	}
}

// Order of the attributes a GSI does not project, probed on DynamoDB Local
// (2026-12-21): see checkProjected for the model.
func TestConfNotProjectedOrder(t *testing.T) {
	create := `{"TableName":"conf","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST",
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
 "GlobalSecondaryIndexes":[{"IndexName":"gkk","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}},
  {"IndexName":"gii","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["a"]}}]}`
	q := func(ix, pe string) string {
		return `{"TableName":"conf","IndexName":"` + ix + `","KeyConditionExpression":"g = :g","ExpressionAttributeValues":{":g":{"S":"G"}},"ProjectionExpression":"` + pe + `"}`
	}
	msg := func(ix, list string) string {
		return "One or more parameter values were invalid: Global secondary index " + ix + " does not project [" + list + "]"
	}
	var cases []confCase
	for _, c := range []struct{ ix, pe, want string }{
		{"gkk", "zz, yy", "yy, zz"}, {"gkk", "yy, zz", "zz, yy"}, {"gkk", "zz, c, yy, a, b", "yy, zz, a, b, c"},
		{"gkk", "zeta, aa", "zeta, aa"}, {"gkk", "aa, zeta", "zeta, aa"}, {"gkk", "zeta, alpha, mid, b, aa, Zed", "zeta, aa, b, alpha, Zed, mid"},
		{"gkk", "zz, yy, c", "yy, zz, c"}, {"gkk", "c, zz, yy", "yy, zz, c"}, {"gkk", "zz, yy, a", "yy, zz, a"},
		{"gkk", "a, zz, yy", "yy, zz, a"}, {"gkk", "zz, a, yy", "yy, zz, a"},
		{"gii", "zz, yy", "yy, zz"}, {"gii", "yy, zz", "zz, yy"}, {"gii", "zz, c, yy, a, b", "yy, zz, b, c"},
		{"gii", "zeta, alpha, mid, b, aa, Zed", "zeta, aa, b, alpha, Zed, mid"}, {"gii", "zz, yy, a", "yy, zz"},
		{"gii", "a, zz, yy", "yy, zz"}, {"gii", "zz, a, yy", "yy, zz"},
	} {
		cases = append(cases, confCase{c.ix + " " + c.pe, "Query", q(c.ix, c.pe), msg(c.ix, c.want)})
	}
	runConfCasesOn(t, create, nil, cases)
}
