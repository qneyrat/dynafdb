package server_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// Answers found by the external suites (test/conformance) outside PartiQL.
// Every answer without a "not verified" note was checked on DynamoDB Local.

type confAnswer struct {
	status  int
	typ     string // error name without namespace; "" for a success
	msg     string
	reasons []string // CancellationReasons codes, when set
}

func confCall(t *testing.T, url, target, body string) (int, string, map[string]any) {
	t.Helper()
	st, raw := rawPost(t, url, target, body)
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("%s: %v: %s", target, err, raw)
	}
	return st, raw, m
}

func checkAnswer(t *testing.T, name string, st int, m map[string]any, want confAnswer) {
	t.Helper()
	typ, _ := m["__type"].(string)
	typ = typ[strings.LastIndexByte(typ, '#')+1:]
	msg, _ := m["message"].(string)
	if msg == "" {
		msg, _ = m["Message"].(string)
	}
	if st != want.status || typ != want.typ || (want.msg != "" && msg != want.msg) {
		t.Errorf("%s: %d %s %q, want %d %s %q", name, st, typ, msg, want.status, want.typ, want.msg)
		return
	}
	if want.reasons != nil {
		var got []string
		rs, _ := m["CancellationReasons"].([]any)
		for _, r := range rs {
			got = append(got, r.(map[string]any)["Code"].(string))
		}
		if fmt.Sprint(got) != fmt.Sprint(want.reasons) {
			t.Errorf("%s: reasons %v, want %v", name, got, want.reasons)
		}
	}
}

func confTable(t *testing.T, url, name, extra string) {
	t.Helper()
	body := `{"TableName":"` + name + `","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],` +
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]` + extra + `}`
	if st, raw := ddbPost(t, url, "CreateTable", body); st != 200 {
		t.Fatalf("CreateTable %s: %d %s", name, st, raw)
	}
}

func TestConfMiscTransactions(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "cm1", "")
	if st, raw := ddbPost(t, e.url, "CreateTable", `{"TableName":"cm2","BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}`); st != 200 {
		t.Fatal(raw)
	}
	big := strings.Repeat("a", 2049)
	bigSK := strings.Repeat("b", 1025)
	over := strings.Repeat("a", 65536)
	const (
		keySize = "Hash primary key values must be under 2048 bytes, and range primary key values must be under 1024 bytes"
		names   = "ExpressionAttributeNames contains invalid value: Attribute name is too large, must be less than 65536 bytes for key #n"
		syntax  = `Invalid UpdateExpression: Syntax error; token: ")", near: ":v)"`
		// An entry without operation, then a bad TableName, come before
		// everything else in the entries (Amazon DynamoDB, ExtendDB suite:
		// tests/python/test_nul_table_names.py; DynamoDB Local takes the
		// entries one at a time).
		noOperation = "1 validation error detected: Value '' at 'transactItems' failed to satisfy constraint: TransactWriteRequest should contain Delete or Put or Update or ConditionCheck"
		itemSize    = "Item size has exceeded the maximum allowed size"
	)
	put := func(table, item string) string { return `{"Put":{"TableName":"` + table + `","Item":` + item + `}}` }
	pk := func(v string) string { return `{"pk":{"S":"` + v + `"}}` }
	updNames := `{"Update":{"TableName":"cm1","Key":{"pk":{"S":"s"}},"UpdateExpression":"SET #n = :v","ExpressionAttributeNames":{"#n":"` + over + `"},"ExpressionAttributeValues":{":v":{"S":"x"}}}}`
	updSyntax := `{"Update":{"TableName":"cm1","Key":{"pk":{"S":"s"}},"UpdateExpression":"SET #n = :v)","ExpressionAttributeNames":{"#n":"a"},"ExpressionAttributeValues":{":v":{"S":"x"}}}}`
	bigItem := `{"pk":{"S":"big"},"blob":{"S":"` + strings.Repeat("x", 410000) + `"}}`
	canceled := "TransactionCanceledException"
	for _, c := range []struct {
		name  string
		items []string
		want  confAnswer
	}{
		{"oversized key is a reason", []string{put("cm1", pk(big))}, confAnswer{400, canceled, "", []string{"ValidationError"}}},
		{"oversized key after a good put", []string{put("cm1", pk("ok")), put("cm1", pk(big))}, confAnswer{400, canceled, "", []string{"None", "ValidationError"}}},
		{"oversized key then missing table", []string{put("cm1", pk(big)), put("cm_nope", pk("x"))}, confAnswer{400, "ResourceNotFoundException", "Requested resource not found", nil}},
		{"oversized key then mismatch", []string{put("cm1", pk(big)), put("cm1", `{"pk":{"N":"1"}}`)}, confAnswer{400, canceled, "", []string{"ValidationError", "None"}}},
		{"oversized key then empty key", []string{put("cm1", pk(big)), put("cm1", pk(""))}, confAnswer{400, canceled, "", []string{"ValidationError", "None"}}},
		{"empty key then oversized key", []string{put("cm1", pk("")), put("cm1", pk(big))}, confAnswer{400, "ValidationException",
			"One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk", nil}},
		{"oversized sort key twice: no duplicate check", []string{put("cm2", `{"pk":{"S":"a"},"sk":{"S":"`+bigSK+`"}}`), put("cm2", `{"pk":{"S":"a"},"sk":{"S":"`+bigSK+`"}}`)},
			confAnswer{400, canceled, "", []string{"ValidationError", "None"}}},
		{"oversized partition key wins over an empty sort key", []string{put("cm2", `{"pk":{"S":"`+big+`"},"sk":{"S":""}}`)}, confAnswer{400, canceled, "", []string{"ValidationError"}}},
		{"long attribute name", []string{updNames}, confAnswer{400, "ValidationException", names, nil}},
		{"long attribute name before a missing table", []string{put("cm_nope", pk("x")), updNames}, confAnswer{400, "ValidationException", names, nil}},
		{"long attribute name before a second action with no operation", []string{updNames, `{}`}, confAnswer{400, "ValidationException", noOperation, nil}},
		{"syntax error before a null TableName", []string{`{"Put":{"Item":` + pk("a") + `}}`, updSyntax}, confAnswer{400, "ValidationException", syntax, nil}},
		{"syntax error before a second action with no operation", []string{updSyntax, `{}`}, confAnswer{400, "ValidationException", noOperation, nil}},
		{"oversized put before the next action's expressions", []string{put("cm1", bigItem), `{"Update":{"TableName":"cm1","Key":{"pk":{"S":"g"}},"UpdateExpression":"SET a = :q"}}`},
			confAnswer{400, "ValidationException", itemSize, nil}},
		{"an action's expressions before the next oversized put", []string{`{"Update":{"TableName":"cm1","Key":{"pk":{"S":"g"}},"UpdateExpression":"SET a = :q"}}`, put("cm1", bigItem)},
			confAnswer{400, "ValidationException", "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :q", nil}},
		{"values over 2 MiB", []string{`{"ConditionCheck":{"TableName":"cm1","Key":{"pk":{"S":"k"}},"ConditionExpression":"foo = :big","ExpressionAttributeValues":{":big":{"S":"` + strings.Repeat("x", 2<<20+1) + `"}}}}`},
			confAnswer{400, "ValidationException", "ExpressionAttributeValues exceeds max size", nil}},
		{"resolved condition over 1 MiB", []string{`{"ConditionCheck":{"TableName":"cm1","Key":{"pk":{"S":"k"}},"ConditionExpression":"attribute_exists(pk) OR foo = :a","ExpressionAttributeValues":{":a":{"S":"` + strings.Repeat("x", 1<<20-32+1) + `"}}}}`},
			confAnswer{400, "ValidationException", "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;", nil}},
		// Attribute values are validated entry by entry: an entry's
		// ExpressionAttributeValues with its expressions, then its Item or
		// Key; those of an entry without expressions are not validated.
		{"expression values before the item's", []string{`{"Put":{"TableName":"cm1","Item":{"pk":{"S":"a"},"x":{"N":"bad1"}},"ConditionExpression":"a = :v","ExpressionAttributeValues":{":v":{"N":"bad2"}}}}`},
			confAnswer{400, "ValidationException", "The parameter cannot be converted to a numeric value: bad2", nil}},
		{"syntax before the item's values", []string{`{"Put":{"TableName":"cm1","Item":{"pk":{"S":"a"},"x":{"N":"bad1"}},"ConditionExpression":"a = :v)","ExpressionAttributeValues":{":v":{"S":"x"}}}}`},
			confAnswer{400, "ValidationException", `Invalid ConditionExpression: Syntax error; token: ")", near: ":v)"`, nil}},
		{"no operation before a later bad item", []string{`{}`, `{"Put":{"TableName":"cm1","Item":{"pk":{"S":"a"},"x":{"N":"bad1"}}}}`},
			confAnswer{400, "ValidationException", noOperation, nil}},
		{"a bad item before a later entry", []string{`{"Put":{"TableName":"cm1","Item":{"pk":{"S":"a"},"x":{"N":"bad1"}}}}`, `{}`},
			confAnswer{400, "ValidationException", noOperation, nil}},
		{"long name before a later bad value", []string{updNames, `{"Update":{"TableName":"cm1","Key":{"pk":{"S":"q"}},"UpdateExpression":"SET a = :v","ExpressionAttributeValues":{":v":{"N":"bad"}}}}`},
			confAnswer{400, "ValidationException", names, nil}},
		// Accepted by the service, unlike DynamoDB Local (ExtendDB suite,
		// tests/test_transact_value_nesting.py).
		{"values without expression are not validated", []string{`{"Delete":{"TableName":"cm1","Key":{"pk":{"S":"a"}},"ExpressionAttributeValues":{":x":{"N":"bad"}}}}`},
			confAnswer{200, "", "", nil}},
		{"too deep values without expression yield to a later fault", []string{`{"Delete":{"TableName":"cm1","Key":{"pk":{"S":"a"}},"ExpressionAttributeValues":{":deep":` + strings.Repeat(`{"L":[`, 33) + `{"S":"x"}` + strings.Repeat(`]}`, 33) + `}}}`,
			`{"ConditionCheck":{"TableName":"cm1","Key":{"pk":{"S":"a"}},"ConditionExpression":"attribute_exists(pk) AND :nope = :nope"}}`},
			confAnswer{400, "ValidationException", "Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :nope", nil}},
		// As in the single-item operations (DynamoDB Local: not found).
		{"a table ARN", []string{put("arn:aws:dynamodb:us-east-1:123456789012:table/cm1", pk("a"))}, confAnswer{200, "", "", nil}},
	} {
		st, _, m := confCall(t, e.url, "DynamoDB_20120810.TransactWriteItems", `{"TransactItems":[`+strings.Join(c.items, ",")+`]}`)
		checkAnswer(t, c.name, st, m, c.want)
	}

	// Body member order of a cancellation: __type, CancellationReasons,
	// Message (DynamoDB Local; Amazon DynamoDB, ExtendDB suite).
	ddbPost(t, e.url, "PutItem", `{"TableName":"cm1","Item":{"pk":{"S":"held"}}}`)
	_, raw, _ := confCall(t, e.url, "DynamoDB_20120810.TransactWriteItems",
		`{"TransactItems":[{"ConditionCheck":{"TableName":"cm1","Key":{"pk":{"S":"held"}},"ConditionExpression":"attribute_not_exists(pk)"}}]}`)
	if want := `{"__type":"com.amazonaws.dynamodb.v20120810#TransactionCanceledException","CancellationReasons":[{"Code":"ConditionalCheckFailed","Message":"The conditional request failed."}],"Message":`; !strings.HasPrefix(raw, want) {
		t.Errorf("cancellation body %s", raw)
	}
}

func TestConfMiscExpressionSizes(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "cm1", "")
	const cond = "attribute_exists(pk) OR foo = :a"
	n := 1<<20 - len(cond)
	s := func(n int) string { return `{"S":"` + strings.Repeat("x", n) + `"}` }
	for _, c := range []struct {
		name, op, body string
		want           confAnswer
	}{
		{"update expression at its bound", "UpdateItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"UpdateExpression":"SET b = :a","ExpressionAttributeValues":{":a":` + s(1<<20-10) + `}}`,
			confAnswer{400, "ValidationException", "Item size to update has exceeded the maximum allowed size", nil}},
		{"update expression past its bound", "UpdateItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"UpdateExpression":"SET b = :a","ExpressionAttributeValues":{":a":` + s(1<<20-9) + `}}`,
			confAnswer{400, "ValidationException", "1 validation error detected: Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;", nil}},
		{"values before a syntax error", "UpdateItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"UpdateExpression":"SET b = :a)","ExpressionAttributeValues":{":a":` + s(2<<20-1) + `}}`,
			confAnswer{400, "ValidationException", "1 validation error detected: ExpressionAttributeValues exceeds max size", nil}},
		{"put condition past its bound", "PutItem", `{"TableName":"cm1","Item":{"pk":{"S":"k"}},"ConditionExpression":"` + cond + `","ExpressionAttributeValues":{":a":` + s(n+1) + `}}`,
			confAnswer{400, "ValidationException", "1 validation error detected: Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;", nil}},
		{"put condition at its bound", "PutItem", `{"TableName":"cm1","Item":{"pk":{"S":"k"}},"ConditionExpression":"` + cond + `","ExpressionAttributeValues":{":a":` + s(n) + `}}`,
			confAnswer{400, "ConditionalCheckFailedException", "The conditional request failed", nil}},
		{"delete condition past its bound", "DeleteItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"ConditionExpression":"` + cond + `","ExpressionAttributeValues":{":a":` + s(n+1) + `}}`,
			confAnswer{400, "ValidationException", "1 validation error detected: Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;", nil}},
		{"long attribute name in UpdateItem", "UpdateItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"UpdateExpression":"SET #n = :v","ExpressionAttributeNames":{"#n":"` + strings.Repeat("é", 32768) + `"},"ExpressionAttributeValues":{":v":{"S":"x"}}}`,
			confAnswer{400, "ValidationException", "1 validation error detected: Attribute name is too large, must be less than 65536 bytes for key #n", nil}},
		// As DynamoDB Local for BatchGetItem.
		{"long attribute name in AttributesToGet", "GetItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"AttributesToGet":["` + strings.Repeat("b", 65536) + `"]}`,
			confAnswer{400, "ValidationException", "Attribute name is too large, must be less than 65536 bytes", nil}},
		{"attribute name at the limit", "UpdateItem", `{"TableName":"cm1","Key":{"pk":{"S":"k"}},"UpdateExpression":"SET #n = :v","ExpressionAttributeNames":{"#n":"` + strings.Repeat("b", 65535) + `"},"ExpressionAttributeValues":{":v":{"S":"x"}}}`,
			confAnswer{200, "", "", nil}},
	} {
		st, _, m := confCall(t, e.url, "DynamoDB_20120810."+c.op, c.body)
		checkAnswer(t, c.name, st, m, c.want)
	}
}

func TestConfMiscTableARN(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "cm1", "")
	const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/"
	for _, c := range []struct {
		name, op, body string
		want           confAnswer
	}{
		{"get by ARN", "GetItem", `{"TableName":"` + arn + `cm1","Key":{"pk":{"S":"a"}}}`, confAnswer{200, "", "", nil}},
		{"put by ARN, region and account not compared", "PutItem", `{"TableName":"arn:aws:dynamodb:us-west-2:111111111111:table/cm1","Item":{"pk":{"S":"a"}}}`, confAnswer{200, "", "", nil}},
		// Wording of Amazon DynamoDB (tests/python/test_nul_arn_shapes.py).
		{"put by ARN without account", "PutItem", `{"TableName":"arn:aws:dynamodb:us-west-2::table/cm1","Item":{"pk":{"S":"a"}}}`, confAnswer{400, "ValidationException",
			"1 validation error detected: Value 'arn:aws:dynamodb:us-west-2::table/cm1' at 'tableName' failed to satisfy constraint: Invalid subscriber ID", nil}},
		{"ARN of a missing table of 3 characters", "GetItem", `{"TableName":"` + arn + `xxx","Key":{"pk":{"S":"a"}}}`, confAnswer{400, "ResourceNotFoundException", "Requested resource not found", nil}},
		{"ARN of a missing table of 255 characters", "GetItem", `{"TableName":"` + arn + strings.Repeat("x", 255) + `","Key":{"pk":{"S":"a"}}}`, confAnswer{400, "ResourceNotFoundException", "", nil}},
		{"ARN of a too long name", "GetItem", `{"TableName":"` + arn + strings.Repeat("x", 256) + `","Key":{"pk":{"S":"a"}}}`, confAnswer{400, "ValidationException", "", nil}},
		{"ARN of an index", "GetItem", `{"TableName":"` + arn + `cm1/index/x","Key":{"pk":{"S":"a"}}}`, confAnswer{400, "ValidationException",
			"1 validation error detected: Value '" + arn + "cm1/index/x' at 'tableName' failed to satisfy constraint: Valid ARN format is 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+", nil}},
		{"ARN of another service", "GetItem", `{"TableName":"arn:aws:s3:us-east-1:123456789012:table/cm1","Key":{"pk":{"S":"a"}}}`, confAnswer{400, "ValidationException",
			"1 validation error detected: Value 'arn:aws:s3:us-east-1:123456789012:table/cm1' at 'tableName' failed to satisfy constraint: Invalid vendor code", nil}},
		{"describe by ARN", "DescribeTable", `{"TableName":"` + arn + `cm1"}`, confAnswer{200, "", "", nil}},
	} {
		st, _, m := confCall(t, e.url, "DynamoDB_20120810."+c.op, c.body)
		checkAnswer(t, c.name, st, m, c.want)
	}
	st, raw, m := confCall(t, e.url, "DynamoDB_20120810.BatchGetItem", `{"RequestItems":{"`+arn+`cm1":{"Keys":[{"pk":{"S":"a"}}]}}}`)
	if r, _ := m["Responses"].(map[string]any); st != 200 || r["cm1"] == nil {
		t.Errorf("BatchGetItem by ARN: %d %s", st, raw)
	}
	if st, raw, m := confCall(t, e.url, "DynamoDB_20120810.Scan", `{"TableName":"`+arn+`cm1","ReturnConsumedCapacity":"TOTAL"}`); st != 200 || m["ConsumedCapacity"].(map[string]any)["TableName"] != "cm1" {
		t.Errorf("Scan by ARN: %d %s", st, raw)
	}
}

func TestConfMiscCapacityOrder(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	// Created oldest first, names sorting the other way.
	for _, n := range []string{"cmc", "cmb", "cma"} {
		confTable(t, e.url, n, "")
	}
	get := func(ts ...string) string {
		var parts []string
		for i, x := range ts {
			parts = append(parts, fmt.Sprintf(`{"Get":{"TableName":%q,"Key":{"pk":{"S":"k%d"}}}}`, x, i))
		}
		return `{"ReturnConsumedCapacity":"TOTAL","TransactItems":[` + strings.Join(parts, ",") + `]}`
	}
	put := func(ts ...string) string {
		var parts []string
		for i, x := range ts {
			parts = append(parts, fmt.Sprintf(`{"Put":{"TableName":%q,"Item":{"pk":{"S":"k%d"}}}}`, x, i))
		}
		return `{"ReturnConsumedCapacity":"TOTAL","TransactItems":[` + strings.Join(parts, ",") + `]}`
	}
	for _, c := range []struct{ op, body string }{
		{"TransactGetItems", get("cma", "cmb", "cmc")},
		{"TransactGetItems", get("cma", "cmc", "cma", "cmb")},
		{"TransactWriteItems", put("cmb", "cma", "cmc")},
	} {
		st, raw, m := confCall(t, e.url, "DynamoDB_20120810."+c.op, c.body)
		var got []string
		for _, x := range m["ConsumedCapacity"].([]any) {
			got = append(got, x.(map[string]any)["TableName"].(string))
		}
		if st != 200 || fmt.Sprint(got) != "[cmc cmb cma]" {
			t.Errorf("%s: %d %v (%s)", c.op, st, got, raw)
		}
	}
}

func TestConfMiscStreamUpdates(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "cms", `,"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}`)
	for _, c := range []struct {
		name, body string
		want       confAnswer
	}{
		{"stream and capacity", `{"TableName":"cms","StreamSpecification":{"StreamEnabled":false},"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5}}`,
			confAnswer{400, "ValidationException", "One or more parameter values were invalid: You cannot modify stream status while updating table IOPS", nil}},
		{"already enabled first", `{"TableName":"cms","StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"},"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5}}`,
			confAnswer{400, "ValidationException", "Table already has an enabled stream: TableName: cms", nil}},
		// Amazon DynamoDB (ExtendDB suite, not verified); DynamoDB Local
		// applies both changes.
		{"stream and index", `{"TableName":"cms","StreamSpecification":{"StreamEnabled":false},"AttributeDefinitions":[{"AttributeName":"g","AttributeType":"S"}],` +
			`"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"gsi1","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}`,
			confAnswer{400, "ValidationException", "One or more parameter values were invalid: You cannot create or delete index while changing stream status", nil}},
	} {
		st, _, m := confCall(t, e.url, "DynamoDB_20120810.UpdateTable", c.body)
		checkAnswer(t, c.name, st, m, c.want)
	}
	// Nothing changed: the stream is still enabled, with no index.
	_, raw, m := confCall(t, e.url, "DynamoDB_20120810.DescribeTable", `{"TableName":"cms"}`)
	tb := m["Table"].(map[string]any)
	if tb["StreamSpecification"] == nil || tb["GlobalSecondaryIndexes"] != nil || tb["BillingModeSummary"].(map[string]any)["BillingMode"] != "PAY_PER_REQUEST" {
		t.Errorf("after the refusals: %s", raw)
	}
}

func TestConfMiscStreams(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "cmst", `,"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}`)
	for i := 0; i < 3; i++ {
		ddbPost(t, e.url, "PutItem", fmt.Sprintf(`{"TableName":"cmst","Item":{"pk":{"S":"p"},"v":{"S":"%d"}}}`, i))
	}
	streams := func(op, body string) (int, string, map[string]any) {
		return confCall(t, e.url, "DynamoDBStreams_20120810."+op, body)
	}
	_, _, m := confCall(t, e.url, "DynamoDB_20120810.DescribeTable", `{"TableName":"cmst"}`)
	arn := m["Table"].(map[string]any)["LatestStreamArn"].(string)
	_, _, m = streams("DescribeStream", `{"StreamArn":"`+arn+`"}`)
	var shard string
	var seqs []string
	for _, s := range m["StreamDescription"].(map[string]any)["Shards"].([]any) {
		id := s.(map[string]any)["ShardId"].(string)
		_, _, it := streams("GetShardIterator", `{"StreamArn":"`+arn+`","ShardId":"`+id+`","ShardIteratorType":"TRIM_HORIZON"}`)
		_, _, rec := streams("GetRecords", `{"ShardIterator":"`+it["ShardIterator"].(string)+`"}`)
		if rs := rec["Records"].([]any); len(rs) == 3 {
			shard = id
			for _, r := range rs {
				seqs = append(seqs, r.(map[string]any)["dynamodb"].(map[string]any)["SequenceNumber"].(string))
			}
		}
	}
	if shard == "" {
		t.Fatal("no shard with the three records")
	}
	read := func(typ, seq string) int {
		st, raw, it := streams("GetShardIterator", `{"StreamArn":"`+arn+`","ShardId":"`+shard+`","ShardIteratorType":"`+typ+`","SequenceNumber":"`+seq+`"}`)
		if st != 200 {
			t.Errorf("GetShardIterator %s %q: %d %s", typ, seq, st, raw)
			return -1
		}
		_, _, rec := streams("GetRecords", `{"ShardIterator":"`+it["ShardIterator"].(string)+`"}`)
		return len(rec["Records"].([]any))
	}
	// A leading '+' and leading zeros (DynamoDB Local reads both); Unicode
	// digits (Amazon DynamoDB, ExtendDB suite, not verified).
	toFullwidth := func(s string) string {
		return strings.Map(func(r rune) rune { return r - '0' + '０' }, s)
	}
	for _, c := range []struct {
		typ, seq string
		want     int
	}{
		{"AFTER_SEQUENCE_NUMBER", "+" + seqs[0], 2},
		{"AT_SEQUENCE_NUMBER", "+" + seqs[1], 2},
		{"AT_SEQUENCE_NUMBER", "000" + seqs[1], 2},
		{"AT_SEQUENCE_NUMBER", toFullwidth(seqs[1]), 2},
	} {
		if got := read(c.typ, c.seq); got != c.want {
			t.Errorf("%s %q: %d records, want %d", c.typ, c.seq, got, c.want)
		}
	}
	for _, seq := range []string{"++" + seqs[0], "\U0001d7cf" + strings.Repeat("\U0001d7ce", 20), "1" + strings.Repeat("0", 19) + "²"} {
		st, _, m := streams("GetShardIterator", `{"StreamArn":"`+arn+`","ShardId":"`+shard+`","ShardIteratorType":"AT_SEQUENCE_NUMBER","SequenceNumber":"`+seq+`"}`)
		checkAnswer(t, "refused "+seq, st, m, confAnswer{400, "ValidationException", "Invalid SequenceNumber for the shard", nil})
	}

	// Edited iterators that still read (DynamoDB Local).
	_, _, it := streams("GetShardIterator", `{"StreamArn":"`+arn+`","ShardId":"`+shard+`","ShardIteratorType":"TRIM_HORIZON"}`)
	tok := it["ShardIterator"].(string)
	third := tok[strings.LastIndexByte(tok, '|')+1:]
	for _, edited := range []string{tok + "|", tok + "|||", tok + strings.Repeat("|", 2048-len(tok)), arn + "|001|" + third, arn + "|+1|" + third} {
		if st, raw, _ := streams("GetRecords", `{"ShardIterator":"`+edited+`"}`); st != 200 {
			t.Errorf("GetRecords %q: %d %s", edited[len(arn):], st, raw)
		}
	}
	for _, edited := range []string{arn + "|2|" + third, tok + "|x", third} {
		st, _, m := streams("GetRecords", `{"ShardIterator":"`+edited+`"}`)
		checkAnswer(t, "edited "+edited[min(len(edited), len(arn)):], st, m, confAnswer{400, "ValidationException", "Invalid ShardIterator", nil})
	}

	// A StreamArn of 37 to 1024 characters that is not a stream ARN (the
	// Alternator suite; Amazon DynamoDB, ExtendDB suite, not verified;
	// DynamoDB Local: ResourceNotFoundException). Shorter: Local's answer.
	bad := "sdfadfsdfnlfkajakfgjalksfgklasjklasdjfklasdfasdfgasf"
	for _, c := range []struct {
		op, body string
		want     confAnswer
	}{
		{"DescribeStream", `{"StreamArn":"` + bad + `"}`, confAnswer{400, "ValidationException", "Invalid StreamArn", nil}},
		{"GetShardIterator", `{"StreamArn":"` + bad + `","ShardId":"` + shard + `","ShardIteratorType":"LATEST"}`, confAnswer{400, "ValidationException", "Invalid StreamArn", nil}},
		{"ListStreams", `{"TableName":"cmst","ExclusiveStartStreamArn":"` + bad + `"}`, confAnswer{400, "ValidationException", "Invalid StreamArn", nil}},
		{"DescribeStream", `{"StreamArn":"` + strings.Replace(arn, "us-east-1", "us-west-2", 1) + `"}`, confAnswer{400, "ValidationException", "Invalid StreamArn", nil}},
		{"ListStreams", `{"ExclusiveStartStreamArn":"` + strings.Replace(arn, "us-east-1", "us-west-2", 1) + `"}`, confAnswer{200, "", "", nil}},
		{"ListStreams", `{"ExclusiveStartStreamArn":"` + strings.Replace(arn, ":dynamodb:", ":s3:", 1) + `"}`, confAnswer{200, "", "", nil}},
		{"ListStreams", `{"ExclusiveStartStreamArn":"` + arn[:strings.Index(arn, "/stream/")] + `"}`, confAnswer{400, "ValidationException", "Invalid StreamArn", nil}},
		{"DescribeStream", `{"StreamArn":"` + strings.Replace(arn, ":123456789012:", ":12345678901x:", 1) + `"}`, confAnswer{400, "AccessDeniedException", "Access is denied", nil}},
		{"DescribeStream", `{"StreamArn":"` + strings.Replace(arn, ":123456789012:", ":999999999999:", 1) + `"}`, confAnswer{400, "ResourceNotFoundException", "", nil}},
		{"DescribeStream", `{"StreamArn":"garbage"}`, confAnswer{400, "ResourceNotFoundException", "Requested resource not found: Stream: garbage not found", nil}},
		{"DescribeStream", `{"StreamArn":"` + arn + `x"}`, confAnswer{400, "ResourceNotFoundException", "", nil}},
	} {
		st, _, m := streams(c.op, c.body)
		checkAnswer(t, c.op+" "+c.body, st, m, c.want)
	}
}

// TestConfMiscAuthSigned: -auth signed refuses an unsigned request after
// the pre-authentication JSON check, and serves any signed one.
func TestConfMiscAuthSigned(t *testing.T) {
	e := newEnv(t, server.AuthSigned)
	send := func(body string, signed bool) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, e.url, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.DescribeTable")
		if signed {
			req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=nobody/20261222/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=00")
			req.Header.Set("X-Amz-Date", "20261222T000000Z")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	for _, body := range []string{"", "{}", "null", "[]", `"x"`, "5", `{"TableName":"cm_nope"}`} {
		if st, raw := send(body, false); st != 400 || !strings.Contains(raw, "#MissingAuthenticationTokenException") {
			t.Errorf("unsigned %q: %d %s", body, st, raw)
		}
	}
	if st, raw := send(" ", false); st != 400 || raw != `{"__type":"com.amazon.coral.service#SerializationException"}` {
		t.Errorf("unsigned blank: %d %s", st, raw)
	}
	if st, raw := send(`{"TableName":"cm_nope"}`, true); st != 400 || !strings.Contains(raw, "ResourceNotFoundException") {
		t.Errorf("signed: %d %s", st, raw)
	}
}

func TestConfMiscCheckOrders(t *testing.T) {
	e := newEnv(t, server.AuthNone)
	confTable(t, e.url, "cmo", "")
	const empty = "ExpressionAttributeValues contains invalid key: Syntax error; key: \"b\""
	for _, c := range []struct {
		name, op, body string
		want           confAnswer
	}{
		// A placeholder key of the wrong form before an invalid value of
		// another entry, whatever their order.
		{"bad key then empty value", "UpdateItem", `{"TableName":"cmo","Key":{"pk":{"S":"k0"}},"UpdateExpression":"SET x = :c","ExpressionAttributeValues":{"b":{"S":"p0"},":c":{}}}`,
			confAnswer{400, "ValidationException", empty, nil}},
		{"empty value then bad key", "UpdateItem", `{"TableName":"cmo","Key":{"pk":{"S":"k0"}},"UpdateExpression":"SET x = :c","ExpressionAttributeValues":{":c":{},"b":{"S":"p0"}}}`,
			confAnswer{400, "ValidationException", empty, nil}},
		{"bad key then empty value in a map", "UpdateItem", `{"TableName":"cmo","Key":{"pk":{"S":"k0"}},"UpdateExpression":"SET x = :c","ExpressionAttributeValues":{"b":{"S":"p0"},":c":{"M":{"x":{},"y":{"B":"YQ=="}}}}}`,
			confAnswer{400, "ValidationException", empty, nil}},
		{"bad number alone", "UpdateItem", `{"TableName":"cmo","Key":{"pk":{"S":"k0"}},"UpdateExpression":"SET x = :c","ExpressionAttributeValues":{":c":{"N":"bob"}}}`,
			confAnswer{400, "ValidationException", "1 validation error detected: The parameter cannot be converted to a numeric value: bob", nil}},
		// A FilterExpression beside legacy KeyConditions is parsed before
		// their values are validated.
		{"empty filter before a bad key condition value", "Query", `{"TableName":"cmo","FilterExpression":"","KeyConditions":{"pk":{"ComparisonOperator":"EQ","AttributeValueList":[{"N":"abc"}]}}}`,
			confAnswer{400, "ValidationException", "Invalid FilterExpression: The expression can not be empty;", nil}},
		{"undefined filter value before a bad key condition value", "Query", `{"TableName":"cmo","FilterExpression":"a = :x","KeyConditions":{"pk":{"ComparisonOperator":"EQ","AttributeValueList":[{"N":"abc"}]}}}`,
			confAnswer{400, "ValidationException", "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :x", nil}},
		{"bad key condition value without filter", "Query", `{"TableName":"cmo","KeyConditions":{"pk":{"ComparisonOperator":"EQ","AttributeValueList":[{"N":"abc"}]}}}`,
			confAnswer{400, "ValidationException", "The parameter cannot be converted to a numeric value: abc", nil}},
		{"bad filter value first", "Query", `{"TableName":"cmo","FilterExpression":"","KeyConditionExpression":"pk = :v","ExpressionAttributeValues":{":v":{"N":"abc"}}}`,
			confAnswer{400, "ValidationException", "The parameter cannot be converted to a numeric value: abc", nil}},
		// BETWEEN: operand types before the repeated first operand.
		{"between type first", "Scan", `{"TableName":"cmo","FilterExpression":"a BETWEEN a AND :t","ExpressionAttributeValues":{":t":{"BOOL":true}}}`,
			confAnswer{400, "ValidationException", "Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: BETWEEN, operand type: BOOL", nil}},
		{"between repeated operand", "Scan", `{"TableName":"cmo","FilterExpression":"a BETWEEN a AND :t","ExpressionAttributeValues":{":t":{"N":"1"}}}`,
			confAnswer{400, "ValidationException", "Invalid FilterExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: BETWEEN, first operand: [a]", nil}},
		// SSESpecification.Enabled as a string (DynamoDB Local accepts
		// any); a text that is not a boolean is refused (types.ParseBool,
		// ExtendDB suite).
		{"SSE enabled no", "CreateTable", `{"TableName":"cmo_sse","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"SSESpecification":{"Enabled":"no"}}`,
			confAnswer{200, "", "", nil}},
		{"consistent read string", "GetItem", `{"TableName":"cmo","Key":{"pk":{"S":"a"}},"ConsistentRead":"x"}`,
			confAnswer{400, "SerializationException", "Unexpected token received from parser", nil}},
	} {
		st, _, m := confCall(t, e.url, "DynamoDB_20120810."+c.op, c.body)
		checkAnswer(t, c.name, st, m, c.want)
	}
}

// Answers of the service that Local does not give: no body for the tagging
// operations, number sets in the order of their text in PartiQL, and a
// presigned query refused beside a signed header.
func TestConfMiscAnswers(t *testing.T) {
	e := newEnv(t, server.AuthSigned)
	call := func(target, query, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest("POST", e.url+"/"+query, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", protocol.ContentTypeAmzJSON)
		req.Header.Set("X-Amz-Target", protocol.TargetPrefixDynamoDB+target)
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=x/20261230/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=x")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(b)
	}
	const arn = `"ResourceArn":"arn:aws:dynamodb:us-east-1:123456789012:table/cma"`
	const refused = `"ReturnValuesOnConditionCheckFailure":"ALL_OLD"`
	const update = `"Statement":"UPDATE cma SET x = 1 WHERE pk = 'n' AND x = 'no'"`
	for _, c := range []struct {
		op, query, body string
		status          int
		want            string // the whole body, or a part that starts and ends with "..."
	}{
		{"CreateTable", "", `{"TableName":"cma","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`, 200, "......"},
		{"TagResource", "", `{` + arn + `,"Tags":[{"Key":"k","Value":"v"}]}`, 200, ""},
		{"UntagResource", "", `{` + arn + `,"TagKeys":["k"]}`, 200, ""},
		{"PutItem", "", `{"TableName":"cma","Item":{"pk":{"S":"n"},"ns":{"NS":["9","10"]}}}`, 200, "{}"},
		{"GetItem", "", `{"TableName":"cma","Key":{"pk":{"S":"n"}},"ProjectionExpression":"ns"}`, 200, `{"Item":{"ns":{"NS":["9","10"]}}}`},
		{"ExecuteStatement", "", `{"Statement":"SELECT ns FROM cma WHERE pk = 'n'"}`, 200, `{"Items":[{"ns":{"NS":["10","9"]}}]}`},
		{"BatchExecuteStatement", "", `{"Statements":[{"Statement":"SELECT ns FROM cma WHERE pk = 'n'"}]}`, 200, `..."Item":{"ns":{"NS":["10","9"]}}...`},
		{"ExecuteTransaction", "", `{"TransactStatements":[{"Statement":"SELECT ns FROM cma WHERE pk = 'n'"}]}`, 200, `..."Item":{"ns":{"NS":["10","9"]}}...`},
		{"ExecuteStatement", "", `{` + update + `,` + refused + `}`, 400, `..."ns":{"NS":["10","9"]}...`},
		{"ExecuteTransaction", "", `{"TransactStatements":[{` + update + `,` + refused + `}]}`, 400, `..."ns":{"NS":["10","9"]}...`},
		{"BatchExecuteStatement", "", `{"Statements":[{` + update + `,` + refused + `}]}`, 200, `..."ns":{"NS":["10","9"]}...`},
		{"ListTables", "?X-Amz-Algorithm=x", `{}`, 400, `{"__type":"com.amazon.coral.service#InvalidSignatureException"}`},
		{"ListTables", "?X-Amz-Algorithm=x", `{`, 400, `{"__type":"com.amazon.coral.service#SerializationException"}`},
	} {
		st, got := call(c.op, c.query, c.body)
		ok := got == c.want
		if part, cut := strings.CutPrefix(c.want, "..."); cut {
			ok = strings.Contains(got, strings.TrimSuffix(part, "..."))
		}
		if st != c.status || !ok {
			t.Errorf("%s%s %s: %d %s, want %d %s", c.op, c.query, c.body, st, got, c.status, c.want)
		}
	}
}
