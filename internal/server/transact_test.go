package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/servicetest"
)

type txnCase struct {
	Name     string          `json:"name"`
	Op       string          `json:"op"`
	Request  json.RawMessage `json:"request"`
	Raw      *string         `json:"raw"`
	Status   int             `json:"status"`
	Response json.RawMessage `json:"response"`
	Quirk    string          `json:"quirk"`
}

// expandRepeat turns {"__repeat__": [c, n]} back into the long string.
func expandRepeat(v any) any {
	switch x := v.(type) {
	case map[string]any:
		if r, ok := x["__repeat__"].([]any); ok && len(x) == 1 {
			return strings.Repeat(r[0].(string), int(r[1].(float64)))
		}
		for k, e := range x {
			x[k] = expandRepeat(e)
		}
	case []any:
		for i, e := range x {
			x[i] = expandRepeat(e)
		}
	}
	return v
}

func newHTTP(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	return hs.URL
}

func post(t *testing.T, url, op string, body []byte) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("%s: %v: %s", op, err, b)
	}
	return resp.StatusCode, out
}

// normalize makes a response comparable with DynamoDB Local's: error type
// without namespace, "message" whatever its case, ConsumedCapacity sorted
// by table (Local's order is a hash order).
func normalize(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		switch k {
		case "__type":
			s := v.(string)
			out[k] = s[strings.LastIndexByte(s, '#')+1:]
		case "Message", "message":
			out["message"] = v
		case "ConsumedCapacity":
			l, _ := v.([]any)
			sort.Slice(l, func(i, j int) bool {
				return l[i].(map[string]any)["TableName"].(string) < l[j].(map[string]any)["TableName"].(string)
			})
			out[k] = l
		case "ItemCollectionMetrics":
			// The service answers an empty map when SIZE is asked and no
			// table has a local index (ExtendDB suite,
			// tests/test_transact_validation_order.py), Local nothing.
			if m, _ := v.(map[string]any); len(m) > 0 {
				out[k] = v
			}
		case "Responses":
			// An item of which the projection keeps nothing: the service
			// leaves Item out (tests/test_transaction_operations.py).
			l, _ := v.([]any)
			for _, r := range l {
				r, _ := r.(map[string]any)
				if it, _ := r["Item"].(map[string]any); it != nil && len(it) == 0 {
					delete(r, "Item")
				}
			}
			out[k] = v
		default:
			out[k] = v
		}
	}
	return out
}

func createTxnTables(t *testing.T, url string) {
	t.Helper()
	for _, body := range []string{
		`{"TableName":"txn_a","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"}`,
		`{"TableName":"txn_b","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}],"BillingMode":"PAY_PER_REQUEST"}`,
		`{"TableName":"txn_l","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"l","AttributeType":"S"}],"LocalSecondaryIndexes":[{"IndexName":"lix","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],"BillingMode":"PAY_PER_REQUEST"}`,
	} {
		if st, out := post(t, url, "CreateTable", []byte(body)); st != 200 {
			t.Fatalf("CreateTable: %d %v", st, out)
		}
	}
}

// quirkAnswers pins our answer (status, normalized body) to the cases
// where DynamoDB Local answers otherwise (documented in internal/txn/doc.go).
var quirkAnswers = map[string]string{
	"bad ReturnValuesOnConditionCheckFailure": "400 {\"__type\":\"ValidationException\",\"message\":\"1 validation error detected: Value 'FOO' at 'transactItems.1.member.put.returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]\"}",
	"bad ReturnConsumedCapacity":              "400 {\"__type\":\"ValidationException\",\"message\":\"1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]\"}",
	"key update second":                       "400 {\"CancellationReasons\":[{\"Code\":\"None\"},{\"Code\":\"ValidationError\",\"Message\":\"One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [None, ValidationError]\"}",
	"key update + missing table":              "400 {\"__type\":\"ResourceNotFoundException\",\"message\":\"Requested resource not found\"}",
	"key update + duplicate":                  "400 {\"CancellationReasons\":[{\"Code\":\"ValidationError\",\"Message\":\"One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key\"},{\"Code\":\"None\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError, None]\"}",
	"key update + missing key":                "400 {\"CancellationReasons\":[{\"Code\":\"ValidationError\",\"Message\":\"One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key\"},{\"Code\":\"None\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError, None]\"}",
	"check fails + key update":                "400 {\"CancellationReasons\":[{\"Code\":\"None\"},{\"Code\":\"ValidationError\",\"Message\":\"One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [None, ValidationError]\"}",
	"capacity kinds":                          "200 {\"ConsumedCapacity\":[{\"CapacityUnits\":14,\"TableName\":\"txn_a\"},{\"CapacityUnits\":10,\"TableName\":\"txn_b\"}]}",
	// The units of the index are not doubled (service).
	"LSI table":                              "200 {\"ConsumedCapacity\":[{\"CapacityUnits\":2,\"Table\":{\"CapacityUnits\":2},\"TableName\":\"txn_a\"},{\"CapacityUnits\":9,\"LocalSecondaryIndexes\":{\"lix\":{\"CapacityUnits\":1}},\"Table\":{\"CapacityUnits\":8},\"TableName\":\"txn_l\"}],\"ItemCollectionMetrics\":{\"txn_l\":[{\"ItemCollectionKey\":{\"pk\":{\"S\":\"a\"}},\"SizeEstimateRangeGB\":[0,1]},{\"ItemCollectionKey\":{\"pk\":{\"S\":\"b\"}},\"SizeEstimateRangeGB\":[0,1]}]}}",
	"LSI key of the wrong type in an update": "400 {\"CancellationReasons\":[{\"Code\":\"None\"},{\"Code\":\"ValidationError\",\"Message\":\"One or more parameter values were invalid: Type mismatch for Index Key l Expected: S Actual: N IndexName: lix\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [None, ValidationError]\"}",
	"LSI key too large in an update":         "400 {\"CancellationReasons\":[{\"Code\":\"None\"},{\"Code\":\"ValidationError\",\"Message\":\"One or more parameter values were invalid: Size limit exceeded\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [None, ValidationError]\"}",
	"token 5k+5k first":                      "200 {\"ConsumedCapacity\":[{\"CapacityUnits\":20,\"TableName\":\"txn_a\"}]}",
	"token 5k+5k replay":                     "200 {\"ConsumedCapacity\":[{\"CapacityUnits\":8,\"TableName\":\"txn_a\"}]}",
	"get missing key attribute":              "400 {\"CancellationReasons\":[{\"Code\":\"ValidationError\",\"Message\":\"The provided key element does not match the schema\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]\"}",
	"get extra key attribute":                "400 {\"CancellationReasons\":[{\"Code\":\"ValidationError\",\"Message\":\"The provided key element does not match the schema\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]\"}",
	"get key type mismatch":                  "400 {\"CancellationReasons\":[{\"Code\":\"ValidationError\",\"Message\":\"The provided key element does not match the schema\"}],\"__type\":\"TransactionCanceledException\",\"message\":\"Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]\"}",
	"get bad key then missing table":         "400 {\"__type\":\"ResourceNotFoundException\",\"message\":\"Requested resource not found\"}",
	"get bad ReturnConsumedCapacity":         "400 {\"__type\":\"ValidationException\",\"message\":\"1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]\"}",
}

// dropNamedUnits checks the ReadCapacityUnits or WriteCapacityUnits that a
// transaction's ConsumedCapacity repeats beside each CapacityUnits on the
// service (ExtendDB suite, tests/test_partiql_transaction.py,
// test_transact_token_return_fields.py), then removes them: DynamoDB Local
// has none. All the units of an answer have the same name, always
// ReadCapacityUnits for reads.
func dropNamedUnits(t *testing.T, label string, reads bool, answer map[string]any) {
	t.Helper()
	seen := map[string]bool{}
	drop := func(v any) {
		u := v.(map[string]any)
		n := 0
		for _, k := range []string{"ReadCapacityUnits", "WriteCapacityUnits"} {
			if x, ok := u[k]; ok {
				n++
				seen[k] = true
				if !reflect.DeepEqual(x, u["CapacityUnits"]) {
					t.Errorf("%s: %s is %v beside CapacityUnits %v", label, k, x, u["CapacityUnits"])
				}
				delete(u, k)
			}
		}
		if n != 1 {
			t.Errorf("%s: %d of ReadCapacityUnits and WriteCapacityUnits beside CapacityUnits, want 1", label, n)
		}
	}
	entries, _ := answer["ConsumedCapacity"].([]any)
	for _, e := range entries {
		c := e.(map[string]any)
		drop(c)
		if c["Table"] != nil {
			drop(c["Table"])
		}
		for _, k := range []string{"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} {
			m, _ := c[k].(map[string]any)
			for _, u := range m {
				drop(u)
			}
		}
	}
	if len(seen) > 1 || reads && seen["WriteCapacityUnits"] {
		t.Errorf("%s: units named %v", label, seen)
	}
}

// TestOracleTransact replays testdata/oracle_txn.json (recorded on DynamoDB
// Local by internal/txn/testdata/gen_oracle.py) in order.
func TestOracleTransact(t *testing.T) {
	b, err := os.ReadFile("../txn/testdata/oracle_txn.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []txnCase `json:"cases"`
	}
	if err := json.Unmarshal(b, &file); err != nil {
		t.Fatal(err)
	}
	url := newHTTP(t)
	createTxnTables(t, url)
	service := servicetest.Load(t, "oracle_txn")
	quirks := 0
	for _, c := range file.Cases {
		var body []byte
		if c.Raw != nil {
			body = []byte(*c.Raw)
		} else {
			var req any
			if err := json.Unmarshal(c.Request, &req); err != nil {
				t.Fatal(err)
			}
			body, _ = json.Marshal(expandRepeat(req))
		}
		st, got := post(t, url, c.Op, body)
		var want map[string]any
		_ = json.Unmarshal(c.Response, &want)
		want = expandRepeat(want).(map[string]any)
		g, w := normalize(got), normalize(want)
		dropNamedUnits(t, c.Op+" "+c.Name, c.Op == "TransactGetItems", g)
		if w["__type"] == "IdempotentParameterMismatchException" && w["message"] == "" {
			// DynamoDB Local sends an empty message; we send the real
			// service's text.
			delete(g, "message")
			delete(w, "message")
		}
		if c.Quirk == "" {
			if diff, done := service.Check(c.Name, bodyAnswer(c.Status, w), bodyAnswer(st, g)); done {
				if diff != "" {
					t.Errorf("%s %s:\n%s", c.Op, c.Name, diff)
				}
				continue
			}
		}
		same := st == c.Status && reflect.DeepEqual(g, w)
		if c.Quirk != "" {
			quirks++
			gb, _ := json.Marshal(g)
			if same {
				t.Errorf("%s: documented quirk %q no longer differs", c.Name, c.Quirk)
			} else if want, ok := quirkAnswers[c.Name]; !ok || want != fmt.Sprintf("%d %s", st, gb) {
				t.Errorf("%s (quirk: %s): ours\n%q\nwant\n%q", c.Name, c.Quirk, fmt.Sprintf("%d %s", st, gb), want)
			}
			continue
		}
		if !same {
			gb, _ := json.Marshal(g)
			wb, _ := json.Marshal(w)
			t.Errorf("%s %s:\n got %d %.600s\nwant %d %.600s", c.Op, c.Name, st, gb, c.Status, wb)
		}
	}
	t.Logf("%d cases, %d documented quirks", len(file.Cases), quirks)
}

// bodyAnswer is a normalized response as the overrides of package
// servicetest record it.
func bodyAnswer(status int, body map[string]any) servicetest.Answer {
	if status == 200 {
		return servicetest.Answer{}
	}
	typ, _ := body["__type"].(string)
	msg, _ := body["message"].(string)
	// The texts of the reasons, which the message leaves out.
	reasons, _ := body["CancellationReasons"].([]any)
	for i, r := range reasons {
		r, _ := r.(map[string]any)
		if r["Code"] == "ValidationError" {
			msg += fmt.Sprintf(" %d: %v", i+1, r["Message"])
		}
	}
	return servicetest.Answer{Type: typ, Message: msg}
}

// The AWS SDK fills ClientRequestToken itself and parses
// TransactionCanceledException's CancellationReasons.
func TestE2ETransactSDK(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, server.AuthNone)
	c := e.client
	_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("tx_sdk"),
		AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
		KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		BillingMode:          ddb.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	k := func(v string) map[string]ddb.AttributeValue { return map[string]ddb.AttributeValue{"pk": s(v)} }
	out, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddb.TransactWriteItem{
			{Put: &ddb.Put{TableName: aws.String("tx_sdk"), Item: map[string]ddb.AttributeValue{"pk": s("a"), "n": n("1")}}},
			{Update: &ddb.Update{TableName: aws.String("tx_sdk"), Key: k("b"), UpdateExpression: aws.String("ADD n :one"),
				ExpressionAttributeValues: map[string]ddb.AttributeValue{":one": n("1")}}},
		},
		ReturnConsumedCapacity: ddb.ReturnConsumedCapacityTotal,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.ConsumedCapacity) != 1 || *out.ConsumedCapacity[0].CapacityUnits != 4 {
		t.Fatalf("consumed %+v", out.ConsumedCapacity)
	}
	_, err = c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddb.TransactWriteItem{
			{ConditionCheck: &ddb.ConditionCheck{TableName: aws.String("tx_sdk"), Key: k("a"), ConditionExpression: aws.String("n = :two"),
				ExpressionAttributeValues: map[string]ddb.AttributeValue{":two": n("2")}, ReturnValuesOnConditionCheckFailure: ddb.ReturnValuesOnConditionCheckFailureAllOld}},
			{Delete: &ddb.Delete{TableName: aws.String("tx_sdk"), Key: k("b")}},
		},
	})
	var tce *ddb.TransactionCanceledException
	if !errors.As(err, &tce) {
		t.Fatalf("got %v", err)
	}
	if len(tce.CancellationReasons) != 2 || aws.ToString(tce.CancellationReasons[0].Code) != "ConditionalCheckFailed" ||
		aws.ToString(tce.CancellationReasons[1].Code) != "None" || tce.CancellationReasons[0].Item["n"].(*ddb.AttributeValueMemberN).Value != "1" {
		t.Fatalf("reasons %+v", tce.CancellationReasons)
	}
	g, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddb.TransactGetItem{
		{Get: &ddb.Get{TableName: aws.String("tx_sdk"), Key: k("a"), ProjectionExpression: aws.String("n")}},
		{Get: &ddb.Get{TableName: aws.String("tx_sdk"), Key: k("b")}},
		{Get: &ddb.Get{TableName: aws.String("tx_sdk"), Key: k("zz")}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Responses) != 3 || len(g.Responses[0].Item) != 1 || g.Responses[1].Item["n"].(*ddb.AttributeValueMemberN).Value != "1" || g.Responses[2].Item != nil {
		t.Fatalf("responses %+v", g.Responses)
	}
	// Same explicit token, other content.
	tok := aws.String("sdk-token")
	in := &dynamodb.TransactWriteItemsInput{ClientRequestToken: tok, TransactItems: []ddb.TransactWriteItem{
		{Update: &ddb.Update{TableName: aws.String("tx_sdk"), Key: k("b"), UpdateExpression: aws.String("ADD n :one"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":one": n("1")}}}}}
	for i := 0; i < 2; i++ {
		if _, err := c.TransactWriteItems(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	in.TransactItems[0].Update.ExpressionAttributeValues[":one"] = n("5")
	_, err = c.TransactWriteItems(ctx, in)
	var ipm *ddb.IdempotentParameterMismatchException
	if !errors.As(err, &ipm) {
		t.Fatalf("got %v", err)
	}
	gi, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("tx_sdk"), Key: k("b")})
	if err != nil {
		t.Fatal(err)
	}
	if v := gi.Item["n"].(*ddb.AttributeValueMemberN).Value; v != "2" {
		t.Fatalf("n = %s, want 2", v)
	}
}
