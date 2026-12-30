package server_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// A request whose attribute values did not decode never runs, wherever the
// body repeats a member to hide them.
func TestTransactRepeatedMemberWithInvalidValue(t *testing.T) {
	url := newHTTP(t)
	createTxnTables(t, url)
	if st, out := post(t, url, "PutItem", []byte(`{"TableName":"txn_a","Item":{"pk":{"S":"kept"}}}`)); st != 200 {
		t.Fatal(st, out)
	}
	const bad = `"ExpressionAttributeValues":{":v":{"N":"abc"}}`
	unread := `{"Put":{"TableName":"txn_a","Item":{"pk":{"S":"other"}},` + bad + `}}`
	for _, item := range []string{
		`{"Update":{"TableName":"txn_a","Key":{"pk":{"S":"new"}},"UpdateExpression":"SET a = :v",` + bad + `},"Update":{}}`,
		`{"Put":{"TableName":"txn_a","Item":{"pk":{"S":"new"}},"ConditionExpression":"a <> :v",` + bad + `},"Put":{}}`,
		`{"Delete":{"TableName":"txn_a","Key":{"pk":{"S":"kept"}},"ConditionExpression":"x <> :v",` + bad + `},"Delete":{}}`,
		`{"Put":{"TableName":"txn_a","Item":{"pk":{"S":"new"},"n":{"N":"abc"}},"Item":{"pk":{"S":"new"}}}}`,
	} {
		for _, items := range []string{item, unread + "," + item, item + "," + unread} {
			st, out := post(t, url, "TransactWriteItems", []byte(`{"TransactItems":[`+items+`]}`))
			if st != 400 {
				t.Errorf("%s: %d %v, want 400", items, st, out)
			}
		}
	}
	for pk, want := range map[string]bool{"kept": true, "new": false} {
		_, out := post(t, url, "GetItem", []byte(`{"TableName":"txn_a","Key":{"pk":{"S":"`+pk+`"}}}`))
		if got := out["Item"] != nil; got != want {
			t.Errorf("item %s present: %v, want %v", pk, got, want)
		}
	}
	// The values of an action without an expression are still not read.
	if st, out := post(t, url, "TransactWriteItems", []byte(`{"TransactItems":[`+unread+`]}`)); st != 200 {
		t.Errorf("unread values: %d %v, want 200", st, out)
	}
}

// Throttling reads the table of a request as its handler does, whatever the
// form of the JSON.
func TestThrottleLaxBody(t *testing.T) {
	p := newThrottlePod(t, fdbtest.Open(t), throttle.Config{BurstSeconds: 2})
	provisionedTable(t, p.client, "tbl", 1, 1, nil)
	url := p.url
	pad := strings.Repeat("x", 20000)
	put := `"TableName":"tbl","Item":{"pk":{"S":"k"},"pad":{"S":"` + pad + `"}}`
	if st, out := post(t, url, "PutItem", []byte(`{`+put+`}`)); st != 200 { // a debt of 19 units
		t.Fatal(st, out)
	}
	for _, body := range []string{
		`{` + put + `}`,
		"{\x0b" + put + `}`,
		`{` + put + `,"x":01}`,
		`{` + put + `} trailing`,
		`{` + put + `,"tablename":"other"}`,
	} {
		if st, out := post(t, url, "PutItem", []byte(body)); st != 400 || !strings.Contains(fmt.Sprint(out["__type"]), "ProvisionedThroughputExceeded") {
			t.Errorf("%.12q...%.20q: %d %v, want ProvisionedThroughputExceededException", body, body[len(body)-20:], st, out)
		}
	}
	tx := `{"TransactItems":[{"Put":{` + put + `,"tablename":"other"}}]}`
	if st, out := post(t, url, "TransactWriteItems", []byte(tx)); st != 400 || !strings.Contains(fmt.Sprint(out["__type"]), "TransactionCanceled") {
		t.Errorf("transaction: %d %v, want TransactionCanceledException", st, out)
	}
}
