// Replays value validation in the request fields not covered by
// validate.json (testdata/contexts.json, tmp/advtc/p_ctx.py): DeleteItem,
// UpdateItem and BatchGetItem keys, BatchWriteItem and TransactWriteItems
// items and keys, TransactGetItems, ExclusiveStartKey, ExpressionAttributeValues
// of Query, Scan, PutItem and transactions, and the legacy Expected,
// AttributeUpdates, ScanFilter and KeyConditions values.

package types

import (
	"errors"
	"strings"
	"testing"
)

// contextKinds says how each request field is decoded and checked.
var contextKinds = map[string]string{
	"bw_put_attr": "item", "tw_put_attr": "item",
	"bw_put_key": "putkey", "tw_put_key": "putkey",
	"delete_key": "key", "update_key": "key", "update_key_noexpr": "key", "bw_del_key": "key",
	"bg_key": "key", "get_proj_key": "key", "tw_del_key": "key", "tg_key": "key",
	"scan_esk": "key", "query_esk": "key",
	"tw_update_eav": "eav", "tw_cc_eav": "eav", "query_eav": "eav", "scan_eav": "eav", "put_cond_eav": "eav",
	"legacy_expected": "legacy", "legacy_attr_updates": "legacy", "legacy_scan_filter": "legacy",
	"legacy_key_conditions": "legacy",
}

// requestLayer lists the contexts where DynamoDB Local answers something that
// is not a value error: key errors wrapped by transactions or
// ExclusiveStartKey, conditions that fail, legacy-only messages. The request
// layer owns them; the value errors in the same contexts are checked.
var requestLayer = map[[2]string]string{
	{"b_empty", "tw_put_key"}:            "TransactionCanceledException [ValidationError]",
	{"b_empty", "tw_del_key"}:            "TransactionCanceledException [ValidationError]",
	{"b_empty", "tg_key"}:                "TransactionCanceledException with the key message",
	{"b_empty", "scan_esk"}:              "ExclusiveStartKey: Type mismatch for attribute to update",
	{"b_empty", "query_esk"}:             "ExclusiveStartKey: Type mismatch for attribute to update",
	{"nestL31", "scan_esk"}:              "ExclusiveStartKey: Type mismatch for attribute to update",
	{"nestL31", "query_esk"}:             "ExclusiveStartKey: Type mismatch for attribute to update",
	{"s_empty", "scan_esk"}:              "ExclusiveStartKey: wrapped key message",
	{"s_empty", "query_esk"}:             "ExclusiveStartKey: wrapped key message",
	{"s_ok", "query_esk"}:                "ExclusiveStartKey does not match the key condition",
	{"b_empty", "legacy_key_conditions"}: "KeyConditions: Condition parameter type does not match schema type",
	{"nestL31", "legacy_key_conditions"}: "KeyConditions: Condition parameter type does not match schema type",
	{"nestL32", "legacy_key_conditions"}: "KeyConditions: Condition parameter type does not match schema type",
	{"nestL32", "tw_update_eav"}:         "accepted in EAV, MsgNestingShort when the update stores it",
	{"nestL32", "tw_cc_eav"}:             "accepted in EAV, the condition then fails",
	{"s_empty", "legacy_key_conditions"}: "KeyConditions: key values are also checked as keys (empty string)",
	{"av_null", "legacy_expected"}:       "Expected: Value must be provided when Exists is null",
	{"av_null", "legacy_attr_updates"}:   "AttributeUpdates: Only DELETE action is allowed when no attribute value is specified",
}

func TestGoldenContexts(t *testing.T) {
	var cases []struct {
		Name   string  `json:"name"`
		Ctx    string  `json:"ctx"`
		Value  string  `json:"value"`
		Status int     `json:"status"`
		Code   *string `json:"code"`
		Msg    *string `json:"msg"`
	}
	readGolden(t, "contexts.json", &cases)
	for _, c := range cases {
		label := c.Name + "/" + c.Ctx
		var err error
		var msg string
		switch contextKinds[c.Ctx] {
		case "item":
			_, _, err, msg = check(t, "typs", "Item", `{"pk":{"S":"k"},"v":`+c.Value+`}`)
		case "putkey":
			_, _, err, msg = check(t, "typs", "Item", `{"pk":`+c.Value+`}`)
		case "key":
			_, _, err, msg = check(t, "typs", "Key", `{"pk":`+c.Value+`}`)
		case "eav":
			_, _, err, msg = check(t, "typs", "ExpressionAttributeValues", `{":v":`+c.Value+`}`)
		case "legacy":
			_, err = ParseAV([]byte(c.Value))
			var e *Error
			if errors.As(err, &e) {
				msg = e.ClientMessage()
			}
		default:
			t.Fatalf("%s: unknown context", label)
		}
		if why, ok := requestLayer[[2]string{c.Name, c.Ctx}]; ok {
			// The value itself passes or fails as DynamoDB says elsewhere;
			// only the request layer's answer differs.
			t.Logf("%s: request layer: %s", label, why)
			continue
		}
		if c.Code != nil && *c.Code == "ConditionalCheckFailedException" {
			if err != nil {
				t.Errorf("%s: value accepted by DynamoDB Local (condition failed), got %v", label, err)
			}
			continue
		}
		expectOracle(t, label, c.Value, err, msg, c.Status, c.Code, c.Msg, "")
	}
}

// TestGoldenMisc pins the answers doc.go describes without a checker in this
// package (testdata/misc.json, tmp/advtc/gen_misc.py): key sizes per request
// context, secondary index key messages, and the lone surrogate and long
// name deviations.
func TestGoldenMisc(t *testing.T) {
	var cases []struct {
		Group  string  `json:"group"`
		Name   string  `json:"name"`
		Status int     `json:"status"`
		Code   *string `json:"code"`
		Msg    *string `json:"msg"`
	}
	readGolden(t, "misc.json", &cases)
	want := map[string]string{
		// key sizes per context
		"keysize/UpdateItem Key":               MsgKeyTooLarge,
		"keysize/BatchWriteItem PutRequest":    MsgKeyTooLarge,
		"keysize/BatchWriteItem DeleteRequest": MsgKeyTooLarge,
		"keysize/BatchGetItem Keys":            MsgKeyTooLarge,
		"keysize/TransactWriteItems Put":       "TransactionCanceledException: Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError]",
		"keysize/TransactGetItems Get":         MsgKeyTooLarge,
		"keysize/Scan ExclusiveStartKey":       "",
		"keysize/Query key condition":          "",
		// index keys
		"index_put/lsi sort 1024":                         "",
		"index_update/lsi sort 1024":                      "",
		"index_put/lsi sort 1025":                         MsgIndexKeyTooLarge,
		"index_update/lsi sort 1025":                      "",
		"index_put/gsi hash 2048":                         "",
		"index_update/gsi hash 2048":                      "",
		"index_put/gsi hash 2049":                         MsgIndexKeyTooLarge,
		"index_update/gsi hash 2049":                      MsgIndexKeyTooLarge,
		"index_put/gsi type":                              MsgIndexKeyTypeMismatch,
		"index_update/gsi type":                           MsgIndexKeyTypeMismatch,
		"index_put/lsi type":                              MsgIndexKeyTypeMismatch,
		"index_update/lsi type":                           "",
		"index_put/gsi empty":                             MsgIndexKeyEmptyPut + "IndexName: gall, IndexKey: g",
		"index_update/gsi empty":                          MsgIndexKeyEmptyUpdate,
		"index_put/lsi too large, gsi empty":              MsgIndexKeyTooLarge,
		"index_update/lsi too large, gsi empty":           MsgIndexKeyEmptyUpdate,
		"index_put/gsi empty, lsi too large":              MsgIndexKeyTooLarge,
		"index_update/gsi empty, lsi too large":           MsgIndexKeyEmptyUpdate,
		"surrogate/key of 2048 lone surrogates":           "",
		"surrogate/key of 2049 lone surrogates":           MsgKeyTooLarge,
		"surrogate/lone surrogate in a non-key attribute": "",
		"surrogate/lone surrogate in an attribute name":   "InternalFailure",
		"surrogate/lone surrogate in a string set":        "",
		"name/name of 50000 bytes":                        "",
		"name/name of 50001 bytes":                        "InternalFailure",
		"name/map key of 50001 bytes":                     "InternalFailure",
	}
	for _, c := range cases {
		label := c.Group + "/" + c.Name
		w, ok := want[label]
		if !ok {
			t.Errorf("%s: no expectation", label)
			continue
		}
		got := ""
		switch {
		case c.Status == 200:
		case c.Status == 500:
			got = deref(c.Code)
		case deref(c.Code) == "ValidationException":
			got = deref(c.Msg)
		default:
			got = deref(c.Code) + ": " + deref(c.Msg)
		}
		if got != w {
			t.Errorf("%s: DynamoDB Local %q, doc.go says %q", label, got, w)
		}
	}
	// Our side of the two deviations.
	key := `{"pk":{"S":"` + strings.Repeat(`\ud800`, 2048) + `"}}`
	if _, _, err, _ := check(t, "typs", "Key", key); err == nil {
		t.Errorf("2048 lone surrogates: accepted, doc.go says we reject them (3 bytes each)")
	}
	name := `{"pk":{"S":"k"},"` + strings.Repeat("n", 50001) + `":{"S":"x"}}`
	if _, err := ParseItem([]byte(name)); err != nil {
		t.Errorf("name of 50001 bytes: %v", err)
	}
}
