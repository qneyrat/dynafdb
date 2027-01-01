package differential

import (
	"encoding/json"
	"testing"
)

// The units of the indexes explain a lower total of TransactWriteItems only
// on a table that has one, and never units of the table left undoubled.
func TestKnownTransactionTotal(t *testing.T) {
	for _, c := range []struct {
		name         string
		oracle, ours float64
		indexed      bool
		known        bool
	}{
		{"one index", 4, 3, true, true},
		{"no index", 4, 3, false, false},
		{"table not doubled, no index", 2, 1, false, false},
		{"table not doubled, one index", 4, 2, true, false},
	} {
		answer := func(units float64) any {
			return map[string]any{"ConsumedCapacity": []any{map[string]any{"TableName": "x_t0", "CapacityUnits": units}}}
		}
		r := Result{Op: &Op{Kind: KindCall, Target: "TransactWriteItems", Body: json.RawMessage(`{"TransactItems":[{"Put":{"TableName":"@@T0@@"}}],"ReturnConsumedCapacity":"TOTAL"}`)},
			Oracle: answer(c.oracle), Ours: answer(c.ours), Before: []any{nil}, Indexed: map[string]bool{"x_t0": c.indexed}}
		d := Diff{Path: "ConsumedCapacity[0].CapacityUnits", Oracle: c.oracle, Ours: c.ours}
		if got := Known(r, d); (got != "") != c.known {
			t.Errorf("%s: known %q, want known: %v", c.name, got, c.known)
		}
	}
}

// Each difference of the first two columns is the documented one; the last
// column is close to it and stays unexplained.
func TestKnownWordings(t *testing.T) {
	const (
		emptyKey  = msgEmptyIndexKey + " The AttributeValue for a key attribute cannot contain an empty string value. IndexName: gsi1, IndexKey: gk"
		indexType = msgIndexKeyType + " gs Expected: N Actual: S IndexName: gsi1"
		badPath   = "The document path provided in the update expression is invalid for update"
		badType   = "1 validation error detected: Invalid ConditionExpression: Invalid attribute type name found; type: X, valid types: {S,N}"
		duplicate = "Transaction request cannot include multiple operations on one item"
	)
	for _, c := range []struct{ target, path, oracle, ours, other string }{
		{"UpdateTable", "message", "Table already has an enabled stream", "Table already has an enabled stream: TableName: t", "Table is already being deleted: t"},
		{"UpdateTimeToLive", "message", "TimeToLive is active on a different AttributeName", "TimeToLive is active on a different AttributeName: current AttributeName is x", "TimeToLive is already enabled"},
		{"TransactWriteItems", "message", badPath, duplicate, "Transaction request cannot include more"},
		{"TransactWriteItems", "message", emptyKey, duplicate, "The provided key element does not match the schema"},
		{"TransactWriteItems", "message", badPath, emptyKey, "The provided key element does not match the schema"},
		{"BatchWriteItem", "message", emptyKey, indexType, "The provided key element does not match the schema"},
		{"PutItem", "message", emptyKey, badType, "The provided key element does not match the schema"},
		{"PutItem", "message", msgIndexKeyType, badType, "The provided key element does not match the schema"},
		{"UpdateItem", "message", badPath, indexType, badType},
		{"UpdateItem", "message", "Invalid UpdateExpression: Syntax error", badType, "The provided key element does not match the schema"},
		{"TransactWriteItems", "message", "Invalid UpdateExpression: Syntax error", "Invalid ConditionExpression: Syntax error", duplicate},
		{"TransactWriteItems", "message", "Item size to update has exceeded the maximum allowed size", "Invalid UpdateExpression: Syntax error", duplicate},
		{"Scan", "failed.message", "Cannot do operations on a non-existent table", "Requested resource not found", "Requested resource not found: Table: t not found"},
		{"GetRecords", "DescribeTable.message", "Cannot do operations on a non-existent table", "Requested resource not found: Table: t not found", "Requested resource not found"},
	} {
		known := func(ours string) string {
			answer := func(msg string) any { return map[string]any{"error": "ValidationException", "message": msg} }
			r := Result{Op: &Op{Kind: KindCall, Target: c.target, Body: json.RawMessage(`{}`)}, Oracle: answer(c.oracle), Ours: answer(ours)}
			return Known(r, Diff{Path: c.path, Oracle: c.oracle, Ours: ours})
		}
		if known(c.ours) == "" {
			t.Errorf("%s: %q unexplained", c.target, c.ours)
		}
		if why := known(c.other); why != "" {
			t.Errorf("%s: %q explained by %q", c.target, c.other, why)
		}
	}
}

// What a tableWait op holds under UpdateTable and After, and the index being
// deleted that loses its key schema.
func TestKnownDescriptions(t *testing.T) {
	desc := func(status string) any {
		return map[string]any{"UpdateTable": map[string]any{"TableDescription": map[string]any{"GlobalSecondaryIndexes": []any{map[string]any{"IndexName": "g", "IndexStatus": status}}}}}
	}
	known := func(status string, d Diff) bool {
		return Known(Result{Op: &Op{Kind: KindTableWait, Target: "UpdateTable", Body: json.RawMessage(`{}`)}, Oracle: desc(status), Ours: desc(status)}, d) != ""
	}
	schema := Diff{Path: "UpdateTable.TableDescription.GlobalSecondaryIndexes[0].KeySchema", Oracle: []any{}}
	if !known("DELETING", schema) || known("ACTIVE", schema) {
		t.Error("the key schema of an index is known to be left out while DELETING only")
	}
	for path, want := range map[string]bool{
		"After.Table.WarmThroughput":                  true,
		"UpdateTable.TableDescription.WarmThroughput": true,
		"After.Table.KeySchema":                       false,
	} {
		if known("ACTIVE", Diff{Path: path, Ours: map[string]any{}}) != want {
			t.Errorf("%s: known, want %v", path, want)
		}
	}
}

func TestKnownUpdatedList(t *testing.T) {
	str := func(l ...string) any {
		out := []any{}
		for _, s := range l {
			out = append(out, map[string]any{"S": s})
		}
		return out
	}
	for _, c := range []struct {
		oracle, ours any
		known        bool
	}{
		{str("a", "b", "c"), str("a", "c"), true},
		{str("a", "b", "c"), str("c", "a"), false},
		{str("a", "b"), str("x"), false},
		{str("a", "b"), str(), false},
	} {
		r := Result{Op: &Op{Kind: KindCall, Target: "UpdateItem", Body: json.RawMessage(`{"ReturnValues":"UPDATED_NEW"}`)}}
		if got := Known(r, Diff{Path: "Attributes.l.L", Oracle: c.oracle, Ours: c.ours}) != ""; got != c.known {
			t.Errorf("%v for %v: known %v", c.ours, c.oracle, got)
		}
	}
}

// An item deleted by DynamoDB Local alone aborts the episode only when it has
// no value for the attribute that TTL reads.
func TestTTLAttributeOfAnotherSetting(t *testing.T) {
	for _, c := range []struct {
		attr  string
		abort bool
	}{{"other", true}, {"exp", false}} {
		answer := func(deleted bool) any {
			return map[string]any{"Deleted": deleted, "TimeToLive": map[string]any{"TimeToLiveDescription": map[string]any{"AttributeName": c.attr, "TimeToLiveStatus": "ENABLED"}}}
		}
		r := Result{Op: &Op{Kind: KindTTLExpire, Target: "PutItem", Body: json.RawMessage(`{"Item":{"pk":{"S":"a"},"exp":{"N":"1"}}}`)}, Oracle: answer(true), Ours: answer(false)}
		if got := oracleFailure(r) != ""; got != c.abort {
			t.Errorf("TTL on %q: aborted %v, want %v", c.attr, got, c.abort)
		}
	}
}
