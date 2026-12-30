package globaltables_test

import (
	"strings"
	"testing"
	"time"
)

const toStrong = `"ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}],"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"us-east-2"}}],"MultiRegionConsistency":"STRONG"`

// The front reads the table of a request as the handlers do, whatever the
// form of the JSON: a STRONG table is never looked for, nor created again, in
// the region's own cell.
func TestFrontLaxBody(t *testing.T) {
	g := newGroup(t, true, east, west)
	ue := g.regions[east].url
	createTable(t, ue, "gtab", nil)
	ok(t, call(t, ue, "UpdateTable", `{"TableName":"gtab",`+toStrong+`}`))
	eventually(t, "STRONG ACTIVE", func() bool { return replicaStatuses(describe(t, ue, "gtab"))[west] == "ACTIVE" })
	forms := map[string]func(string) string{
		"vertical tab":  func(s string) string { return "{\x0b" + s[1:] },
		"trailing data": func(s string) string { return s + " x" },
		"other case":    func(s string) string { return s[:len(s)-1] + `,"tablename":"other"}` },
		"repeated":      func(s string) string { return `{"TableName":"other",` + s[1:] },
	}
	for name, form := range forms {
		ok(t, call(t, ue, "PutItem", form(`{"TableName":"gtab","Item":{"pk":{"S":"`+name+`"}}}`)))
		r := ok(t, call(t, ue, "GetItem", form(`{"TableName":"gtab","Key":{"pk":{"S":"`+name+`"}},"ConsistentRead":true}`)))
		if path(r.Body, "Item", "pk", "S") != name {
			t.Errorf("%s: read %s", name, r.Raw)
		}
		wantErr(t, call(t, ue, "CreateTable", form(`{"TableName":"gtab","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`)),
			"ResourceInUseException", "")
	}
	// What a STRONG table does not support is refused in any form.
	wantErr(t, call(t, ue, "UpdateTimeToLive", `{"TableName":"gtab","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"},"timetolivespecification":{"Enabled":false}}`), "ValidationException", "")
	wantErr(t, call(t, ue, "TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"gtab","tablename":"other","Item":{"pk":{"S":"t"}}}}]}`), "ValidationException", "")
	r := ok(t, call(t, ue, "Scan", "{\x0b"+`"TableName":"gtab"}`))
	if n := path(r.Body, "Count"); n != float64(len(forms)) {
		t.Errorf("Scan counts %v items, want %d", n, len(forms))
	}
}

// A table converts to STRONG right after an index was deleted: the index,
// still DELETING, is not created again.
func TestStrongAfterIndexDeleted(t *testing.T) {
	g := newGroup(t, true, east, west)
	ue := g.regions[east].url
	for _, name := range []string{"gdel0", "gdel1", "gdel2"} {
		createTable(t, ue, name, map[string]any{
			"AttributeDefinitions":   []any{map[string]any{"AttributeName": "pk", "AttributeType": "S"}, map[string]any{"AttributeName": "g", "AttributeType": "S"}},
			"GlobalSecondaryIndexes": []any{map[string]any{"IndexName": "gix", "KeySchema": []any{map[string]any{"AttributeName": "g", "KeyType": "HASH"}}, "Projection": map[string]any{"ProjectionType": "ALL"}}}})
		del := ok(t, call(t, ue, "UpdateTable", `{"TableName":"`+name+`","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"gix"}}]}`))
		if !strings.Contains(del.Raw, `"DELETING"`) {
			t.Fatalf("the index is not DELETING: %s", del.Raw)
		}
		start := time.Now()
		ok(t, call(t, ue, "UpdateTable", `{"TableName":"`+name+`",`+toStrong+`}`))
		t.Logf("%s converted in %v", name, time.Since(start))
		eventually(t, "STRONG ACTIVE", func() bool { return replicaStatuses(describe(t, ue, name))[west] == "ACTIVE" })
		if d := describe(t, ue, name); d["GlobalSecondaryIndexes"] != nil {
			t.Errorf("indexes after the conversion: %v", d["GlobalSecondaryIndexes"])
		}
	}
}
