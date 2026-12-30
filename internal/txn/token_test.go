package txn_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

func setN(placeholder, n string) *api.TransactWriteItemsInput {
	return &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr("tok"), TransactItems: []api.TransactWriteItem{
		{Update: &api.Update{TableName: api.Ptr("ttm"), Key: key("a"), UpdateExpression: api.Ptr("ADD n " + placeholder),
			ExpressionAttributeValues: types.Values{placeholder: types.N(n)}}}}}
}

// A retry written in another way is a replay: it applies nothing.
func TestTokenMeaning(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "ttm")
	for _, in := range []*api.TransactWriteItemsInput{setN(":a", "1"), setN(":b", "1")} {
		if _, err := e.x.TransactWriteItems(ctx, in, nil); err != nil {
			t.Fatal(err)
		}
	}
	_, err := e.x.TransactWriteItems(ctx, setN(":a", "2"), nil)
	if pe, ok := protocol.AsError(err); !ok || pe.Name() != "IdempotentParameterMismatchException" || pe.Message != txn.MsgTokenMismatch {
		t.Fatalf("got %v", err)
	}
	total := setN(":a", "1")
	total.ReturnConsumedCapacity = api.Ptr(api.ReturnConsumedCapacityTotal)
	if _, err := e.x.TransactWriteItems(ctx, total, nil); !protocol.IsError(err, "IdempotentParameterMismatchException") {
		t.Fatalf("another ReturnConsumedCapacity: got %v", err)
	}
	if n := e.getN(t, "ttm", "a"); n != "1" {
		t.Fatalf("counter %s", n)
	}
}

// A record of the versions before Meaning has the hash of the request as
// written only: the same request still replays, any other is refused.
func TestTokenRecordWithoutMeaning(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "ttm")
	if _, err := e.x.TransactWriteItems(ctx, setN(":a", "1"), nil); err != nil {
		t.Fatal(err)
	}
	k := fdb.Key(e.x.TokenKey("tok"))
	_, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (any, error) {
		v, err := tr.Get(k).Get()
		if err != nil {
			return nil, err
		}
		at, ok := fdbx.MarkerTime(v)
		var rec map[string]json.RawMessage
		if err := json.Unmarshal(fdbx.MarkerPayload(v), &rec); err != nil || !ok || rec["h"] == nil || rec["m"] == nil {
			t.Fatalf("record %q: %v", v, err)
		}
		delete(rec, "m")
		b, err := json.Marshal(rec)
		if err != nil {
			return nil, err
		}
		tr.Set(k, fdbx.MarkerValue(at, b))
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	total := setN(":a", "1")
	total.ReturnConsumedCapacity = api.Ptr(api.ReturnConsumedCapacityTotal)
	if _, err := e.x.TransactWriteItems(ctx, total, nil); err != nil {
		t.Fatalf("the same request: %v", err)
	}
	for _, in := range []*api.TransactWriteItemsInput{setN(":b", "1"), setN(":a", "2")} {
		if _, err := e.x.TransactWriteItems(ctx, in, nil); !protocol.IsError(err, "IdempotentParameterMismatchException") {
			t.Fatalf("got %v", err)
		}
	}
	if n := e.getN(t, "ttm", "a"); n != "1" {
		t.Fatalf("counter %s", n)
	}
}

// A replay lists the item collections of the first answer: none for a table
// created again with a local index since, and then no member at all.
func TestTokenReplayCollections(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	create := func(lsi bool) {
		t.Helper()
		attr := func(n string) api.AttributeDefinition {
			return api.AttributeDefinition{AttributeName: api.Ptr(n), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}
		}
		schema := func(rng string) []api.KeySchemaElement {
			return []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}, {AttributeName: api.Ptr(rng), KeyType: api.Ptr(api.KeyType("RANGE"))}}
		}
		in := &api.CreateTableInput{TableName: api.Ptr("ttl"), BillingMode: api.Ptr(api.BillingModePayPerRequest),
			AttributeDefinitions: []api.AttributeDefinition{attr("pk"), attr("sk")}, KeySchema: schema("sk")}
		if lsi {
			in.AttributeDefinitions = append(in.AttributeDefinitions, attr("lk"))
			in.LocalSecondaryIndexes = []api.LocalSecondaryIndex{{IndexName: api.Ptr("lsi"), KeySchema: schema("lk"),
				Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("KEYS_ONLY"))}}}
		}
		if _, err := e.cat.CreateTable(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	drop := func() {
		t.Helper()
		if _, err := e.cat.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr("ttl")}); err != nil {
			t.Fatal(err)
		}
	}
	send := func(token string) map[string][]api.ItemCollectionMetrics {
		t.Helper()
		out, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: &token, ReturnItemCollectionMetrics: api.Ptr(api.ReturnItemCollectionMetricsSize),
			TransactItems: []api.TransactWriteItem{{Put: &api.Put{TableName: api.Ptr("ttl"), Item: types.Item{"pk": types.S("a"), "sk": types.S("b")}}}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return out.ItemCollectionMetrics
	}
	create(false)
	if m := send("plain"); m == nil || len(m) != 0 {
		t.Fatalf("first answer: %v, want {}", m)
	}
	if m := send("plain"); m != nil {
		t.Fatalf("replay: %v, want no member", m)
	}
	drop()
	create(true)
	if m := send("plain"); m != nil {
		t.Fatalf("replay on the table created again: %v, want no member", m)
	}
	for range 2 {
		if m := send("lsi"); len(m["ttl"]) != 1 {
			t.Fatalf("got %v, want one collection", m)
		}
	}
}
