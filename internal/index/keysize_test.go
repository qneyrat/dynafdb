package index_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

const binTable = `{"TableName":"base","BillingMode":"PAY_PER_REQUEST",
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"B"},{"AttributeName":"sk","AttributeType":"B"}]}`

// Keys within DynamoDB's sizes (2048 and 1024 bytes) made of 0x00 bytes: each
// byte takes two in a FoundationDB key, and a GSI entry holds four of them.
func zeroItem() types.Item {
	z := func(n int) types.AV { return types.B(bytes.Repeat([]byte{0}, n)) }
	return types.Item{"pk": z(2048), "sk": z(1024), "g": z(2048), "r": z(1024)}
}

func createBinGSI(t *testing.T, e *env) {
	t.Helper()
	b := api.ScalarAttributeType("B")
	_, err := e.cat.UpdateTable(context.Background(), &api.UpdateTableInput{TableName: api.Ptr("base"),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("g"), AttributeType: &b}, {AttributeName: api.Ptr("r"), AttributeType: &b}},
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{IndexName: api.Ptr("gix"),
			KeySchema:  []api.KeySchemaElement{{AttributeName: api.Ptr("g"), KeyType: api.Ptr(api.KeyType("HASH"))}, {AttributeName: api.Ptr("r"), KeyType: api.Ptr(api.KeyType("RANGE"))}},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionTypeAll)}}}}})
	if err != nil {
		t.Fatal(err)
	}
}

// An item whose GSI entry would be over FoundationDB's key size is refused
// with a client error, and nothing of it is stored; one byte of key less at
// the limit, it is stored and indexed.
func TestEntryKeyTooLarge(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.createTable(t, []byte(binTable))
	createBinGSI(t, e)
	e.runJobs(t)
	put := func(it types.Item) error {
		_, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("base"), Item: it})
		return err
	}
	err := put(zeroItem())
	if !protocol.IsError(err, "ValidationException") || !strings.Contains(err.Error(), "index gix take") {
		t.Errorf("item with a key too large: %v, want a ValidationException naming the index", err)
	}
	// The largest item that fits: fewer 0x00 bytes in the index sort key.
	fits := 0
	for n := 1; n <= 1024; n++ {
		it := zeroItem()
		r := bytes.Repeat([]byte{1}, 1024)
		copy(r, make([]byte, n))
		it["r"], it["sk"] = types.B(r), types.B([]byte("b"))
		if err := put(it); err != nil {
			if !protocol.IsError(err, "ValidationException") {
				t.Fatalf("%d zero bytes: %v", n, err)
			}
			break
		}
		fits = n
	}
	if fits == 0 || fits == 1024 {
		t.Errorf("%d zero bytes fit in the index sort key, want a limit in between", fits)
	}
	r, err := index.Check(ctx, e.cat, "base", "gix", index.CheckOptions{})
	if err != nil || !r.Consistent() || r.Entries != 1 {
		t.Errorf("index check: %+v, %v", r, err)
	}
}

// Such an item written before the index does not stop the backfill: it has no
// entry, as an item with a key of the wrong type.
func TestBackfillSkipsEntryKeyTooLarge(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.createTable(t, []byte(binTable))
	small := types.Item{"pk": types.B([]byte("a")), "sk": types.B([]byte("b")), "g": types.B([]byte("g")), "r": types.B([]byte("r"))}
	for _, it := range []types.Item{zeroItem(), small} {
		if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("base"), Item: it}); err != nil {
			t.Fatal(err)
		}
	}
	createBinGSI(t, e)
	e.runJobs(t)
	if g := gsiDesc(describe(t, e, "base"), "gix"); *g.IndexStatus != "ACTIVE" {
		t.Errorf("index %s: one item stops its backfill", *g.IndexStatus)
	}
	r, err := index.Check(ctx, e.cat, "base", "gix", index.CheckOptions{})
	if err != nil || !r.Consistent() || r.Entries != 1 {
		t.Errorf("index check: %+v, %v", r, err)
	}
	key := types.Item{"pk": zeroItem()["pk"], "sk": zeroItem()["sk"]}
	if _, err := e.eng.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("base"), Key: key}); err != nil {
		t.Errorf("deleting the item: %v", err)
	}
}
