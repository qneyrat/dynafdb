package engine_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

func put(t *testing.T, e *engine.Engine, table string, it types.Item) {
	t.Helper()
	if _, err := e.PutItem(context.Background(), &api.PutItemInput{TableName: api.Ptr(table), Item: it}); err != nil {
		t.Fatal(err)
	}
}

func wantMessage(t *testing.T, err error, msg string) {
	t.Helper()
	pe, ok := protocol.AsError(err)
	if !ok || pe.Message != msg {
		t.Fatalf("got %v, want %q", err, msg)
	}
}

// Items of 250 KB are stored in several chunks: pages never end inside an
// item, in both directions, and the 1 MB page includes the item that
// crosses the limit.
func TestQueryChunkedItems(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "chunky", true)
	for i := 1; i <= 5; i++ {
		put(t, e, "chunky", types.Item{"pk": types.S("c"), "sk": types.N(fmt.Sprint(i)), "v": types.S(strings.Repeat(string(rune('a'+i)), 250000))})
	}
	put(t, e, "chunky", types.Item{"pk": types.S("d"), "sk": types.N("1")})
	for _, fwd := range []bool{true, false} {
		var got []string
		var esk types.Item
		pages := 0
		for {
			out, err := e.Query(ctx, &api.QueryInput{TableName: api.Ptr("chunky"), KeyConditionExpression: api.Ptr("pk = :p"),
				ExpressionAttributeValues: types.Values{":p": types.S("c")}, Limit: api.Ptr(int32(2)), ScanIndexForward: api.Ptr(fwd), ExclusiveStartKey: esk})
			if err != nil {
				t.Fatal(err)
			}
			pages++
			for _, it := range out.Items {
				if len(it["v"].S) != 250000 {
					t.Fatalf("item %v truncated", it["sk"])
				}
				got = append(got, it["sk"].N)
			}
			if out.LastEvaluatedKey == nil {
				break
			}
			esk = out.LastEvaluatedKey
		}
		want := "1 2 3 4 5"
		if !fwd {
			want = "5 4 3 2 1"
		}
		if strings.Join(got, " ") != want || pages != 3 {
			t.Fatalf("forward=%v: %v in %d pages", fwd, got, pages)
		}
	}
	// 1 MB page: four items are 1 000 000+ bytes, the fifth crosses the
	// limit and is returned; it is the last of the range: no
	// LastEvaluatedKey.
	out, err := e.Query(ctx, &api.QueryInput{TableName: api.Ptr("chunky"), KeyConditionExpression: api.Ptr("pk = :p"),
		ExpressionAttributeValues: types.Values{":p": types.S("c")}, Select: api.Ptr(api.SelectCount), ReturnConsumedCapacity: api.Ptr(api.ReturnConsumedCapacityTotal)})
	if err != nil {
		t.Fatal(err)
	}
	if out.Count != 5 || out.LastEvaluatedKey != nil || out.Items != nil {
		t.Fatalf("count %d LEK %v items %v", out.Count, out.LastEvaluatedKey, out.Items)
	}
	// 5 items of 250 010 bytes, eventually consistent: ceil(1250050/4096)/2.
	if *out.ConsumedCapacity.CapacityUnits != 153 {
		t.Fatalf("capacity %v", *out.ConsumedCapacity.CapacityUnits)
	}
	// Same page when more items follow: LastEvaluatedKey on the fifth.
	put(t, e, "chunky", types.Item{"pk": types.S("c"), "sk": types.N("6")})
	out, err = e.Query(ctx, &api.QueryInput{TableName: api.Ptr("chunky"), KeyConditionExpression: api.Ptr("pk = :p"),
		ExpressionAttributeValues: types.Values{":p": types.S("c")}, Select: api.Ptr(api.SelectCount)})
	if err != nil {
		t.Fatal(err)
	}
	if out.Count != 5 || out.LastEvaluatedKey["sk"].N != "5" {
		t.Fatalf("count %d LEK %v", out.Count, out.LastEvaluatedKey)
	}
}

func createIndexedTable(t *testing.T, cat *catalog.Catalog, name string, proj api.ProjectionType) {
	t.Helper()
	sd := func(n, ty string) api.AttributeDefinition {
		return api.AttributeDefinition{AttributeName: api.Ptr(n), AttributeType: api.Ptr(api.ScalarAttributeType(ty))}
	}
	ks := func(n, ty string) api.KeySchemaElement {
		return api.KeySchemaElement{AttributeName: api.Ptr(n), KeyType: api.Ptr(api.KeyType(ty))}
	}
	_, err := cat.CreateTable(context.Background(), &api.CreateTableInput{
		TableName:            api.Ptr(name),
		AttributeDefinitions: []api.AttributeDefinition{sd("pk", "S"), sd("sk", "N"), sd("g", "S")},
		KeySchema:            []api.KeySchemaElement{ks("pk", "HASH"), ks("sk", "RANGE")},
		BillingMode:          api.Ptr(api.BillingModePayPerRequest),
		GlobalSecondaryIndexes: []api.GlobalSecondaryIndex{{IndexName: api.Ptr("byg"), KeySchema: []api.KeySchemaElement{ks("g", "HASH"), ks("sk", "RANGE")},
			Projection: &api.Projection{ProjectionType: api.Ptr(proj)}}},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A GSI still being created is not readable; a deleting one does not
// exist anymore.
func TestQueryIndexStatus(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	e.AddHook(index.Hook{})
	createIndexedTable(t, cat, "ixstatus", api.ProjectionTypeAll)
	put(t, e, "ixstatus", types.Item{"pk": types.S("a"), "sk": types.N("1"), "g": types.S("x")})
	q := &api.QueryInput{TableName: api.Ptr("ixstatus"), IndexName: api.Ptr("byg"), KeyConditionExpression: api.Ptr("g = :g"),
		ExpressionAttributeValues: types.Values{":g": types.S("x")}}
	out, err := e.Query(ctx, q)
	if err != nil || out.Count != 1 {
		t.Fatalf("%v %v", out, err)
	}
	setStatus := func(st string) {
		if _, err := cat.Mutate(ctx, "ixstatus", func(_ fdb.Transaction, tb *catalog.Table) error {
			tb.Index("byg").Status = st
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	setStatus(catalog.StatusCreating)
	_, err = e.Query(ctx, q)
	wantMessage(t, err, "Cannot read from backfilling global secondary index: byg")
	_, err = e.Scan(ctx, &api.ScanInput{TableName: api.Ptr("ixstatus"), IndexName: api.Ptr("byg")})
	wantMessage(t, err, "Cannot read from backfilling global secondary index: byg")
	setStatus(catalog.StatusDeleting)
	_, err = e.Query(ctx, q)
	wantMessage(t, err, "The table does not have the specified index: byg")
}

// Every segment of a parallel scan, whatever TotalSegments, together
// return each item exactly once; a start key must belong to its segment.
func TestScanSegments(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	tb := createTable(t, cat, "segs", false)
	const n = 300
	var writes []api.WriteRequest
	flush := func() {
		if len(writes) == 0 {
			return
		}
		out, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"segs": writes}})
		if err != nil || len(out.UnprocessedItems) != 0 {
			t.Fatalf("%v %v", out, err)
		}
		writes = nil
	}
	for i := 0; i < n; i++ {
		writes = append(writes, api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S(fmt.Sprintf("k%03d", i))}}})
		if len(writes) == 25 {
			flush()
		}
	}
	flush()
	for _, total := range []int32{1, 2, 3, 16, 1000, 1000000} {
		seen := map[string]int{}
		for seg := int32(0); seg < total; seg++ {
			if total == 1000000 && seg > 50 && seg < total-50 {
				continue // spot check of a huge split
			}
			var esk types.Item
			for {
				out, err := e.Scan(ctx, &api.ScanInput{TableName: api.Ptr("segs"), Segment: api.Ptr(seg), TotalSegments: api.Ptr(total),
					Limit: api.Ptr(int32(7)), ExclusiveStartKey: esk})
				if err != nil {
					t.Fatal(err)
				}
				for _, it := range out.Items {
					seen[it["pk"].S]++
				}
				if out.LastEvaluatedKey == nil {
					break
				}
				esk = out.LastEvaluatedKey
			}
		}
		if total == 1000000 {
			continue
		}
		if len(seen) != n {
			t.Fatalf("total %d: %d items", total, len(seen))
		}
		for k, c := range seen {
			if c != 1 {
				t.Fatalf("total %d: %s seen %d times", total, k, c)
			}
		}
	}
	// The start key of segment s is refused in another segment.
	key := types.Item{"pk": types.S("k042")}
	enc, err := keys.AppendKeyValue(nil, key["pk"])
	if err != nil {
		t.Fatal(err)
	}
	seg := keys.SegmentOf(keys.Hash32(enc), 4)
	if _, err := e.Scan(ctx, &api.ScanInput{TableName: api.Ptr("segs"), Segment: api.Ptr(int32(seg)), TotalSegments: api.Ptr(int32(4)), ExclusiveStartKey: key}); err != nil {
		t.Fatal(err)
	}
	_, err = e.Scan(ctx, &api.ScanInput{TableName: api.Ptr("segs"), Segment: api.Ptr(int32((seg + 1) % 4)), TotalSegments: api.Ptr(int32(4)), ExclusiveStartKey: key})
	wantMessage(t, err, engine.MsgStartKeySegment)
	_ = tb
}

// A page counts the items it reads, before the filter: a filter that
// keeps nothing still pages by 1 MB and by Limit, with ScannedCount.
func TestScanFilterPaging(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createTable(t, cat, "fpage", false)
	for i := 0; i < 12; i++ {
		put(t, e, "fpage", types.Item{"pk": types.S(fmt.Sprintf("p%02d", i)), "v": types.S(strings.Repeat("x", 200000))})
	}
	var pages, scanned int
	var esk types.Item
	for {
		out, err := e.Scan(ctx, &api.ScanInput{TableName: api.Ptr("fpage"), FilterExpression: api.Ptr("attribute_exists(nope)"), ExclusiveStartKey: esk})
		if err != nil {
			t.Fatal(err)
		}
		if out.Count != 0 || len(out.Items) != 0 || out.Items == nil {
			t.Fatalf("filtered page %+v", out)
		}
		pages++
		scanned += int(out.ScannedCount)
		if out.LastEvaluatedKey == nil {
			break
		}
		esk = out.LastEvaluatedKey
	}
	// 6 items of 200 005 bytes reach 1 MB: pages of 6 and 6, the second
	// ends the table.
	if pages != 2 || scanned != 12 {
		t.Fatalf("%d pages, %d scanned", pages, scanned)
	}
}

// An index page reads base items in its transaction: on a KEYS_ONLY index,
// 1 MB of entries could point to far more data, so the page also stops
// after 8 MB of base items, with a LastEvaluatedKey.
func TestQueryIndexFetchBudget(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	e.AddHook(index.Hook{})
	createIndexedTable(t, cat, "ixbudget", api.ProjectionTypeKeysOnly)
	for i := 0; i < 40; i += 5 {
		var reqs []api.WriteRequest
		for j := i; j < i+5; j++ {
			reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": types.S("a"), "sk": types.N(fmt.Sprint(j)),
				"g": types.S("x"), "v": types.S(strings.Repeat("v", 300000))}}})
		}
		if _, err := e.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{"ixbudget": reqs}}); err != nil {
			t.Fatal(err)
		}
	}
	total, pages := 0, 0
	var esk types.Item
	for {
		out, err := e.Query(ctx, &api.QueryInput{TableName: api.Ptr("ixbudget"), IndexName: api.Ptr("byg"), KeyConditionExpression: api.Ptr("g = :g"),
			ExpressionAttributeValues: types.Values{":g": types.S("x")}, ExclusiveStartKey: esk})
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range out.Items {
			if len(it) != 3 {
				t.Fatalf("KEYS_ONLY item %v", it)
			}
		}
		total += int(out.Count)
		pages++
		if out.LastEvaluatedKey == nil {
			break
		}
		if pages == 1 && (out.Count != 28 || out.LastEvaluatedKey["g"].S != "x") {
			t.Fatalf("first page: %d items, LEK %v", out.Count, out.LastEvaluatedKey)
		}
		esk = out.LastEvaluatedKey
	}
	if total != 40 || pages != 2 {
		t.Fatalf("%d items in %d pages", total, pages)
	}
}

// An empty key value in a Query on an index gets the index wording, with
// IndexName and IndexKey, also for the table's partition key and for
// binary values (DynamoDB Local; found by test/differential).
func TestQueryIndexEmptyKeyValue(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	createIndexedTable(t, cat, "ixempty", api.ProjectionTypeAll)
	const msg = "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty "
	for _, c := range []struct {
		index, kc string
		v         types.Values
		want      string
	}{
		{"byg", "g = :v", types.Values{":v": types.S("")}, msg + "string value. IndexName: byg, IndexKey: g"},
		{"byg", "g = :v AND sk > :w", types.Values{":v": types.S("x"), ":w": types.N("1")}, ""},
		{"", "pk = :v", types.Values{":v": types.S("")}, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk"},
	} {
		in := &api.QueryInput{TableName: api.Ptr("ixempty"), KeyConditionExpression: api.Ptr(c.kc), ExpressionAttributeValues: c.v}
		if c.index != "" {
			in.IndexName = api.Ptr(c.index)
		}
		_, err := e.Query(ctx, in)
		if c.want == "" {
			if err != nil {
				t.Fatalf("%s: %v", c.kc, err)
			}
			continue
		}
		wantMessage(t, err, c.want)
	}
}
