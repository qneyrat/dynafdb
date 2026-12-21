package index_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// TestPlanScan reads a GSI partition through Plan.Scan: projected
// entries, LastEvaluatedKey attributes, pages cut on the projected size,
// resumption by StartKey, and an LSI read that fetches.
func TestPlanScan(t *testing.T) {
	e := newEnv(t)
	e.createTable(t, []byte(`{"TableName":"base","BillingMode":"PAY_PER_REQUEST",
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"l","AttributeType":"N"},{"AttributeName":"g","AttributeType":"S"}],
 "LocalSecondaryIndexes":[{"IndexName":"byl","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}],
 "GlobalSecondaryIndexes":[{"IndexName":"byg","KeySchema":[{"AttributeName":"g","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["v"]}}]}`))
	big := strings.Repeat("x", 1000)
	for i := range 10 {
		put(t, e, fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s"},"g":{"S":"G"},"l":{"N":"%d"},"v":{"S":"%s"},"w":{"S":"%s"}}`, i, 9-i, big, big))
	}
	tb := e.table(t, "base")
	gix, _ := index.Lookup(tb, "byg")
	plan, err := index.CheckRead(tb, gix, index.ReadRequest{})
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := keys.GSIPartitionPrefix(tb.Prefix, gix.Num, types.S("G"))
	if err != nil {
		t.Fatal(err)
	}
	begin, end := keys.ComponentRange(prefix)
	var pages [][]index.Record
	for {
		var page []index.Record
		res, err := fdbx.Read(context.Background(), e.db, func(tr fdb.ReadTransaction) (engine.ScanResult, error) {
			page = page[:0]
			return plan.Scan(tr, engine.RangeOptions{Begin: begin, End: end, MaxBytes: 3000}, func(r index.Record) (bool, error) {
				page = append(page, r)
				return true, nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
		pages = append(pages, page)
		if !res.More {
			break
		}
		// Resume from the LastEvaluatedKey, as a client would.
		k, err := index.StartKey(tb, gix, page[len(page)-1].Key)
		if err != nil {
			t.Fatal(err)
		}
		_, begin = keys.ComponentRange(k)
	}
	var order []string
	for _, p := range pages {
		if len(p) > 3 {
			t.Errorf("page of %d entries of ~1010 bytes with MaxBytes 3000", len(p))
		}
		for _, r := range p {
			if len(r.Item) != 5 || r.Item["w"].Kind != 0 || r.Size != types.ItemSize(r.Item) || r.ItemSize <= r.Size {
				t.Errorf("record %v size %d item size %d", r.Item, r.Size, r.ItemSize)
			}
			if len(r.Key) != 4 {
				t.Errorf("key %v", r.Key)
			}
			order = append(order, r.Item["l"].N)
		}
	}
	if got := strings.Join(order, ","); got != "0,1,2,3,4,5,6,7,8,9" {
		t.Errorf("order %s", got)
	}

	// LSI KEYS_ONLY with Select ALL_ATTRIBUTES: the base item is fetched.
	lix, _ := index.Lookup(tb, "byl")
	plan, err = index.CheckRead(tb, lix, index.ReadRequest{Select: index.SelectAllAttributes})
	if err != nil || !plan.Fetch {
		t.Fatalf("plan %+v %v", plan, err)
	}
	b, en, err := keys.LSIPartitionRange(tb.Prefix, lix.Num, types.S("p3"))
	if err != nil {
		t.Fatal(err)
	}
	recs, err := fdbx.Read(context.Background(), e.db, func(tr fdb.ReadTransaction) ([]index.Record, error) {
		var out []index.Record
		_, err := plan.Scan(tr, engine.RangeOptions{Begin: b, End: en}, func(r index.Record) (bool, error) {
			out = append(out, r)
			return true, nil
		})
		return out, err
	})
	if err != nil || len(recs) != 1 || len(recs[0].Item) != 6 || recs[0].Size >= 100 {
		t.Fatalf("LSI fetch: %v %v", recs, err)
	}
}
