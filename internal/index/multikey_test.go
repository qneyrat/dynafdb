package index_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// createMultiGSI adds, online, the GSI mkx with HASH g (S), w (N) and RANGE
// r (N), v (S), projecting KEYS_ONLY.
func createMultiGSI(t *testing.T, e *env) {
	t.Helper()
	el := func(n, kt string) api.KeySchemaElement {
		return api.KeySchemaElement{AttributeName: api.Ptr(n), KeyType: api.Ptr(api.KeyType(kt))}
	}
	def := func(n, at string) api.AttributeDefinition {
		return api.AttributeDefinition{AttributeName: api.Ptr(n), AttributeType: api.Ptr(api.ScalarAttributeType(at))}
	}
	out, err := e.cat.UpdateTable(context.Background(), &api.UpdateTableInput{
		TableName:            api.Ptr("base"),
		AttributeDefinitions: []api.AttributeDefinition{def("g", "S"), def("w", "N"), def("r", "N"), def("v", "S")},
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{
			IndexName:  api.Ptr("mkx"),
			KeySchema:  []api.KeySchemaElement{el("g", "HASH"), el("w", "HASH"), el("r", "RANGE"), el("v", "RANGE")},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("KEYS_ONLY"))},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	g := gsiDesc(out.TableDescription, "mkx")
	if g == nil || len(g.KeySchema) != 4 || *g.KeySchema[1].AttributeName != "w" || *g.KeySchema[2].KeyType != "RANGE" {
		t.Fatalf("UpdateTable description: %+v", g)
	}
}

// A multi-attribute GSI created online on a table under concurrent writes,
// with injected conflicts and commit_unknown_result, ends exact; items that
// do not conform (another type, aggregate sizes over the limits) are not in
// it, and writes are then refused with DynamoDB Local's messages.
func TestMultiKeyBackfillUnderConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.mgr.Segments, e.mgr.StepItems = 8, 4
	e.createTable(t, []byte(baseTable))
	const keysN = 120
	for i := range keysN {
		put(t, e, fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"},"g":{"S":"G%d"},"w":{"N":"%d"},"r":{"N":"%d"},"v":{"S":"v%d"},"l":{"N":"%d"}}`,
			i%13, i, i%3, i%2, i%7, i%5, i))
	}
	// Written before the index exists, refused by its key checks afterwards.
	put(t, e, `{"pk":{"S":"bad"},"sk":{"S":"type"},"g":{"S":"G"},"w":{"S":"not a number"},"r":{"N":"1"},"v":{"S":"x"}}`)
	put(t, e, fmt.Sprintf(`{"pk":{"S":"bad"},"sk":{"S":"range"},"g":{"S":"G"},"w":{"N":"1"},"r":{"N":"1"},"v":{"S":"%s"}}`, strings.Repeat("v", 1024)))
	faults := &fdbx.Faults{}
	e.db.SetFaults(faults)

	wctx, cancelWriters := context.WithCancel(ctx)
	var wg sync.WaitGroup
	stopWriters := func() { cancelWriters(); wg.Wait() }
	t.Cleanup(stopWriters)
	var writes atomic.Int64
	for w := range 4 {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(seed))
			for wctx.Err() == nil {
				i := rnd.Intn(keysN + 30)
				key := fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"}}`, i%13, i)
				var op, body string
				switch rnd.Intn(5) {
				case 0, 1:
					op = "PutItem"
					item := fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"},"g":{"S":"G%d"}`, i%13, i, rnd.Intn(3))
					if rnd.Intn(4) > 0 {
						item += fmt.Sprintf(`,"w":{"N":"%d"}`, rnd.Intn(2))
					}
					if rnd.Intn(4) > 0 {
						item += fmt.Sprintf(`,"r":{"N":"%d"},"v":{"S":"v%d"}`, rnd.Intn(7), rnd.Intn(5))
					}
					body = `{"TableName":"base","Item":` + item + `}}`
				case 2, 3:
					op = "UpdateItem"
					upd := []string{
						`"UpdateExpression":"SET v = :v","ExpressionAttributeValues":{":v":{"S":"v%d"}}`,
						`"UpdateExpression":"REMOVE w"`,
						`"UpdateExpression":"SET w = :w","ExpressionAttributeValues":{":w":{"N":"%d"}}`,
						`"UpdateExpression":"ADD r :r","ExpressionAttributeValues":{":r":{"N":"%d"}}`,
					}[rnd.Intn(4)]
					if strings.Contains(upd, "%d") {
						upd = fmt.Sprintf(upd, rnd.Intn(5))
					}
					body = `{"TableName":"base","Key":` + key + `,` + upd + `}`
				default:
					op = "DeleteItem"
					body = `{"TableName":"base","Key":` + key + `}`
				}
				if rnd.Intn(10) == 0 {
					faults.ConflictNext(1)
				}
				if rnd.Intn(15) == 0 {
					faults.UnknownNext(1)
				}
				if _, err := e.call(wctx, op, []byte(body)); err != nil {
					var pe *protocol.Error
					if errors.As(err, &pe) || wctx.Err() != nil {
						continue
					}
					t.Errorf("%s %s: %v", op, body, err)
					return
				}
				writes.Add(1)
			}
		}(int64(w))
	}
	time.Sleep(100 * time.Millisecond)
	rctx, cancelRunner := context.WithCancel(ctx)
	runnerDone := make(chan struct{})
	go func() {
		defer close(runnerDone)
		r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "w1", Concurrency: 4, Poll: 20 * time.Millisecond}
		_ = r.Run(rctx)
	}()
	stopRunner := func() { cancelRunner(); <-runnerDone }
	t.Cleanup(stopRunner)
	createMultiGSI(t, e)
	deadline := time.Now().Add(60 * time.Second)
	for {
		if g := gsiDesc(describe(t, e, "base"), "mkx"); g != nil && *g.IndexStatus == "ACTIVE" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("index mkx still CREATING after 60 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	stopWriters()
	stopRunner()
	e.db.SetFaults(nil)
	if writes.Load() < 50 {
		t.Errorf("only %d writes during the backfill", writes.Load())
	}
	tb := e.table(t, "base")
	checkIndexes(t, e.db, tb)
	ix := tb.Index("mkx")
	if ix == nil || !ix.IsMulti() {
		t.Fatalf("index mk: %+v", ix)
	}
	for _, it := range allItems(t, e.db, tb) {
		if it["pk"].S == "bad" && index.Conforms(ix, it) {
			t.Errorf("non-conforming item %v in the index", it["sk"])
		}
	}

	// Every entry of one index partition, through Query, against the items.
	want := 0
	for _, it := range allItems(t, e.db, tb) {
		if index.Conforms(ix, it) && it["g"].S == "G1" && it["w"].N == "1" {
			want++
		}
	}
	got := 0
	var esk map[string]types.AV
	for page := 0; ; page++ {
		in := &api.QueryInput{TableName: api.Ptr("base"), IndexName: api.Ptr("mkx"), Limit: api.Ptr(int32(7)),
			KeyConditionExpression:    api.Ptr("g = :g AND w = :w"),
			ExpressionAttributeValues: map[string]types.AV{":g": types.S("G1"), ":w": types.N("1")},
			ExclusiveStartKey:         esk}
		out, err := e.eng.Query(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		got += int(out.Count)
		if out.LastEvaluatedKey == nil {
			break
		}
		if len(out.LastEvaluatedKey) != 6 {
			t.Fatalf("LastEvaluatedKey %v", out.LastEvaluatedKey)
		}
		esk = out.LastEvaluatedKey
	}
	if got != want {
		t.Errorf("Query on mkx: %d items, want %d", got, want)
	}

	// The writes of the non-conforming items are now refused (DynamoDB
	// Local's messages, engine testdata/oracle_mgsi.json).
	rangeTotal := 1024 + types.ValueSize(types.N("1"))
	for body, msg := range map[string]string{
		`{"TableName":"base","Key":{"pk":{"S":"bad"},"sk":{"S":"type"}},"UpdateExpression":"SET x = :x","ExpressionAttributeValues":{":x":{"N":"1"}}}`:  types.MsgIndexKeyTypeMismatch,
		`{"TableName":"base","Key":{"pk":{"S":"bad"},"sk":{"S":"range"}},"UpdateExpression":"SET x = :x","ExpressionAttributeValues":{":x":{"N":"1"}}}`: fmt.Sprintf("Aggregate size for RANGE key attributes r, v of index mkx has exceeded limit 1024 bytes, with actual size %d bytes", rangeTotal),
	} {
		_, err := e.call(ctx, "UpdateItem", []byte(body))
		if got := msgOf(err); got != msg {
			t.Errorf("%s:\n got %q\nwant %q", body, got, msg)
		}
	}
}
