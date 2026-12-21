package index_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

const baseTable = `{"TableName":"base","BillingMode":"PAY_PER_REQUEST",
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"l","AttributeType":"N"}],
 "LocalSecondaryIndexes":[{"IndexName":"byl","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}]}`

func createGSI(t *testing.T, e *env, table, name string, withSort bool) *api.UpdateTableOutput {
	t.Helper()
	ks := []api.KeySchemaElement{{AttributeName: api.Ptr("g"), KeyType: api.Ptr(api.KeyType("HASH"))}}
	defs := []api.AttributeDefinition{{AttributeName: api.Ptr("g"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}}
	if withSort {
		ks = append(ks, api.KeySchemaElement{AttributeName: api.Ptr("r"), KeyType: api.Ptr(api.KeyType("RANGE"))})
		defs = append(defs, api.AttributeDefinition{AttributeName: api.Ptr("r"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))})
	}
	out, err := e.cat.UpdateTable(context.Background(), &api.UpdateTableInput{
		TableName:            api.Ptr(table),
		AttributeDefinitions: defs,
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{
			IndexName:  api.Ptr(name),
			KeySchema:  ks,
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("INCLUDE")), NonKeyAttributes: []string{"v"}},
		}}},
	})
	if err != nil {
		// catalog.UpdateTable has no idempotency marker: replayed after an
		// injected commit_unknown_result, it finds its own index and
		// answers "Index is being created" although the change was
		// applied (open issue). Accept that answer when the index exists.
		if _, msg := errInfo(err); msg == catalog.MsgIndexBeingCreated {
			d := describe(t, e, table)
			if g := gsiDesc(d, name); g != nil && *g.IndexStatus == "CREATING" {
				return &api.UpdateTableOutput{TableDescription: d}
			}
		}
		t.Fatal(err)
	}
	return out
}

func gsiDesc(d *api.TableDescription, name string) *api.GlobalSecondaryIndexDescription {
	for i := range d.GlobalSecondaryIndexes {
		if *d.GlobalSecondaryIndexes[i].IndexName == name {
			return &d.GlobalSecondaryIndexes[i]
		}
	}
	return nil
}

func describe(t *testing.T, e *env, table string) *api.TableDescription {
	t.Helper()
	out, err := e.cat.DescribeTable(context.Background(), &api.DescribeTableInput{TableName: api.Ptr(table)})
	if err != nil {
		t.Fatal(err)
	}
	return out.Table
}

func put(t *testing.T, e *env, item string) {
	t.Helper()
	if _, err := e.call(context.Background(), "PutItem", []byte(`{"TableName":"base","Item":`+item+`}`)); err != nil {
		t.Fatalf("put %s: %v", item, err)
	}
}

// TestCreateGSIBackfill creates a GSI on a filled table: CREATING with
// Backfilling false in the UpdateTable answer, Backfilling true once the
// job started, ACTIVE at the end with exactly the conforming items
// indexed (items lacking a key attribute, of the wrong type or with an
// oversized key are skipped).
func TestCreateGSIBackfill(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.mgr.Segments, e.mgr.StepItems = 4, 3
	e.createTable(t, []byte(baseTable))
	for i := range 40 {
		g := fmt.Sprintf(`{"S":"G%d"}`, i%5)
		switch i % 8 {
		case 5:
			g = `{"N":"1"}` // wrong type: an index key violation
		case 6:
			g = fmt.Sprintf(`{"S":"%0*d"}`, 2100, 0) // oversized
		case 7:
			g = ""
		}
		item := fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"},"v":{"S":"v%d"},"w":{"S":"w"},"r":{"N":"%d"}`, i%7, i, i, i)
		if g != "" {
			item += `,"g":` + g
		}
		put(t, e, item+"}")
	}
	out := createGSI(t, e, "base", "gix", true)
	g := gsiDesc(out.TableDescription, "gix")
	if g == nil || *g.IndexStatus != "CREATING" || g.Backfilling == nil || *g.Backfilling {
		t.Fatalf("UpdateTable answered %+v", g)
	}
	if _, err := index.Lookup(e.table(t, "base"), "gix"); err == nil || msgOf(err) != index.MsgBackfilling+"gix" {
		t.Fatalf("read of a CREATING index: %v", err)
	}

	// The first step of a task sets Backfilling and does nothing else.
	h, _ := e.reg.Lookup(index.KindBackfill)
	list, err := e.q.List(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("jobs %v %v", list, err)
	}
	task, err := e.q.Task(ctx, list[0].ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (jobs.Step, error) { return h.Step(ctx, tr, task) })
	if err != nil || st.Done || st.Cursor != nil {
		t.Fatalf("first step: %+v %v", st, err)
	}
	if g := gsiDesc(describe(t, e, "base"), "gix"); *g.IndexStatus != "CREATING" || g.Backfilling == nil || !*g.Backfilling {
		t.Fatalf("after the first step: %+v", g)
	}
	var steps atomic.Int64
	reg := jobs.NewRegistry()
	reg.Register(index.KindBackfill, jobs.Handler{
		Step: func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
			steps.Add(1)
			return h.Step(ctx, tr, task)
		},
		OnComplete: h.OnComplete,
	})
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "t"}
	for {
		n, err := r.RunOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	if steps.Load() < 8 {
		t.Errorf("%d steps: the backfill was not cut", steps.Load())
	}
	d := describe(t, e, "base")
	g = gsiDesc(d, "gix")
	if *g.IndexStatus != "ACTIVE" || g.Backfilling != nil {
		t.Fatalf("after the backfill: %+v", g)
	}
	tb := e.table(t, "base")
	checkIndexes(t, e.db, tb)
	ix, err := index.Lookup(tb, "gix")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(rawEntries(t, e.db, tb, ix)); n != 25 {
		t.Errorf("%d entries, want 25 (40 items, 15 violations or sparse)", n)
	}
	// INCLUDE v: an entry projects the keys and v.
	for _, it := range scanIndex(t, e.db, tb, ix) {
		if len(it) != 5 || it["v"].Kind != types.KindS || it["w"].Kind != 0 {
			t.Errorf("projected entry %v", it)
		}
	}
	// A violating item now refuses any write until fixed, like DynamoDB.
	_, err = e.call(ctx, "UpdateItem", []byte(`{"TableName":"base","Key":{"pk":{"S":"p5"},"sk":{"S":"s5"}},"UpdateExpression":"SET w = :w","ExpressionAttributeValues":{":w":{"S":"x"}}}`))
	if _, msg := errInfo(err); msg != types.MsgIndexKeyTypeMismatch {
		t.Errorf("update of a violating item: %v", err)
	}
}

// TestBackfillUnderConcurrentWrites creates a GSI while writers keep
// putting, updating (index key changed, added, removed) and deleting
// items, with injected conflicts and commit_unknown_result, and then
// compares the index with a full scan of the table, both ways.
func TestBackfillUnderConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.mgr.Segments, e.mgr.StepItems = 8, 4
	e.createTable(t, []byte(baseTable))
	const keysN = 150
	for i := range keysN {
		put(t, e, fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"},"g":{"S":"G%d"},"r":{"N":"%d"},"v":{"S":"x"},"l":{"N":"%d"}}`, i%13, i, i%9, i, i))
	}
	faults := &fdbx.Faults{}
	e.db.SetFaults(faults)

	wctx, cancelWriters := context.WithCancel(ctx)
	var wg sync.WaitGroup
	stopWriters := func() { cancelWriters(); wg.Wait() }
	t.Cleanup(stopWriters) // before fdbtest's cleanup, also after a t.Fatal
	var writes, rejected atomic.Int64
	for w := range 4 {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(seed))
			for wctx.Err() == nil {
				i := rnd.Intn(keysN + 50)
				key := fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"}}`, i%13, i)
				var op, body string
				switch rnd.Intn(5) {
				case 0, 1:
					op = "PutItem"
					item := fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%d"},"v":{"S":"%d"}`, i%13, i, rnd.Intn(100))
					if rnd.Intn(4) > 0 {
						item += fmt.Sprintf(`,"g":{"S":"G%d"}`, rnd.Intn(9))
					}
					if rnd.Intn(4) > 0 {
						item += fmt.Sprintf(`,"r":{"N":"%d"}`, rnd.Intn(1000))
					}
					body = `{"TableName":"base","Item":` + item + `}}`
				case 2, 3:
					op = "UpdateItem"
					upd := []string{
						`"UpdateExpression":"SET g = :g","ExpressionAttributeValues":{":g":{"S":"G%d"}}`,
						`"UpdateExpression":"REMOVE g"`,
						`"UpdateExpression":"SET r = :r, v = :g","ExpressionAttributeValues":{":r":{"N":"%d"},":g":{"S":"x"}}`,
						`"UpdateExpression":"SET g = :g REMOVE r","ExpressionAttributeValues":{":g":{"S":"G%d"}}`,
						`"UpdateExpression":"ADD r :r","ExpressionAttributeValues":{":r":{"N":"%d"}}`,
					}[rnd.Intn(5)]
					if c := countVerbs(upd); c > 0 {
						upd = fmt.Sprintf(upd, rnd.Intn(9))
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
						if wctx.Err() == nil {
							t.Logf("rejected %s %s: %v", op, body, err)
						}
						rejected.Add(1)
						continue
					}
					t.Errorf("%s %s: %v", op, body, err)
					return
				}
				writes.Add(1)
			}
		}(int64(w))
	}

	time.Sleep(200 * time.Millisecond)
	rctx, cancelRunner := context.WithCancel(ctx)
	runnerDone := make(chan struct{})
	go func() {
		defer close(runnerDone)
		r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "w1", Concurrency: 4, Poll: 20 * time.Millisecond}
		_ = r.Run(rctx)
	}()
	stopRunner := func() { cancelRunner(); <-runnerDone }
	t.Cleanup(stopRunner)
	// Two backfills in a row (one online index change at a time): a GSI
	// with a sort key, then one without.
	for _, gi := range []struct {
		name string
		sort bool
	}{{"gix", true}, {"gix2", false}} {
		createGSI(t, e, "base", gi.name, gi.sort)
		deadline := time.Now().Add(60 * time.Second)
		for {
			if g := gsiDesc(describe(t, e, "base"), gi.name); g != nil && *g.IndexStatus == "ACTIVE" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("index %s still CREATING after 60 s", gi.name)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	// Keep writing a little on the ACTIVE index.
	time.Sleep(200 * time.Millisecond)
	stopWriters()
	stopRunner()
	e.db.SetFaults(nil)
	t.Logf("%d writes, %d rejected", writes.Load(), rejected.Load())
	if writes.Load() < 100 {
		t.Errorf("only %d writes during the backfill", writes.Load())
	}
	checkIndexes(t, e.db, e.table(t, "base"))
}

func countVerbs(s string) int {
	n := 0
	for i := 0; i+1 < len(s); i++ {
		if s[i] == '%' && s[i+1] == 'd' {
			n++
		}
	}
	return n
}

// TestDeleteGSI deletes a GSI: DELETING in the UpdateTable answer, no
// entry written meanwhile, reads refused, then gone from the descriptor
// with its key space empty.
func TestDeleteGSI(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.createTable(t, []byte(`{"TableName":"base","BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5},
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
 "GlobalSecondaryIndexes":[{"IndexName":"gix","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"},"ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5}}]}`))
	for i := range 10 {
		put(t, e, fmt.Sprintf(`{"pk":{"S":"p"},"sk":{"S":"s%d"},"g":{"S":"G"}}`, i))
	}
	before := e.table(t, "base")
	ix := before.Index("gix")
	if n := len(rawEntries(t, e.db, before, ix)); n != 10 {
		t.Fatalf("%d entries before", n)
	}

	// Throughput update of the GSI.
	out, err := e.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: api.Ptr("base"),
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Update: &api.UpdateGlobalSecondaryIndexAction{
			IndexName: api.Ptr("gix"), ProvisionedThroughput: &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(int64(7)), WriteCapacityUnits: api.Ptr(int64(8))}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if pt := gsiDesc(out.TableDescription, "gix").ProvisionedThroughput; *pt.ReadCapacityUnits != 7 || *pt.WriteCapacityUnits != 8 {
		t.Errorf("throughput %+v", pt)
	}

	out, err = e.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: api.Ptr("base"),
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Delete: &api.DeleteGlobalSecondaryIndexAction{IndexName: api.Ptr("gix")}}}})
	if err != nil {
		t.Fatal(err)
	}
	if g := gsiDesc(out.TableDescription, "gix"); g == nil || *g.IndexStatus != "DELETING" {
		t.Fatalf("UpdateTable answered %+v", g)
	}
	tb := e.table(t, "base")
	if _, err := index.Lookup(tb, "gix"); err == nil || msgOf(err) != index.MsgNoSuchIndex+"gix" {
		t.Errorf("read of a DELETING index: %v", err)
	}
	put(t, e, `{"pk":{"S":"p"},"sk":{"S":"new"},"g":{"S":""}}`) // not validated against a DELETING index
	put(t, e, `{"pk":{"S":"p"},"sk":{"S":"new2"},"g":{"S":"G"}}`)
	if n := len(rawEntries(t, e.db, tb, ix)); n != 0 {
		t.Errorf("%d entries in a DELETING index", n)
	}
	// A second online change waits for the deletion.
	_, err = e.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: api.Ptr("base"),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("h"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{IndexName: api.Ptr("hix"),
			KeySchema:             []api.KeySchemaElement{{AttributeName: api.Ptr("h"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			Projection:            &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("ALL"))},
			ProvisionedThroughput: &api.ProvisionedThroughput{ReadCapacityUnits: api.Ptr(int64(1)), WriteCapacityUnits: api.Ptr(int64(1))}}}}})
	if _, msg := errInfo(err); msg != catalog.MsgGSIOneOnline {
		t.Errorf("create during DELETING: %v", err)
	}
	e.runJobs(t)
	d := describe(t, e, "base")
	if len(d.GlobalSecondaryIndexes) != 0 {
		t.Errorf("after the drop: %+v", d.GlobalSecondaryIndexes)
	}
	if n := len(rawEntries(t, e.db, tb, ix)); n != 0 {
		t.Errorf("%d entries after the drop", n)
	}
}

// TestSparseAndKeyChanges follows the entries of an LSI and two GSIs
// through puts, updates that add, change and remove index keys, and
// deletes, with an injected commit_unknown_result on idempotent puts.
func TestSparseAndKeyChanges(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.createTable(t, []byte(`{"TableName":"base","BillingMode":"PAY_PER_REQUEST",
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"l","AttributeType":"N"},{"AttributeName":"g","AttributeType":"S"},{"AttributeName":"r","AttributeType":"B"}],
 "LocalSecondaryIndexes":[{"IndexName":"byl","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],
 "GlobalSecondaryIndexes":[{"IndexName":"byg","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}},
  {"IndexName":"bygr","KeySchema":[{"AttributeName":"g","KeyType":"HASH"},{"AttributeName":"r","KeyType":"RANGE"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["v"]}}]}`))
	tb := e.table(t, "base")
	count := func(name string) int { return len(rawEntries(t, e.db, tb, tb.Index(name))) }
	expect := func(step string, byl, byg, bygr int) {
		t.Helper()
		checkIndexes(t, e.db, tb)
		if a, b, c := count("byl"), count("byg"), count("bygr"); a != byl || b != byg || c != bygr {
			t.Errorf("%s: entries byl %d byg %d bygr %d, want %d %d %d", step, a, b, c, byl, byg, bygr)
		}
	}
	do := func(op, body string) {
		t.Helper()
		if _, err := e.call(ctx, op, []byte(body)); err != nil {
			t.Fatalf("%s %s: %v", op, body, err)
		}
	}
	key := `"Key":{"pk":{"S":"a"},"sk":{"S":"1"}}`
	do("PutItem", `{"TableName":"base","Item":{"pk":{"S":"a"},"sk":{"S":"1"},"v":{"S":"x"}}}`)
	expect("no index attribute", 0, 0, 0)
	do("UpdateItem", `{"TableName":"base",`+key+`,"UpdateExpression":"SET g = :g","ExpressionAttributeValues":{":g":{"S":"G1"}}}`)
	expect("g added", 0, 1, 0)
	do("UpdateItem", `{"TableName":"base",`+key+`,"UpdateExpression":"SET r = :r, l = :l","ExpressionAttributeValues":{":r":{"B":"AA=="},":l":{"N":"3"}}}`)
	expect("r and l added", 1, 1, 1)
	do("UpdateItem", `{"TableName":"base",`+key+`,"UpdateExpression":"SET g = :g, l = :l","ExpressionAttributeValues":{":g":{"S":"G2"},":l":{"N":"4"}}}`)
	expect("g and l changed", 1, 1, 1)
	do("UpdateItem", `{"TableName":"base",`+key+`,"UpdateExpression":"REMOVE r"}`)
	expect("r removed", 1, 1, 0)
	do("PutItem", `{"TableName":"base","Item":{"pk":{"S":"a"},"sk":{"S":"2"},"g":{"S":"G2"},"r":{"B":"AQ=="},"l":{"N":"1"}}}`)
	expect("second item", 2, 2, 1)
	do("UpdateItem", `{"TableName":"base","Key":{"pk":{"S":"a"},"sk":{"S":"2"}},"UpdateExpression":"ADD l :l","ExpressionAttributeValues":{":l":{"N":"5"}}}`)
	expect("ADD on the LSI key", 2, 2, 1)
	e.db.SetFaults(&fdbx.Faults{})
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.UnknownNext(1) // idempotent put replayed after commit_unknown_result
	do("PutItem", `{"TableName":"base","Item":{"pk":{"S":"a"},"sk":{"S":"2"},"g":{"S":"G3"},"r":{"B":"AQ=="}}}`)
	f.UnknownNext(1) // conditional update: marker
	do("UpdateItem", `{"TableName":"base","Key":{"pk":{"S":"a"},"sk":{"S":"2"}},"UpdateExpression":"SET g = :g","ConditionExpression":"g = :o","ExpressionAttributeValues":{":g":{"S":"G4"},":o":{"S":"G3"}}}`)
	e.db.SetFaults(nil)
	expect("replayed writes", 1, 2, 1)
	do("DeleteItem", `{"TableName":"base",`+key+`}`)
	expect("first deleted", 0, 1, 1)
	do("DeleteItem", `{"TableName":"base","Key":{"pk":{"S":"a"},"sk":{"S":"2"}}}`)
	expect("all deleted", 0, 0, 0)
}

func msgOf(err error) string {
	_, m := errInfo(err)
	return m
}
