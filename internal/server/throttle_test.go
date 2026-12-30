package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// throttlePod is one API server with throttling on, over db.
type throttlePod struct {
	client *dynamodb.Client
	srv    *server.Server
	url    string
}

func newThrottlePod(t *testing.T, db *fdbx.DB, cfg throttle.Config) *throttlePod {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cfg.Context = ctx
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Throttle: &cfg}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	// Before fdbtest's cleanup (LIFO): stop the heartbeat, which removes
	// the pod's key, then the HTTP server.
	t.Cleanup(func() { hs.Close(); cancel(); srv.Throttler().Wait() })
	return &throttlePod{client: newClient(hs.URL, "x", "x"), srv: srv, url: hs.URL}
}

func provisionedTable(t *testing.T, c *dynamodb.Client, name string, r, w int64, gsi *ddb.ProvisionedThroughput) {
	t.Helper()
	in := &dynamodb.CreateTableInput{
		TableName:             aws.String(name),
		AttributeDefinitions:  []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
		KeySchema:             []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		BillingMode:           ddb.BillingModeProvisioned,
		ProvisionedThroughput: &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(r), WriteCapacityUnits: aws.Int64(w)},
	}
	if gsi != nil {
		in.AttributeDefinitions = append(in.AttributeDefinitions, ddb.AttributeDefinition{AttributeName: aws.String("gk"), AttributeType: ddb.ScalarAttributeTypeS})
		in.GlobalSecondaryIndexes = []ddb.GlobalSecondaryIndex{{
			IndexName:             aws.String("gsi"),
			KeySchema:             []ddb.KeySchemaElement{{AttributeName: aws.String("gk"), KeyType: ddb.KeyTypeHash}},
			Projection:            &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll},
			ProvisionedThroughput: gsi,
		}}
	}
	if _, err := c.CreateTable(context.Background(), in); err != nil {
		t.Fatal(err)
	}
}

// item is a 1 KB item (1 write unit): pk, a padding string, gk if set.
func item(pk, gk string) map[string]ddb.AttributeValue {
	it := map[string]ddb.AttributeValue{"pk": s(pk), "pad": s(strings.Repeat("x", 900))}
	if gk != "" {
		it["gk"] = s(gk)
	}
	return it
}

// putUntilThrottled writes 1 KB items until one is throttled and returns
// how many succeeded and the error.
func putUntilThrottled(t *testing.T, c *dynamodb.Client, table, gk string, max int) (int, error) {
	t.Helper()
	for i := 0; i < max; i++ {
		_, err := c.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String(table), Item: item(fmt.Sprintf("k%d", i), gk)})
		if err != nil {
			return i, err
		}
	}
	return max, nil
}

func TestThrottleProvisionedHTTP(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	p := newThrottlePod(t, db, throttle.Config{BurstSeconds: 2})
	c := p.client
	provisionedTable(t, c, "tbl", 5, 5, nil)

	// A new bucket holds 1 s of capacity (5 units): 5 writes, then
	// ProvisionedThroughputExceededException.
	n, err := putUntilThrottled(t, c, "tbl", "", 50)
	if n < 5 || n > 6 {
		t.Fatalf("%d writes before throttling, want 5", n)
	}
	var pe *ddb.ProvisionedThroughputExceededException
	if !errors.As(err, &pe) {
		t.Fatalf("got %v, want ProvisionedThroughputExceededException", err)
	}
	if aws.ToString(pe.Message) != throttle.MsgTable {
		t.Fatalf("message %q", aws.ToString(pe.Message))
	}
	if len(pe.ThrottlingReasons) != 1 || aws.ToString(pe.ThrottlingReasons[0].Reason) != "TableWriteProvisionedThroughputExceeded" ||
		aws.ToString(pe.ThrottlingReasons[0].Resource) != "arn:aws:dynamodb:us-east-1:123456789012:table/tbl" {
		t.Fatalf("reasons %+v", pe.ThrottlingReasons)
	}
	// Reads are not affected.
	if _, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("tbl"), Key: map[string]ddb.AttributeValue{"pk": s("k0")}}); err != nil {
		t.Fatal(err)
	}

	// After the burst window of unused capacity (2 s × 5): 10 writes.
	time.Sleep(2100 * time.Millisecond)
	n, err = putUntilThrottled(t, c, "tbl", "", 50)
	if n < 10 || n > 12 || err == nil {
		t.Fatalf("%d writes after 2 s idle (%v), want 10", n, err)
	}

	// UpdateTable lifts it at once (the pod that served it reloads the
	// limits).
	if _, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("tbl"),
		ProvisionedThroughput: &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(1000)}}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if n, err := putUntilThrottled(t, c, "tbl", "", 50); n != 50 {
		t.Fatalf("throttled after UpdateTable to 1000 WCU after %d writes: %v", n, err)
	}
}

func TestThrottleGSIHTTP(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	p := newThrottlePod(t, db, throttle.Config{BurstSeconds: 2})
	c := p.client
	provisionedTable(t, c, "tbl", 1000, 1000, &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)})

	// The table has 1000 WCU but its GSI 1: writes to the table are
	// refused once the GSI's bucket is empty.
	n, err := putUntilThrottled(t, c, "tbl", "a", 50)
	var pe *ddb.ProvisionedThroughputExceededException
	if n > 2 || !errors.As(err, &pe) {
		t.Fatalf("%d writes, %v", n, err)
	}
	if aws.ToString(pe.Message) != throttle.MsgIndexWrite || len(pe.ThrottlingReasons) != 1 ||
		aws.ToString(pe.ThrottlingReasons[0].Reason) != "IndexWriteProvisionedThroughputExceeded" ||
		aws.ToString(pe.ThrottlingReasons[0].Resource) != "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/index/gsi" {
		t.Fatalf("got %q %+v", aws.ToString(pe.Message), pe.ThrottlingReasons)
	}
	// Reading the GSI uses its own 1 RCU: a few queries, then throttled.
	var qerr error
	for i := 0; i < 20 && qerr == nil; i++ {
		_, qerr = c.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("tbl"), IndexName: aws.String("gsi"),
			KeyConditionExpression: aws.String("gk = :v"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":v": s("a")}})
	}
	if !errors.As(qerr, &pe) || aws.ToString(pe.Message) != throttle.MsgIndexRead {
		t.Fatalf("query of the GSI: %v", qerr)
	}
	// The table itself is still readable.
	if _, err := c.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("tbl"),
		KeyConditionExpression: aws.String("pk = :v"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":v": s("k0")}}); err != nil {
		t.Fatal(err)
	}
	// UpdateTable of the GSI's throughput unblocks the writes.
	if _, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("tbl"),
		GlobalSecondaryIndexUpdates: []ddb.GlobalSecondaryIndexUpdate{{Update: &ddb.UpdateGlobalSecondaryIndexAction{
			IndexName: aws.String("gsi"), ProvisionedThroughput: &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1000)}}}}}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if n, err := putUntilThrottled(t, c, "tbl", "a", 20); n != 20 {
		t.Fatalf("throttled after the GSI update after %d writes: %v", n, err)
	}
}

func TestThrottleBatchUnprocessed(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	p := newThrottlePod(t, db, throttle.Config{BurstSeconds: 2})
	c := p.client
	provisionedTable(t, c, "tbl", 5, 5, nil)
	provisionedTable(t, c, "big", 1000, 1000, nil)

	batch := func(tables ...string) (*dynamodb.BatchWriteItemOutput, error) {
		in := &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddb.WriteRequest{}}
		for i := 0; i < 25/len(tables); i++ {
			for _, tb := range tables {
				in.RequestItems[tb] = append(in.RequestItems[tb], ddb.WriteRequest{PutRequest: &ddb.PutRequest{Item: item(fmt.Sprintf("b%d", i), "")}})
			}
		}
		return c.BatchWriteItem(ctx, in)
	}
	// 25 one-unit writes on a bucket of 5: 5 written, 20 unprocessed.
	out, err := batch("tbl")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(out.UnprocessedItems["tbl"]); got != 20 {
		t.Fatalf("%d unprocessed, want 20", got)
	}
	// Nothing left: the whole request is refused (the refill between two
	// requests, 5 units/s, may first let one more write through).
	var pe *ddb.ProvisionedThroughputExceededException
	for i := 0; ; i++ {
		out, err := batch("tbl")
		if errors.As(err, &pe) {
			break
		}
		if err != nil || i == 3 || len(out.UnprocessedItems["tbl"]) < 24 {
			t.Fatalf("batch on an empty bucket: %v, %d unprocessed", err, len(out.UnprocessedItems["tbl"]))
		}
	}
	// Two tables, one throttled: its requests come back unprocessed, the
	// other table's are written.
	out, err = batch("tbl", "big")
	if err != nil {
		t.Fatal(err)
	}
	if len(out.UnprocessedItems["tbl"]) < 11 || len(out.UnprocessedItems["big"]) != 0 {
		t.Fatalf("unprocessed %d %d, want 12 (or 11) and 0", len(out.UnprocessedItems["tbl"]), len(out.UnprocessedItems["big"]))
	}

	// BatchGetItem: 0.5 unit per eventually consistent key, 5 units: 10
	// keys read, the others unprocessed.
	keys := make([]map[string]ddb.AttributeValue, 100)
	for i := range keys {
		keys[i] = map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("b%d", i))}
	}
	got, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddb.KeysAndAttributes{"tbl": {Keys: keys}}})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(got.UnprocessedKeys["tbl"].Keys); n != 90 {
		t.Fatalf("%d unprocessed keys, want 90", n)
	}
}

func TestThrottleTransactHTTP(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	p := newThrottlePod(t, db, throttle.Config{BurstSeconds: 2})
	c := p.client
	provisionedTable(t, c, "aaa", 5, 5, nil)
	provisionedTable(t, c, "bbb", 5, 1, nil)
	if _, err := putUntilThrottled(t, c, "bbb", "", 10); err == nil {
		t.Fatal("bbb not throttled")
	}
	_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddb.TransactWriteItem{
		{Put: &ddb.Put{TableName: aws.String("aaa"), Item: item("t1", "")}},
		{Put: &ddb.Put{TableName: aws.String("bbb"), Item: item("t2", "")}},
	}})
	var tc *ddb.TransactionCanceledException
	if !errors.As(err, &tc) || len(tc.CancellationReasons) != 2 ||
		aws.ToString(tc.CancellationReasons[0].Code) != "None" || aws.ToString(tc.CancellationReasons[1].Code) != "ProvisionedThroughputExceeded" {
		t.Fatalf("got %v", err)
	}
}

// Two API pods on the same cell share a table: each gets half of it once
// their heartbeats see each other, and together they admit about the
// provisioned rate.
func TestThrottleTwoPods(t *testing.T) {
	db := fdbtest.Open(t)
	cfg := throttle.Config{BurstSeconds: 1, Heartbeat: 100 * time.Millisecond}
	cfg.PodID = "a"
	a := newThrottlePod(t, db, cfg)
	cfg.PodID = "b"
	b := newThrottlePod(t, db, cfg)
	provisionedTable(t, a.client, "tbl", 5, 40, nil)
	for _, p := range []*throttlePod{a, b} { // load the table's limits
		_, _ = p.client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String("tbl"), Item: item("warm", "")})
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		ra := a.srv.Throttler().Rate("tbl", "", capacity.Write)
		rb := b.srv.Throttler().Rate("tbl", "", capacity.Write)
		if a.srv.Throttler().Pods() == 2 && b.srv.Throttler().Pods() == 2 && math.Abs(ra-20) < 1 && math.Abs(rb-20) < 1 && ra+rb <= 40+1e-6 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pods %d %d, rates %v %v, want 2 pods at 20 WCU", a.srv.Throttler().Pods(), b.srv.Throttler().Pods(), ra, rb)
		}
		time.Sleep(50 * time.Millisecond)
	}
	r := hammer(t, []*throttlePod{a, b}, []int{4, 4}, "tbl", 3*time.Second)
	// 40 WCU × 3 s plus at most 1 s of burst per pod.
	if r.units < 0.8*120 || r.units > 120+2*20+10 {
		t.Fatalf("admitted %.0f units in 3 s, want about 120", r.units)
	}
}

type hammerResult struct {
	units          float64
	ok, throttled  int64
	perPod         []float64
	elapsedSeconds float64
}

// hammer writes 1 KB items from clients[i] goroutines on pod i for d and
// sums the units the server reports (ReturnConsumedCapacity TOTAL). A
// throttled client waits 5 ms, like an SDK backing off (retries off).
func hammer(t *testing.T, pods []*throttlePod, clients []int, table string, d time.Duration) hammerResult {
	t.Helper()
	var (
		mu  sync.Mutex
		res = hammerResult{perPod: make([]float64, len(pods))}
		ok  atomic.Int64
		thr atomic.Int64
		wg  sync.WaitGroup
		seq atomic.Int64
	)
	start := time.Now()
	stop := start.Add(d)
	for i, p := range pods {
		for range clients[i] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(stop) {
					out, err := p.client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String(table),
						Item: item(fmt.Sprintf("h%d", seq.Add(1)), ""), ReturnConsumedCapacity: ddb.ReturnConsumedCapacityTotal})
					if err != nil {
						var pe *ddb.ProvisionedThroughputExceededException
						if !errors.As(err, &pe) {
							t.Errorf("put: %v", err)
							return
						}
						thr.Add(1)
						time.Sleep(5 * time.Millisecond)
						continue
					}
					ok.Add(1)
					mu.Lock()
					u := aws.ToFloat64(out.ConsumedCapacity.CapacityUnits)
					res.units += u
					res.perPod[i] += u
					mu.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	res.ok, res.throttled = ok.Load(), thr.Load()
	res.elapsedSeconds = time.Since(start).Seconds()
	return res
}

// TestThrottlePrecision measures admitted / provisioned throughput over 30
// s with 2 pods (THROTTLE_PRECISION=1; THROTTLE_SECONDS, THROTTLE_WCU
// override 30 and 200), after 3 s of unmeasured warm-up (the buckets start
// with 1 s of their share, the allocation settles); the whole window is
// logged too. Default burst (300 s) and heartbeat (1 s).
func TestThrottlePrecision(t *testing.T) {
	if os.Getenv("THROTTLE_PRECISION") == "" {
		t.Skip("set THROTTLE_PRECISION=1 (30 s per scenario)")
	}
	secs, wcu := 30, int64(200)
	fmt.Sscan(os.Getenv("THROTTLE_SECONDS"), &secs)
	fmt.Sscan(os.Getenv("THROTTLE_WCU"), &wcu)
	db := fdbtest.Open(t)
	a := newThrottlePod(t, db, throttle.Config{PodID: "a"})
	b := newThrottlePod(t, db, throttle.Config{PodID: "b"})
	for _, sc := range []struct {
		name    string
		clients []int
	}{{"balanced-8-8", []int{8, 8}}, {"skewed-14-2", []int{14, 2}}, {"one-pod-16-0", []int{16, 0}}} {
		table := "p_" + strings.ReplaceAll(sc.name, "-", "_")
		provisionedTable(t, a.client, table, 5, wcu, nil)
		time.Sleep(2500 * time.Millisecond) // both pods see each other
		// Sample the sum of the two pods' refill rates (shares × WCU),
		// after the warm-up.
		done := make(chan struct{})
		var rates []float64
		go func() {
			defer close(done)
			time.Sleep(3 * time.Second)
			for end := time.Now().Add(time.Duration(secs) * time.Second); time.Now().Before(end); time.Sleep(250 * time.Millisecond) {
				rates = append(rates, a.srv.Throttler().Rate(table, "", capacity.Write)+b.srv.Throttler().Rate(table, "", capacity.Write))
			}
		}()
		warm := hammer(t, []*throttlePod{a, b}, sc.clients, table, 3*time.Second) // not measured
		r := hammer(t, []*throttlePod{a, b}, sc.clients, table, time.Duration(secs)*time.Second)
		<-done
		whole := (warm.units + r.units) / (float64(wcu) * (warm.elapsedSeconds + r.elapsedSeconds))
		t.Logf("%s: whole window with the 3 s warm-up (initial 1 s of capacity per pod included): precision %.3f", sc.name, whole)
		sum, lo, hi := 0.0, 1e18, 0.0
		for _, v := range rates {
			sum, lo, hi = sum+v, min(lo, v), max(hi, v)
		}
		want := float64(wcu) * r.elapsedSeconds
		t.Logf("%s: %d WCU, %.1f s, admitted %.0f units (%.0f / %.0f per pod), precision %.3f, %d ok, %d throttled; sum of pod rates mean %.1f min %.1f max %.1f",
			sc.name, wcu, r.elapsedSeconds, r.units, r.perPod[0], r.perPod[1], r.units/want, r.ok, r.throttled, sum/float64(len(rates)), lo, hi)
	}
}

func TestThrottleOnDemandHTTP(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	p := newThrottlePod(t, db, throttle.Config{BurstSeconds: 2})
	c := p.client
	if _, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("odm"),
		AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
		KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		BillingMode:          ddb.BillingModePayPerRequest,
		OnDemandThroughput:   &ddb.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(-1), MaxWriteRequestUnits: aws.Int64(3)},
	}); err != nil {
		t.Fatal(err)
	}
	n, err := putUntilThrottled(t, c, "odm", "", 50)
	var te *ddb.ThrottlingException
	if n < 3 || n > 4 || !errors.As(err, &te) {
		t.Fatalf("%d writes, %v; want 3 then ThrottlingException", n, err)
	}
	if aws.ToString(te.Message) != throttle.MsgMaxOnDemand || len(te.ThrottlingReasons) != 1 ||
		aws.ToString(te.ThrottlingReasons[0].Reason) != "TableWriteMaxOnDemandThroughputExceeded" ||
		aws.ToString(te.ThrottlingReasons[0].Resource) != "arn:aws:dynamodb:us-east-1:123456789012:table/odm" {
		t.Fatalf("got %q %+v", aws.ToString(te.Message), te.ThrottlingReasons)
	}
	// MaxReadRequestUnits -1: reads are only bound by the account quota.
	for i := 0; i < 20; i++ {
		if _, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("odm"), Key: map[string]ddb.AttributeValue{"pk": s("k0")}}); err != nil {
			t.Fatal(err)
		}
	}
	// Raising the maximum (-1: none) unblocks the writes.
	if _, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("odm"),
		OnDemandThroughput: &ddb.OnDemandThroughput{MaxWriteRequestUnits: aws.Int64(-1)}}); err != nil {
		t.Fatal(err)
	}
	if n, err := putUntilThrottled(t, c, "odm", "", 30); n != 30 {
		t.Fatalf("throttled after removing the maximum, after %d writes: %v", n, err)
	}
}
