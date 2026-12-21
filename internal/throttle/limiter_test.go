package throttle

import (
	"context"
	"encoding/json"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type fixture struct {
	db  *fdbx.DB
	cat *catalog.Catalog
	clk *clock
}

func newFixture(t *testing.T) *fixture {
	db := fdbtest.Open(t)
	cat, err := catalog.New(context.Background(), db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{db: db, cat: cat, clk: &clock{t: time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)}}
}

func (f *fixture) limiter(cfg Config) *Limiter {
	cfg.Now = f.clk.now
	if cfg.BurstSeconds == 0 {
		cfg.BurstSeconds = 10
	}
	return New(f.cat, cfg)
}

func str(s string) *string { return &s }

func attr(name string) api.AttributeDefinition {
	return api.AttributeDefinition{AttributeName: str(name), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}
}

func hash(name string) []api.KeySchemaElement {
	return []api.KeySchemaElement{{AttributeName: str(name), KeyType: api.Ptr(api.KeyType("HASH"))}}
}

func pt(r, w int64) *api.ProvisionedThroughput {
	return &api.ProvisionedThroughput{ReadCapacityUnits: &r, WriteCapacityUnits: &w}
}

// provisioned creates a table of r/w units, with a GSI "gsi" on "gk" of gr/gw
// units when gr > 0.
func (f *fixture) provisioned(t *testing.T, name string, r, w, gr, gw int64) {
	in := &api.CreateTableInput{
		TableName:             str(name),
		AttributeDefinitions:  []api.AttributeDefinition{attr("pk")},
		KeySchema:             hash("pk"),
		BillingMode:           api.Ptr(api.BillingModeProvisioned),
		ProvisionedThroughput: pt(r, w),
	}
	if gr > 0 {
		in.AttributeDefinitions = append(in.AttributeDefinitions, attr("gk"))
		in.GlobalSecondaryIndexes = []api.GlobalSecondaryIndex{{
			IndexName: str("gsi"), KeySchema: hash("gk"),
			Projection:            &api.Projection{ProjectionType: api.Ptr(api.ProjectionTypeAll)},
			ProvisionedThroughput: pt(gr, gw),
		}}
	}
	if _, err := f.cat.CreateTable(context.Background(), in); err != nil {
		t.Fatal(err)
	}
}

func usage(kind capacity.Kind, table string, units float64, gsi map[string]float64) []capacity.Usage {
	c := capacity.Consumed{TableName: table, Table: units}
	for k, v := range gsi {
		c.AddGSI(k, v)
	}
	return []capacity.Usage{{Kind: kind, Consumed: c}}
}

// wantThrottled checks a refusal: error name, message and reasons.
func wantThrottled(t *testing.T, err error, name, msg, reason, resource string) {
	t.Helper()
	pe, ok := protocol.AsError(err)
	if !ok {
		t.Fatalf("got %v, want %s", err, name)
	}
	if pe.Name() != name || pe.Message != msg {
		t.Fatalf("got %s %q, want %s %q", pe.Name(), pe.Message, name, msg)
	}
	key := "ThrottlingReasons"
	if name == "ThrottlingException" {
		key = "throttlingReasons"
	}
	got, _ := json.Marshal(pe.Extra[key])
	want, _ := json.Marshal([]Reason{{reason, resource}})
	if string(got) != string(want) {
		t.Fatalf("%s: got %s, want %s", key, got, want)
	}
}

const arn = "arn:aws:dynamodb:us-east-1:123456789012:table/"

func TestProvisionedBurstAndDebt(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 5, 5, 0, 0)
	l := f.limiter(Config{})
	// A new bucket holds 1 s of capacity: 5 units.
	tk, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
	if err != nil || tk == nil {
		t.Fatalf("first write: %v %v", tk, err)
	}
	l.Settle(tk, usage(capacity.Write, "tbl", 20, nil)) // 5 - 20 = -15: debt
	_, err = l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
	wantThrottled(t, err, "ProvisionedThroughputExceededException", MsgTable, "TableWriteProvisionedThroughputExceeded", arn+"tbl")
	// Reads have their own bucket.
	if _, err := l.Admit(ctx, "GetItem", []string{"tbl"}, "", nil); err != nil {
		t.Fatal(err)
	}
	f.clk.add(3 * time.Second) // -15 + 15 = 0: still refused
	if _, err := l.Admit(ctx, "UpdateItem", []string{"tbl"}, "", nil); err == nil {
		t.Fatal("admitted at level 0")
	}
	f.clk.add(300 * time.Millisecond)
	if _, err := l.Admit(ctx, "DeleteItem", []string{"tbl"}, "", nil); err != nil {
		t.Fatalf("refused after paying the debt: %v", err)
	}
	// Unused capacity accumulates up to BurstSeconds (10 s here).
	f.clk.add(time.Hour)
	st := l.state(ctx, "tbl")
	if got := st.res["t/w"].b.Level(f.clk.now()); got != 50 {
		t.Fatalf("burst level %v, want 50", got)
	}
	// Control plane and unknown tables are not throttled.
	if tk, err := l.Admit(ctx, "DescribeTable", []string{"tbl"}, "", nil); tk != nil || err != nil {
		t.Fatal("DescribeTable throttled")
	}
	if tk, err := l.Admit(ctx, "PutItem", []string{"nope"}, "", nil); tk != nil || err != nil {
		t.Fatal("missing table throttled")
	}
}

func TestUpdateTableUnblocks(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 5, 5, 0, 0)
	l := f.limiter(Config{})
	tk, _ := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
	l.Settle(tk, usage(capacity.Write, "tbl", 105, nil)) // level -100
	if _, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil); err == nil {
		t.Fatal("not throttled")
	}
	if _, err := f.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: str("tbl"), ProvisionedThroughput: pt(5, 1000)}); err != nil {
		t.Fatal(err)
	}
	l.Refresh(ctx, "tbl")
	f.clk.add(110 * time.Millisecond) // 100 units of debt at 1000/s
	if _, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil); err != nil {
		t.Fatalf("still throttled after UpdateTable: %v", err)
	}
	// Switching to on-demand lifts the provisioned limit.
	tk, _ = l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
	l.Settle(tk, usage(capacity.Write, "tbl", 1e4, nil))
	if _, err := f.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: str("tbl"), BillingMode: api.Ptr(api.BillingModePayPerRequest)}); err != nil {
		t.Fatal(err)
	}
	l.Refresh(ctx, "tbl")
	if _, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil); err != nil {
		t.Fatalf("on-demand table throttled: %v", err)
	}
}

func TestGSIThrottling(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 1000, 1000, 2, 2)
	l := f.limiter(Config{})
	tk, _ := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
	l.Settle(tk, usage(capacity.Write, "tbl", 1, map[string]float64{"gsi": 5})) // GSI 2 - 5 < 0
	// The write to the table is refused because of its GSI.
	_, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
	wantThrottled(t, err, "ProvisionedThroughputExceededException", MsgIndexWrite, "IndexWriteProvisionedThroughputExceeded", arn+"tbl/index/gsi")
	// A Query of the GSI uses the GSI's read bucket, a Query of the table
	// the table's.
	tk, err = l.Admit(ctx, "Query", []string{"tbl"}, "gsi", nil)
	if err != nil {
		t.Fatal(err)
	}
	l.Settle(tk, usage(capacity.Read, "tbl", 0, map[string]float64{"gsi": 10}))
	_, err = l.Admit(ctx, "Query", []string{"tbl"}, "gsi", nil)
	wantThrottled(t, err, "ProvisionedThroughputExceededException", MsgIndexRead, "IndexReadProvisionedThroughputExceeded", arn+"tbl/index/gsi")
	if _, err := l.Admit(ctx, "Query", []string{"tbl"}, "", nil); err != nil {
		t.Fatalf("table query refused: %v", err)
	}
}

func TestOnDemandLimits(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	mk := func(name string, od *api.OnDemandThroughput) {
		if _, err := f.cat.CreateTable(ctx, &api.CreateTableInput{
			TableName: str(name), AttributeDefinitions: []api.AttributeDefinition{attr("pk")}, KeySchema: hash("pk"),
			BillingMode: api.Ptr(api.BillingModePayPerRequest), OnDemandThroughput: od,
		}); err != nil {
			t.Fatal(err)
		}
	}
	mk("capped", &api.OnDemandThroughput{MaxReadRequestUnits: api.Ptr(int64(-1)), MaxWriteRequestUnits: api.Ptr(int64(2))})
	mk("free", nil)
	l := f.limiter(Config{AccountTableMax: 100})
	tk, _ := l.Admit(ctx, "PutItem", []string{"capped"}, "", nil)
	l.Settle(tk, usage(capacity.Write, "capped", 3, nil))
	_, err := l.Admit(ctx, "PutItem", []string{"capped"}, "", nil)
	wantThrottled(t, err, "ThrottlingException", MsgMaxOnDemand, "TableWriteMaxOnDemandThroughputExceeded", arn+"capped")
	// -1 is no maximum: only the per-table account quota (100 here).
	tk, _ = l.Admit(ctx, "GetItem", []string{"capped"}, "", nil)
	l.Settle(tk, usage(capacity.Read, "capped", 99, nil))
	if _, err := l.Admit(ctx, "GetItem", []string{"capped"}, "", nil); err != nil {
		t.Fatalf("refused under the account quota: %v", err)
	}
	tk, _ = l.Admit(ctx, "PutItem", []string{"free"}, "", nil)
	l.Settle(tk, usage(capacity.Write, "free", 101, nil))
	_, err = l.Admit(ctx, "PutItem", []string{"free"}, "", nil)
	wantThrottled(t, err, "ThrottlingException", MsgAccount, "TableWriteAccountLimitExceeded", arn+"free")
}

func TestGateBatch(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 5, 5, 0, 0)
	l := f.limiter(Config{})
	tk, err := l.Admit(ctx, "BatchWriteItem", []string{"tbl"}, "", nil)
	if err != nil || tk == nil {
		t.Fatal(tk, err)
	}
	// 5 units in the bucket: the first 5 one-unit writes run.
	n, err := tk.Admit("tbl", capacity.Write, []float64{1, 1, 1, 1, 1, 1, 1})
	if n != 5 || err != nil {
		t.Fatalf("admitted %d %v, want 5", n, err)
	}
	// One write larger than the bucket still runs while it is above zero.
	l2 := f.limiter(Config{})
	tk2, _ := l2.Admit(ctx, "BatchWriteItem", []string{"tbl"}, "", nil)
	if n, err := tk2.Admit("tbl", capacity.Write, []float64{40, 1}); n != 1 || err != nil {
		t.Fatalf("admitted %d %v, want 1", n, err)
	}
	l.Settle(tk, usage(capacity.Write, "tbl", 5, nil))
	tk, _ = l.Admit(ctx, "BatchWriteItem", []string{"tbl"}, "", nil)
	n, err = tk.Admit("tbl", capacity.Write, []float64{1})
	if n != 0 {
		t.Fatalf("admitted %d at level 0", n)
	}
	wantThrottled(t, err, "ProvisionedThroughputExceededException", MsgTable, "TableWriteProvisionedThroughputExceeded", arn+"tbl")
	// Reads: 0.5 per eventually consistent key.
	tk, _ = l.Admit(ctx, "BatchGetItem", []string{"tbl"}, "", nil)
	if n, _ := tk.Admit("tbl", capacity.Read, []float64{0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5}); n != 10 {
		t.Fatalf("admitted %d keys, want 10", n)
	}
}

func TestTransactionCanceled(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "aaa", 5, 5, 0, 0)
	f.provisioned(t, "bbb", 5, 5, 0, 0)
	l := f.limiter(Config{})
	tk, _ := l.Admit(ctx, "PutItem", []string{"bbb"}, "", nil)
	l.Settle(tk, usage(capacity.Write, "bbb", 50, nil))
	body := []byte(`{"TransactItems":[{"Put":{"TableName":"aaa"}},{"Update":{"TableName":"` + arn + `bbb"}},{"ConditionCheck":{"TableName":"aaa"}}]}`)
	_, err := l.Admit(ctx, "TransactWriteItems", []string{"aaa", "bbb"}, "", body)
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "TransactionCanceledException" {
		t.Fatalf("got %v", err)
	}
	if want := "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ProvisionedThroughputExceeded, None]"; pe.Message != want {
		t.Fatalf("message %q", pe.Message)
	}
	rs := pe.Extra["CancellationReasons"].([]protocol.CancellationReason)
	if rs[1].Message != MsgTable {
		t.Fatalf("reason %+v", rs[1])
	}
	// Reads of the same tables are admitted.
	if _, err := l.Admit(ctx, "TransactGetItems", []string{"aaa", "bbb"}, "", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
}

// Two pods share a table's throughput: half each while idle, by demand
// once one of them gets the requests; a pod that stops gives its share
// back.
func TestPodsShare(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 100, 100, 0, 0)
	cctx, cancel := context.WithCancel(ctx)
	a := f.limiter(Config{PodID: "a"})
	b := f.limiter(Config{PodID: "b", Context: cctx, Heartbeat: time.Hour})
	b.Start()
	t.Cleanup(func() { cancel(); b.Wait() })
	a.state(ctx, "tbl")
	b.state(ctx, "tbl")
	for range 2 {
		if err := a.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := b.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if a.Pods() != 2 || b.Pods() != 2 {
		t.Fatalf("pods %d %d", a.Pods(), b.Pods())
	}
	rate := func(l *Limiter) float64 {
		st := l.state(ctx, "tbl")
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.res["t/w"].b.Rate()
	}
	if rate(a) != 50 || rate(b) != 50 {
		t.Fatalf("idle rates %v %v, want 50 50", rate(a), rate(b))
	}
	// All the writes go to a, which refuses some (constrained).
	for range 4 {
		for {
			tk, err := a.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
			if err != nil {
				break
			}
			a.Settle(tk, usage(capacity.Write, "tbl", 1, nil))
		}
		f.clk.add(time.Second)
		if err := a.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := b.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if ra, rb := rate(a), rate(b); ra < 90 || math.Abs(ra+rb-100) > 1e-6 {
		t.Fatalf("rates by demand %v %v", ra, rb)
	}
	// b stops: its heartbeat is removed, a takes the whole table (an
	// increase applies one heartbeat after it is computed).
	cancel()
	b.Wait()
	for range 2 {
		if err := a.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if a.Pods() != 1 || rate(a) != 100 {
		t.Fatalf("after stop: pods %d rate %v", a.Pods(), rate(a))
	}
}

func TestAllocate(t *testing.T) {
	inf := math.Inf(1)
	for _, tc := range []struct {
		d    map[string]float64
		want map[string]float64
	}{
		{map[string]float64{"a": inf, "b": inf}, map[string]float64{"a": 0.5, "b": 0.5}},
		{map[string]float64{"a": inf, "b": 0.01}, map[string]float64{"a": 0.99, "b": 0.01}},
		{map[string]float64{"a": 0.2, "b": 0.3}, map[string]float64{"a": 0.45, "b": 0.55}},
		{map[string]float64{"a": inf, "b": 0.7, "c": inf}, map[string]float64{"a": 1.0 / 3, "b": 1.0 / 3, "c": 1.0 / 3}},
		{map[string]float64{"a": inf, "b": 0.1, "c": inf}, map[string]float64{"a": 0.45, "b": 0.1, "c": 0.45}},
	} {
		ids := make([]string, 0, len(tc.d))
		for id := range tc.d {
			ids = append(ids, id)
		}
		got := allocate(ids, tc.d)
		sum := 0.0
		for id, w := range tc.want {
			if math.Abs(got[id]-w) > 1e-9 {
				t.Errorf("allocate(%v)[%s] = %v, want %v", tc.d, id, got[id], w)
			}
			sum += got[id]
		}
		if math.Abs(sum-1) > 1e-9 {
			t.Errorf("allocate(%v) sums to %v", tc.d, sum)
		}
	}
}

// Whatever the order of the heartbeats and however the demand moves
// between pods, the pods' rates never sum above the table's.
func TestPodsShareInvariant(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 100, 100, 0, 0)
	a := f.limiter(Config{PodID: "a"})
	b := f.limiter(Config{PodID: "b"})
	// Both pods know each other before the table is used (a pod that joins
	// later is the transient documented in doc.go).
	for _, l := range []*Limiter{a, b, a} {
		if err := l.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	a.state(ctx, "tbl")
	b.state(ctx, "tbl")
	rate := func(l *Limiter) float64 { return l.Rate("tbl", "", capacity.Write) }
	// load offers n one-unit writes (in one instant) until one is refused.
	load := func(l *Limiter, n float64) {
		for i := 0.0; i < n; i++ {
			tk, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
			if err != nil {
				return
			}
			l.Settle(tk, usage(capacity.Write, "tbl", 1, nil))
		}
	}
	maxSum := 0.0
	step := func(first, second *Limiter) {
		for _, l := range []*Limiter{first, second} {
			if err := l.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if sum := rate(a) + rate(b); sum > 100+1e-6 {
				t.Fatalf("rates %v + %v = %v > 100", rate(a), rate(b), sum)
			} else {
				maxSum = max(maxSum, sum)
			}
		}
	}
	phases := []struct{ ua, ub float64 }{{0, 0}, {200, 0}, {200, 200}, {0, 200}, {5, 200}, {200, 5}, {0, 0}}
	for i, ph := range phases {
		for k := range 6 {
			if ph.ua > 0 {
				load(a, ph.ua)
			}
			if ph.ub > 0 {
				load(b, ph.ub)
			}
			f.clk.add(time.Second)
			if (i+k)%2 == 0 {
				step(a, b)
			} else {
				step(b, a)
			}
		}
		t.Logf("phase %d (load a %v, b %v): rates %.1f %.1f", i, ph.ua, ph.ub, rate(a), rate(b))
	}
	if maxSum < 99 {
		t.Fatalf("the pods never used the whole table: max sum %v", maxSum)
	}
}

// A pod that joins while a resource is allocated refuses it (it has no
// share yet: never unlimited) until the leader gives it one, and the rates
// of the three pods never sum above the table's.
func TestPodsJoin(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.provisioned(t, "tbl", 90, 90, 0, 0)
	a := f.limiter(Config{PodID: "a"})
	b := f.limiter(Config{PodID: "b"})
	c := f.limiter(Config{PodID: "c"})
	for _, l := range []*Limiter{a, b, a} {
		if err := l.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	load := func(l *Limiter) {
		for range 300 {
			tk, err := l.Admit(ctx, "PutItem", []string{"tbl"}, "", nil)
			if err != nil {
				return
			}
			l.Settle(tk, usage(capacity.Write, "tbl", 1, nil))
		}
	}
	pods := []*Limiter{a, b}
	sum := func() float64 {
		s := 0.0
		for _, l := range []*Limiter{a, b, c} {
			s += l.Rate("tbl", "", capacity.Write)
		}
		return s
	}
	round := func(order []*Limiter) {
		for _, l := range pods {
			load(l)
		}
		f.clk.add(time.Second)
		for _, l := range order {
			if err := l.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if s := sum(); s > 90+1e-6 {
				t.Fatalf("rates sum to %v > 90", s)
			}
		}
	}
	for range 4 { // a and b constrained: the resource is listed in the allocation
		round([]*Limiter{a, b})
	}
	// c joins (Start runs its first heartbeat before it serves).
	if err := c.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Admit(ctx, "PutItem", []string{"tbl"}, "", nil); err == nil {
		t.Fatal("a pod without a share admitted a write")
	}
	if c.Rate("tbl", "", capacity.Write) != 0 {
		t.Fatal("blocked pod has a rate")
	}
	pods = []*Limiter{a, b, c}
	orders := [][]*Limiter{{a, b, c}, {c, b, a}, {b, a, c}, {c, a, b}}
	for i := range 12 {
		round(orders[i%len(orders)])
	}
	if r := c.Rate("tbl", "", capacity.Write); r < 25 {
		t.Fatalf("c's rate %v after 12 heartbeats, want about 30", r)
	}
	t.Logf("rates %.1f %.1f %.1f", a.Rate("tbl", "", capacity.Write), b.Rate("tbl", "", capacity.Write), c.Rate("tbl", "", capacity.Write))
}
