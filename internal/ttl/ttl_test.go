package ttl

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

type event struct {
	Op, PK  string
	Service bool
	Kind    engine.WriteKind
	Old     bool
	New     bool
}

// recorder is a mutation hook registered after the TTL hook, standing for
// the streams hook: it records what a stream record would be built from.
type recorder struct {
	mu     sync.Mutex
	events []event
}

func (*recorder) Name() string { return "recorder" }

func (r *recorder) OnMutation(_ context.Context, m *engine.Mutation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event{Op: m.Tx.Origin.Op, PK: m.Key["pk"].S, Service: m.Tx.Origin.Service,
		Kind: m.Kind, Old: m.Old != nil, New: m.New != nil})
	return nil
}

func (r *recorder) service() map[string]event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]event{}
	for _, e := range r.events {
		if e.Service {
			out[e.PK] = e
		}
	}
	return out
}

type env struct {
	db  *fdbx.DB
	cat *catalog.Catalog
	eng *engine.Engine
	svc *Service
	q   *jobs.Queue
	reg *jobs.Registry
	rec *recorder
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func newEnv(t *testing.T, cfg Config) *env {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	q, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	eng := engine.New(cat)
	cfg.Logger = quiet
	svc, err := New(ctx, eng, cfg)
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	eng.AddHook(svc.Hook())
	eng.AddHook(rec)
	reg := jobs.NewRegistry()
	reg.Register(KindBackfill, svc.BackfillHandler())
	reg.Register(KindSweep, svc.SweepHandler())
	return &env{db: db, cat: cat, eng: eng, svc: svc, q: q, reg: reg, rec: rec}
}

func (e *env) createTable(t *testing.T, name string, sortKey bool) *catalog.Table {
	t.Helper()
	in := &api.CreateTableInput{
		TableName:            api.Ptr(name),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
		BillingMode:          api.Ptr(api.BillingModePayPerRequest),
	}
	if sortKey {
		in.AttributeDefinitions = append(in.AttributeDefinitions, api.AttributeDefinition{AttributeName: api.Ptr("sk"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))})
		in.KeySchema = append(in.KeySchema, api.KeySchemaElement{AttributeName: api.Ptr("sk"), KeyType: api.Ptr(api.KeyType("RANGE"))})
	}
	if _, err := e.cat.CreateTable(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	return e.table(t, name)
}

func (e *env) table(t *testing.T, name string) *catalog.Table {
	t.Helper()
	tb, err := e.cat.Get(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func (e *env) put(t *testing.T, table string, item types.Item) {
	t.Helper()
	if _, err := e.eng.PutItem(context.Background(), &api.PutItemInput{TableName: api.Ptr(table), Item: item}); err != nil {
		t.Fatal(err)
	}
}

func (e *env) get(t *testing.T, table, pk string) types.Item {
	t.Helper()
	out, err := e.eng.GetItem(context.Background(), &api.GetItemInput{TableName: api.Ptr(table), Key: types.Item{"pk": types.S(pk)}})
	if err != nil {
		t.Fatal(err)
	}
	return out.Item
}

func (e *env) update(t *testing.T, table, attr string, enabled bool) (*api.UpdateTimeToLiveOutput, error) {
	t.Helper()
	return e.svc.UpdateTimeToLive(context.Background(), &api.UpdateTimeToLiveInput{TableName: api.Ptr(table),
		TimeToLiveSpecification: &api.TimeToLiveSpecification{AttributeName: api.Ptr(attr), Enabled: api.Ptr(enabled)}})
}

func (e *env) mustUpdate(t *testing.T, table, attr string, enabled bool) {
	t.Helper()
	if _, err := e.update(t, table, attr, enabled); err != nil {
		t.Fatal(err)
	}
}

func (e *env) status(t *testing.T, table string) api.TimeToLiveStatus {
	t.Helper()
	out, err := e.svc.DescribeTimeToLive(context.Background(), &api.DescribeTimeToLiveInput{TableName: api.Ptr(table)})
	if err != nil {
		t.Fatal(err)
	}
	return *out.TimeToLiveDescription.TimeToLiveStatus
}

// entries returns the TTL index of a table as pk -> expiry.
func (e *env) entries(t *testing.T, table string) map[string]uint64 {
	t.Helper()
	tb := e.table(t, table)
	b, en := keys.SpaceRange(tb.Prefix, keys.TagTTL)
	kvs, err := fdbx.Read(context.Background(), e.db, func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) {
		return fdbx.ReadAll(tr, b, en)
	})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]uint64{}
	for _, kv := range kvs {
		bucket, exp, key, err := keys.DecodeTTLKey(tb.Prefix, tb.KeySchema, kv.Key)
		if err != nil {
			t.Fatal(err)
		}
		enc, _ := keys.AppendKeyValue(nil, key["pk"])
		if bucket != keys.TTLBucket(keys.Hash32(enc)) {
			t.Fatalf("entry of %v in bucket %d", key, bucket)
		}
		pk := key["pk"].S
		if _, dup := out[pk]; dup {
			t.Fatalf("two entries for %s", pk)
		}
		out[pk] = exp
	}
	return out
}

func (e *env) itemCount(t *testing.T, table string) int64 {
	t.Helper()
	tb := e.table(t, table)
	n, err := fdbx.Read(context.Background(), e.db, func(tr fdb.ReadTransaction) (int64, error) {
		items, _, err := e.cat.Stats(tr, tb)
		return items, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// runJob enqueues a job and runs it to the end with one runner.
func (e *env) runJob(t *testing.T, kind string, ranges [][2][]byte) *jobs.Job {
	t.Helper()
	ctx := context.Background()
	id, err := e.q.Enqueue(ctx, kind, nil, ranges)
	if err != nil {
		t.Fatal(err)
	}
	e.runAll(t)
	j, err := e.q.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != jobs.StatusDone {
		t.Fatalf("job %s: %s %s", kind, j.Status, j.Error)
	}
	return j
}

func (e *env) runAll(t *testing.T) {
	t.Helper()
	r := &jobs.Runner{Queue: e.q, Registry: e.reg, Logger: quiet}
	for range 10 {
		n, err := r.RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
}

func num(v int64) types.AV { return types.N(strconv.FormatInt(v, 10)) }

func TestExpiry(t *testing.T) {
	for _, c := range []struct {
		v   types.AV
		exp uint64
		ok  bool
	}{
		{types.N("0"), 0, true},
		{types.N("1700000000"), 1700000000, true},
		{types.N("1700000000.9"), 1700000000, true},
		{types.N("0.5"), 0, true},
		{types.N("-1"), 0, false},
		{types.N("18446744073709551615"), 1<<64 - 1, true},
		{types.N("18446744073709551616"), 0, false},
		{types.N("100000000000000000000000000000000000000"), 0, false},
		{types.S("1700000000"), 0, false},
		{types.NS("1700000000"), 0, false},
	} {
		exp, ok := Expiry(c.v)
		if exp != c.exp || ok != c.ok {
			t.Errorf("Expiry(%+v) = %d, %v; want %d, %v", c.v, exp, ok, c.exp, c.ok)
		}
	}
}

// The hook keeps exactly one entry per item whose TTL attribute is a
// number, follows updates and deletions, and does nothing while TTL is
// disabled; disabling clears the index.
func TestHookMaintainsIndex(t *testing.T) {
	e := newEnv(t, Config{})
	e.createTable(t, "hook_tab", false)
	now := time.Now().Unix()
	e.put(t, "hook_tab", types.Item{"pk": types.S("before"), "exp": num(now + 100)})
	if got := e.entries(t, "hook_tab"); len(got) != 0 {
		t.Fatalf("entries while disabled: %v", got)
	}
	e.mustUpdate(t, "hook_tab", "exp", true)
	if st := e.status(t, "hook_tab"); st != api.TimeToLiveStatusEnabled {
		t.Fatalf("status %s", st)
	}
	e.put(t, "hook_tab", types.Item{"pk": types.S("n"), "exp": num(now + 10)})
	e.put(t, "hook_tab", types.Item{"pk": types.S("frac"), "exp": types.N("1700000000.75")})
	e.put(t, "hook_tab", types.Item{"pk": types.S("str"), "exp": types.S("1700000000")})
	e.put(t, "hook_tab", types.Item{"pk": types.S("neg"), "exp": types.N("-5")})
	e.put(t, "hook_tab", types.Item{"pk": types.S("old"), "exp": num(now - 6*365*86400)})
	e.put(t, "hook_tab", types.Item{"pk": types.S("none")})
	want := map[string]uint64{"before": uint64(now + 100), "n": uint64(now + 10), "frac": 1700000000}
	if got := e.entries(t, "hook_tab"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("entries %v, want %v", got, want)
	}
	// Update moves the entry, removing the attribute drops it, a type
	// change drops it, deletion drops it.
	ctx := context.Background()
	if _, err := e.eng.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("hook_tab"), Key: types.Item{"pk": types.S("n")},
		UpdateExpression: api.Ptr("SET exp = :v"), ExpressionAttributeValues: types.Values{":v": num(now + 20)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.eng.UpdateItem(ctx, &api.UpdateItemInput{TableName: api.Ptr("hook_tab"), Key: types.Item{"pk": types.S("frac")},
		UpdateExpression: api.Ptr("REMOVE exp")}); err != nil {
		t.Fatal(err)
	}
	e.put(t, "hook_tab", types.Item{"pk": types.S("before"), "exp": types.S("x")})
	e.put(t, "hook_tab", types.Item{"pk": types.S("str"), "exp": num(now + 30)})
	if _, err := e.eng.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("hook_tab"), Key: types.Item{"pk": types.S("str")}}); err != nil {
		t.Fatal(err)
	}
	want = map[string]uint64{"n": uint64(now + 20)}
	if got := e.entries(t, "hook_tab"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("entries %v, want %v", got, want)
	}
	e.mustUpdate(t, "hook_tab", "exp", false)
	if got := e.entries(t, "hook_tab"); len(got) != 0 {
		t.Fatalf("entries after disable: %v", got)
	}
	e.put(t, "hook_tab", types.Item{"pk": types.S("later"), "exp": num(now)})
	if got := e.entries(t, "hook_tab"); len(got) != 0 {
		t.Fatalf("entries written while disabled: %v", got)
	}
	// Re-enabling on another attribute indexes the existing items on it.
	e.put(t, "hook_tab", types.Item{"pk": types.S("other"), "exp": num(now), "ttl2": num(now + 7)})
	e.mustUpdate(t, "hook_tab", "ttl2", true)
	want = map[string]uint64{"other": uint64(now + 7)}
	if got := e.entries(t, "hook_tab"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("entries %v, want %v", got, want)
	}
}

// A table larger than Config.InlineItems stays ENABLING until the backfill
// job has indexed every item; changes are refused meanwhile.
func TestEnableBackfill(t *testing.T) {
	e := newEnv(t, Config{InlineItems: 5, BackfillBatch: 7})
	e.createTable(t, "bf_tab", true)
	now := time.Now().Unix()
	want := map[string]uint64{}
	for i := range 60 {
		pk := fmt.Sprintf("p%02d", i)
		it := types.Item{"pk": types.S(pk), "sk": num(int64(i % 3))}
		if i%4 != 0 {
			it["exp"] = num(now + int64(i))
			want[pk] = uint64(now + int64(i))
		}
		e.put(t, "bf_tab", it)
	}
	e.mustUpdate(t, "bf_tab", "exp", true)
	if st := e.status(t, "bf_tab"); st != api.TimeToLiveStatusEnabling {
		t.Fatalf("status %s, want ENABLING", st)
	}
	_, err := e.update(t, "bf_tab", "exp", false)
	if pe, ok := protocol.AsError(err); !ok || pe.Message != MsgInProgress {
		t.Fatalf("disable while ENABLING: %v", err)
	}
	_, err = e.update(t, "bf_tab", "exp", true)
	if pe, ok := protocol.AsError(err); !ok || pe.Message != MsgAlreadyEnabled {
		t.Fatalf("enable while ENABLING: %v", err)
	}
	// A write during the backfill is indexed by the hook.
	e.put(t, "bf_tab", types.Item{"pk": types.S("live"), "sk": num(0), "exp": num(now + 1)})
	want["live"] = uint64(now + 1)
	list, err := e.q.List(context.Background())
	if err != nil || len(list) != 1 || list[0].Kind != KindBackfill {
		t.Fatalf("jobs %v %v", list, err)
	}
	e.runAll(t)
	if st := e.status(t, "bf_tab"); st != api.TimeToLiveStatusEnabled {
		t.Fatalf("status %s after backfill", st)
	}
	got := map[string]uint64{}
	tb := e.table(t, "bf_tab")
	b, en := keys.SpaceRange(tb.Prefix, keys.TagTTL)
	kvs, _ := fdbx.Read(context.Background(), e.db, func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) { return fdbx.ReadAll(tr, b, en) })
	for _, kv := range kvs {
		_, exp, key, err := keys.DecodeTTLKey(tb.Prefix, tb.KeySchema, kv.Key)
		if err != nil {
			t.Fatal(err)
		}
		got[key["pk"].S] = exp
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("entries\n got %v\nwant %v", got, want)
	}
	if len(kvs) != len(want) {
		t.Fatalf("%d entries, want %d", len(kvs), len(want))
	}
}

// A backfill of an older enabling (TTL disabled and enabled again
// meanwhile) stops and does not touch the new state.
func TestBackfillStale(t *testing.T) {
	e := newEnv(t, Config{InlineItems: 2})
	e.createTable(t, "stale_tab", false)
	for i := range 10 {
		e.put(t, "stale_tab", types.Item{"pk": types.S(fmt.Sprint(i)), "a": num(1e9), "b": num(2e9)})
	}
	e.mustUpdate(t, "stale_tab", "a", true)
	// Force the state to ENABLED by hand to allow a disable, as if the
	// operator had waited, without running the job.
	if _, err := e.cat.Mutate(context.Background(), "stale_tab", func(_ fdb.Transaction, tb *catalog.Table) error {
		st := StateOf(tb)
		st.Status = string(api.TimeToLiveStatusEnabled)
		return tb.SetExt(ExtName, st)
	}); err != nil {
		t.Fatal(err)
	}
	e.mustUpdate(t, "stale_tab", "a", false)
	e.mustUpdate(t, "stale_tab", "b", true) // second backfill job
	e.runAll(t)
	if st := e.status(t, "stale_tab"); st != api.TimeToLiveStatusEnabled {
		t.Fatalf("status %s", st)
	}
	for pk, exp := range e.entries(t, "stale_tab") {
		if exp != 2e9 {
			t.Fatalf("entry of %s on the old attribute (%d)", pk, exp)
		}
	}
	if n := len(e.entries(t, "stale_tab")); n != 10 {
		t.Fatalf("%d entries", n)
	}
}

// The sweep deletes the expired items, and only them, through the write
// path with the service origin; expired items stay readable until then.
func TestSweep(t *testing.T) {
	e := newEnv(t, Config{Batch: 3})
	e.createTable(t, "sw_tab", false)
	e.createTable(t, "sw_other", false) // TTL disabled: untouched
	now := time.Now().Unix()
	e.mustUpdate(t, "sw_tab", "exp", true)
	expired := map[string]bool{}
	for i := range 40 {
		pk := fmt.Sprintf("x%02d", i)
		e.put(t, "sw_tab", types.Item{"pk": types.S(pk), "exp": num(now - 10 - int64(i)), "v": types.S("payload")})
		expired[pk] = true
	}
	for i := range 10 {
		e.put(t, "sw_tab", types.Item{"pk": types.S(fmt.Sprintf("f%02d", i)), "exp": num(now + 3600)})
	}
	e.put(t, "sw_tab", types.Item{"pk": types.S("str"), "exp": types.S("1")})
	e.put(t, "sw_tab", types.Item{"pk": types.S("ancient"), "exp": num(now - 6*365*86400)})
	e.put(t, "sw_other", types.Item{"pk": types.S("o"), "exp": num(1)})
	// A stale entry: its expiry is past, but the item holds a future date.
	tb := e.table(t, "sw_tab")
	stale, err := keys.TTLKey(tb.Prefix, tb.KeySchema, types.Item{"pk": types.S("f00")}, uint64(now-5))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fdbx.Run(context.Background(), e.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Set(fdb.Key(stale), nil)
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	// Expired, not yet deleted: still visible.
	if e.get(t, "sw_tab", "x00") == nil {
		t.Fatal("expired item invisible before the sweep")
	}
	if n := e.itemCount(t, "sw_tab"); n != 52 {
		t.Fatalf("ItemCount %d", n)
	}
	e.runJob(t, KindSweep, SweepRanges())
	for pk := range expired {
		if e.get(t, "sw_tab", pk) != nil {
			t.Fatalf("%s not deleted", pk)
		}
	}
	for _, pk := range []string{"f00", "f09", "str", "ancient"} {
		if e.get(t, "sw_tab", pk) == nil {
			t.Fatalf("%s deleted", pk)
		}
	}
	if e.get(t, "sw_other", "o") == nil {
		t.Fatal("item of a table without TTL deleted")
	}
	if n := e.itemCount(t, "sw_tab"); n != 12 {
		t.Fatalf("ItemCount %d after sweep", n)
	}
	ents := e.entries(t, "sw_tab")
	if len(ents) != 10 || ents["f00"] != uint64(now+3600) {
		t.Fatalf("entries after sweep: %v", ents)
	}
	svc := e.rec.service()
	if len(svc) != len(expired) {
		t.Fatalf("%d service mutations, want %d", len(svc), len(expired))
	}
	for pk, ev := range svc {
		if !expired[pk] || ev.Op != OriginOp || ev.Kind != engine.WriteDelete || !ev.Old || ev.New {
			t.Fatalf("mutation %+v", ev)
		}
	}
}

// An item whose date moved to the future while its old entry stayed (a
// writer racing with the index read) is not deleted: the sweep re-reads
// the item in its transaction and only clears the entry.
func TestSweepRereads(t *testing.T) {
	e := newEnv(t, Config{})
	e.createTable(t, "rr_tab", false)
	now := time.Now().Unix()
	e.mustUpdate(t, "rr_tab", "exp", true)
	e.put(t, "rr_tab", types.Item{"pk": types.S("a"), "exp": num(now + 1000)})
	tb := e.table(t, "rr_tab")
	stale, err := keys.TTLKey(tb.Prefix, tb.KeySchema, types.Item{"pk": types.S("a")}, uint64(now-100))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fdbx.Run(context.Background(), e.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Set(fdb.Key(stale), nil)
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	e.runJob(t, KindSweep, SweepRanges())
	if e.get(t, "rr_tab", "a") == nil {
		t.Fatal("item with a future date deleted")
	}
	if got := e.entries(t, "rr_tab"); len(got) != 1 || got["a"] != uint64(now+1000) {
		t.Fatalf("entries %v", got)
	}
}

// A table deleted before or during a sweep does not fail the job.
func TestSweepDroppedTable(t *testing.T) {
	e := newEnv(t, Config{})
	e.createTable(t, "drop_a", false)
	e.createTable(t, "drop_b", false)
	now := time.Now().Unix()
	for _, n := range []string{"drop_a", "drop_b"} {
		e.mustUpdate(t, n, "exp", true)
		for i := range 5 {
			e.put(t, n, types.Item{"pk": types.S(fmt.Sprint(i)), "exp": num(now - 1)})
		}
	}
	if _, err := e.cat.DeleteTable(context.Background(), &api.DeleteTableInput{TableName: api.Ptr("drop_a")}); err != nil {
		t.Fatal(err)
	}
	e.runJob(t, KindSweep, SweepRanges())
	if n := e.itemCount(t, "drop_b"); n != 0 {
		t.Fatalf("ItemCount %d", n)
	}
}

// A newer sweep job takes a bucket over from an older one.
func TestSweepOwnership(t *testing.T) {
	e := newEnv(t, Config{})
	ctx := context.Background()
	own := func(job string) bool {
		ok, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (bool, error) { return e.svc.own(tr, 3, job) })
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !own("0002-b") || !own("0002-b") || own("0001-a") || !own("0003-c") || own("0002-b") {
		t.Fatal("ownership order")
	}
}

// With two workers, buckets are swept in parallel by both, and every
// expired item is deleted exactly once (ItemCount is exact).
func TestSweepTwoRunners(t *testing.T) {
	e := newEnv(t, Config{Batch: 4})
	e.createTable(t, "par_tab", false)
	now := time.Now().Unix()
	e.mustUpdate(t, "par_tab", "exp", true)
	const expired, live = 600, 50
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < expired+live; i += 8 {
				exp := now - 1
				if i >= expired {
					exp = now + 3600
				}
				_, err := e.eng.PutItem(context.Background(), &api.PutItemInput{TableName: api.Ptr("par_tab"),
					Item: types.Item{"pk": types.S(fmt.Sprintf("k%04d", i)), "exp": num(exp)}})
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// Two workers, each with its own registry and a counter of the
	// buckets it stepped.
	type worker struct {
		reg     *jobs.Registry
		mu      sync.Mutex
		buckets map[int]bool
	}
	ws := make([]*worker, 2)
	for i := range ws {
		w := &worker{reg: jobs.NewRegistry(), buckets: map[int]bool{}}
		h := e.svc.SweepHandler()
		inner := h.Step
		h.Step = func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
			st, err := inner(ctx, tr, task)
			w.mu.Lock()
			w.buckets[int(task.Begin[0])] = true
			w.mu.Unlock()
			time.Sleep(2 * time.Millisecond) // let the other worker take tasks too
			return st, err
		}
		w.reg.Register(KindSweep, h)
		ws[i] = w
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id, err := e.q.Enqueue(ctx, KindSweep, nil, SweepRanges())
	if err != nil {
		t.Fatal(err)
	}
	var rwg sync.WaitGroup
	for i, w := range ws {
		r := &jobs.Runner{Queue: e.q, Registry: w.reg, Owner: fmt.Sprintf("w%d", i), Concurrency: 4, Poll: 20 * time.Millisecond, Logger: quiet}
		rwg.Add(1)
		go func() { defer rwg.Done(); _ = r.Run(ctx) }()
	}
	wctx, wcancel := context.WithTimeout(ctx, 60*time.Second)
	defer wcancel()
	j, err := e.q.Wait(wctx, id, 50*time.Millisecond)
	cancel()
	rwg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != jobs.StatusDone {
		t.Fatalf("job %s %s", j.Status, j.Error)
	}
	var counts []int
	for _, w := range ws {
		counts = append(counts, len(w.buckets))
	}
	sort.Ints(counts)
	if counts[0] == 0 {
		t.Fatalf("buckets per worker %v: one worker did nothing", counts)
	}
	t.Logf("buckets per worker: %v", counts)
	if n := e.itemCount(t, "par_tab"); n != live {
		t.Fatalf("ItemCount %d, want %d", n, live)
	}
	if got := e.entries(t, "par_tab"); len(got) != live {
		t.Fatalf("%d entries left, want %d", len(got), live)
	}
	if n := len(e.rec.service()); n != expired {
		t.Fatalf("%d distinct items deleted by the service, want %d", n, expired)
	}
}

// UpdateTimeToLive after commit_unknown_result answers its own success,
// not "already enabled" (idempotency marker); a sweep step replayed after
// an unknown result deletes each item once.
func TestUnknownResult(t *testing.T) {
	e := newEnv(t, Config{})
	e.createTable(t, "unk_tab", false)
	now := time.Now().Unix()
	for i := range 5 {
		e.put(t, "unk_tab", types.Item{"pk": types.S(fmt.Sprint(i)), "exp": num(now - 1)})
	}
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.UnknownNext(1)
	e.mustUpdate(t, "unk_tab", "exp", true)
	if f.MarkerHits.Load() != 1 {
		t.Fatalf("marker hits %d", f.MarkerHits.Load())
	}
	f.UnknownNext(1)
	e.mustUpdate(t, "unk_tab", "exp", false)
	// A timeout while committing: the marker is read in a fresh
	// transaction.
	f.TimeoutAfterCommitNext(1)
	e.mustUpdate(t, "unk_tab", "exp", true)
	if f.MarkerHits.Load() != 3 || f.InjectedTimeouts.Load() != 1 {
		t.Fatalf("marker hits %d, timeouts %d", f.MarkerHits.Load(), f.InjectedTimeouts.Load())
	}
	if st := e.status(t, "unk_tab"); st != api.TimeToLiveStatusEnabled {
		t.Fatalf("status %s", st)
	}
	f.UnknownNext(3)
	e.runJob(t, KindSweep, SweepRanges())
	if n := e.itemCount(t, "unk_tab"); n != 0 {
		t.Fatalf("ItemCount %d", n)
	}
	if f.InjectedUnknown.Load() < 5 {
		t.Fatalf("injected %d", f.InjectedUnknown.Load())
	}
}

// Large items on a table with a sort key: the byte budget cuts the sweep
// into several steps, and every expired item goes.
func TestSweepByteBudget(t *testing.T) {
	e := newEnv(t, Config{MaxBytes: 500 << 10})
	e.createTable(t, "big_tab", true)
	now := time.Now().Unix()
	e.mustUpdate(t, "big_tab", "exp", true)
	blob := make([]byte, 300<<10)
	for i := range 8 {
		_, err := e.eng.PutItem(context.Background(), &api.PutItemInput{TableName: api.Ptr("big_tab"), Item: types.Item{
			"pk": types.S("same"), "sk": num(int64(i)), "exp": num(now - 1), "blob": types.B(blob)}})
		if err != nil {
			t.Fatal(err)
		}
	}
	e.put(t, "big_tab", types.Item{"pk": types.S("same"), "sk": num(100), "exp": num(now + 3600)})
	var steps atomic.Int32
	reg := jobs.NewRegistry()
	h := e.svc.SweepHandler()
	inner := h.Step
	h.Step = func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		steps.Add(1)
		return inner(ctx, tr, task)
	}
	reg.Register(KindSweep, h)
	e.reg = reg
	e.runJob(t, KindSweep, SweepRanges())
	if n := e.itemCount(t, "big_tab"); n != 1 {
		t.Fatalf("ItemCount %d, want 1", n)
	}
	// 64 buckets end in one step each, plus the steps of the one holding
	// the 8 items (two per step at most).
	if n := steps.Load(); n < 64+3 {
		t.Fatalf("%d steps", n)
	}
	if got := e.entries(t, "big_tab"); len(got) != 1 {
		t.Fatalf("entries %v", got)
	}
}
