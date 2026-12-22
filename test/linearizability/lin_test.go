package linearizability

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

const table = "lin"

type env struct {
	db  *fdbx.DB
	eng *engine.Engine
	x   *txn.Executor
}

// newEnv opens a private root with one table: key pk, GSI byg on gk (the
// group partition "<history>-g<G>", projection ALL), maintained in the
// item's transaction by index.Hook as the server does.
func newEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(cat)
	eng.AddHook(index.Hook{})
	x, err := txn.New(ctx, eng)
	if err != nil {
		t.Fatal(err)
	}
	s := api.ScalarAttributeType("S")
	_, err = cat.CreateTable(ctx, &api.CreateTableInput{
		TableName: api.Ptr(table),
		AttributeDefinitions: []api.AttributeDefinition{
			{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(s)},
			{AttributeName: api.Ptr("gk"), AttributeType: api.Ptr(s)},
		},
		KeySchema: []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
		GlobalSecondaryIndexes: []api.GlobalSecondaryIndex{{
			IndexName:  api.Ptr("byg"),
			KeySchema:  []api.KeySchemaElement{{AttributeName: api.Ptr("gk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("ALL"))},
		}},
		BillingMode: api.Ptr(api.BillingModePayPerRequest),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &env{db: db, eng: eng, x: x}
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// outcome of a write.
type outcome int

const (
	done       outcome = iota // applied
	refused                   // condition failed: observed, not applied
	notApplied                // definitely not applied, nothing observed
	unknown                   // may or may not have been applied
)

type stats struct {
	histories, ops, overlapping, withFault  atomic.Int64
	unknown, refused, dropped, reads, write atomic.Int64
	// BatchWriteItem calls (multi: with fillers, two groups), the calls
	// that failed (every request of unknown outcome), the requests
	// returned in UnprocessedItems, the calls given an unknown commit and
	// a spent budget (batchUnknown).
	batches, multi, batchFailed, unprocessed, batchUnknown atomic.Int64
}

type run struct {
	t      *testing.T
	e      *env
	clock  atomic.Int64
	faults *fdbx.Faults
	split  bool // negative control: TxPut as two separate PutItems
	// kinds of injected faults (nil: all); putReturn is the ReturnValues
	// of the blind PutItem ("" or ALL_OLD, which takes the marker path).
	kinds     map[string]bool
	putReturn string
	st        stats
}

func (r *run) tick() int64 { return r.clock.Add(1) }

func (r *run) kind(k string) bool { return r.kinds == nil || r.kinds[k] }

func pk(h, i int) string      { return fmt.Sprintf("h%d-%d", h, i) }
func gk(h int, g int8) string { return fmt.Sprintf("h%d-g%d", h, g) }
func num(v int64) types.AV    { return types.N(strconv.FormatInt(v, 10)) }
func key(h, i int) types.Item { return types.Item{"pk": types.S(pk(h, i))} }
func itemOf(h, i int, it Item) types.Item {
	return types.Item{"pk": types.S(pk(h, i)), "v": num(it.V), "g": num(int64(it.G)), "gk": types.S(gk(h, it.G))}
}

// Fillers of a BatchWriteItem: items outside the model (no gk, so not in
// the GSI; keys of their own), big enough that fillerCount of them push the
// call's writes over the engine's group size (batchTxBytes, 2 MiB of items
// per transaction): its writes then commit in two transactions.
const (
	fillerBytes = 350_000
	fillerCount = 6
)

var fillerPad = types.S(strings.Repeat("f", fillerBytes))

func fillerKey(h, c, n, j int) types.Item {
	return types.Item{"pk": types.S(fmt.Sprintf("h%d-f%d-%d-%d", h, c, n, j))}
}

func parseItem(it types.Item) (Item, error) {
	v, err := strconv.ParseInt(it["v"].N, 10, 64)
	if err != nil {
		return Item{}, err
	}
	g, err := strconv.ParseInt(it["g"].N, 10, 8)
	return Item{V: v, G: int8(g)}, err
}

func reasons(err error) []string {
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "TransactionCanceledException" {
		return nil
	}
	b, _ := json.Marshal(pe.Extra["CancellationReasons"])
	var rs []protocol.CancellationReason
	_ = json.Unmarshal(b, &rs)
	out := make([]string, len(rs))
	for i, x := range rs {
		out[i] = x.Code
	}
	return out
}

// classify maps a write's error to its outcome; a protocol error that a
// correct run cannot produce fails the test.
func (r *run) classify(err error) outcome {
	if err == nil {
		return done
	}
	pe, ok := protocol.AsError(err)
	if !ok {
		return unknown // spent retry budget, unknown commit result...
	}
	switch pe.Name() {
	case "ConditionalCheckFailedException":
		return refused
	case "TransactionConflictException":
		return notApplied
	case "TransactionCanceledException":
		codes := reasons(err)
		ccf, conflict := false, false
		for _, c := range codes {
			switch c {
			case "ConditionalCheckFailed":
				ccf = true
			case "TransactionConflict":
				conflict = true
			case "None":
			default:
				r.t.Errorf("unexpected cancellation reason %s: %v", c, err)
			}
		}
		switch {
		case ccf:
			return refused
		case conflict:
			return notApplied
		}
	}
	r.t.Errorf("unexpected error: %v", err)
	return notApplied
}

// history runs clients × perClient random operations on the K items of
// history h, all clients released together, and returns what they
// observed (definitely failed operations left out).
func (r *run) history(ctx context.Context, h, clients, perClient int, seed int64) []Op[State] {
	e := r.e
	for i := range K {
		if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr(table), Item: itemOf(h, i, Item{})}); err != nil {
			r.t.Fatal(err)
		}
	}
	var (
		mu      sync.Mutex
		ops     []Op[State]
		fillers []types.Item // keys, deleted after the history
		wg      sync.WaitGroup
		gate    = make(chan struct{})
	)
	record := func(o Op[State]) {
		mu.Lock()
		ops = append(ops, o)
		mu.Unlock()
	}
	for c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(c)))
			var last [K]int64 // the values this client last saw
			<-gate
			for n := range perClient {
				if r.faults != nil {
					switch p := rng.Float64(); {
					case p < 0.06 && r.kind("unknown"):
						r.faults.UnknownNext(1)
					case p >= 0.06 && p < 0.09 && r.kind("conflict"):
						r.faults.ConflictNext(1)
					case p >= 0.09 && p < 0.11 && r.kind("timeout"):
						r.faults.TimeoutAfterCommitNext(1)
					case p >= 0.11 && p < 0.13 && r.kind("restart"):
						r.faults.RestartNext(1)
					}
				}
				// A spent retry budget turns an injected fault into an
				// unknown outcome (*fdbx.RetryError) seen by the client.
				octx := ctx
				if r.faults != nil && r.kind("budget") && rng.Intn(100) < 5 {
					octx = fdbx.WithRetryDeadline(ctx, time.Now())
				}
				// Each operation owns K values, val to val+K-1: a batch
				// writes val+x to its x-th item (x < K), a TxPut val+1 to
				// its second one, so no other Put, CAS, TxPut or batch put
				// (not even this client's next) writes a value one of them
				// wrote (ADD and moves write derived values, V+d).
				val := (int64(c+1)*100_000 + int64(n+1)*100 + int64(rng.Intn(100))) * K
				g := int8(rng.Intn(Groups))
				i := rng.Intn(K)
				o := Op[State]{}
				var err error
				var oc outcome
				write, classified := true, false
				// batch: the requests of a BatchWriteItem, one transition
				// each; batchItems their items, unprocessed their keys
				// returned in UnprocessedItems.
				var (
					batch       []Op[State]
					batchItems  []int
					unprocessed map[string]bool
				)
				o.Call = r.tick()
				switch k := rng.Intn(110); {
				case k < 15:
					write = false
					var out *api.GetItemOutput
					out, err = e.eng.GetItem(ctx, &api.GetItemInput{TableName: api.Ptr(table), Key: key(h, i), ConsistentRead: api.Ptr(true)})
					if err == nil {
						it, perr := parseItem(out.Item)
						if perr != nil {
							r.t.Errorf("get %s: %v (%v)", pk(h, i), perr, out.Item)
							return
						}
						last[i] = it.V
						o.Step, o.Desc = Get(i, it), fmt.Sprintf("c%d get %d -> %+v", c, i, it)
					}
				case k < 30:
					write = false
					in := &api.TransactGetItemsInput{}
					for j := range K {
						in.TransactItems = append(in.TransactItems, api.TransactGetItem{Get: &api.Get{TableName: api.Ptr(table), Key: key(h, j)}})
					}
					var out *api.TransactGetItemsOutput
					out, err = e.x.TransactGetItems(ctx, in)
					if err == nil {
						var s State
						for j, resp := range out.Responses {
							it, perr := parseItem(resp.Item)
							if perr != nil {
								r.t.Errorf("getall: %v", perr)
								return
							}
							s[j], last[j] = it, it.V
						}
						o.Step, o.Desc = GetAll(s), fmt.Sprintf("c%d getall -> %+v", c, s)
					}
				case k < 45:
					write = false
					var out *api.QueryOutput
					out, err = e.eng.Query(ctx, &api.QueryInput{TableName: api.Ptr(table), IndexName: api.Ptr("byg"),
						KeyConditionExpression: api.Ptr("gk = :g"), ExpressionAttributeValues: types.Values{":g": types.S(gk(h, g))}})
					if err == nil {
						var present [K]bool
						var vs [K]int64
						for _, it := range out.Items {
							var j int
							if _, perr := fmt.Sscanf(it["pk"].S, "h%d-%d", new(int), &j); perr != nil || j < 0 || j >= K {
								r.t.Errorf("query: bad key %v", it["pk"])
								return
							}
							m, perr := parseItem(it)
							if perr != nil || present[j] {
								r.t.Errorf("query: item %d twice or bad: %v", j, perr)
								return
							}
							present[j], vs[j] = true, m.V
						}
						o.Step, o.Desc = Query(g, present, vs), fmt.Sprintf("c%d query g%d -> %v %v", c, g, present, vs)
					}
				case k < 55:
					it := Item{V: val, G: g}
					in := &api.PutItemInput{TableName: api.Ptr(table), Item: itemOf(h, i, it)}
					if r.putReturn != "" {
						in.ReturnValues = api.Ptr(api.ReturnValue(r.putReturn))
					}
					_, err = e.eng.PutItem(octx, in)
					o.Step, o.Desc = Put(i, it), fmt.Sprintf("c%d put %d %+v", c, i, it)
					if err == nil {
						last[i] = val
					}
				case k < 70:
					it, old := Item{V: val, G: g}, last[i]
					_, err = e.eng.UpdateItem(octx, &api.UpdateItemInput{TableName: api.Ptr(table), Key: key(h, i),
						UpdateExpression: api.Ptr("SET v = :v, g = :gn, gk = :gk"), ConditionExpression: api.Ptr("v = :old"),
						ExpressionAttributeValues: types.Values{":v": num(val), ":gn": num(int64(g)), ":gk": types.S(gk(h, g)), ":old": num(old)}})
					oc, classified = r.classify(err), true
					o.Step = CAS(i, old, it, oc == done, oc == unknown)
					o.Desc = fmt.Sprintf("c%d cas %d %d->%+v (%d)", c, i, old, it, oc)
					if oc == done {
						last[i] = val
					}
				case k < 80:
					d := int64(1 + rng.Intn(5))
					_, err = e.eng.UpdateItem(octx, &api.UpdateItemInput{TableName: api.Ptr(table), Key: key(h, i),
						UpdateExpression: api.Ptr("ADD v :d"), ExpressionAttributeValues: types.Values{":d": num(d)}})
					o.Step, o.Desc = Add(i, d), fmt.Sprintf("c%d add %d %d", c, i, d)
				case k < 90:
					perm := rng.Perm(K)
					a, b, cc := perm[0], perm[1], perm[2]
					ia, ib := Item{V: val, G: g}, Item{V: val + 1, G: int8(rng.Intn(Groups))}
					if r.split {
						if _, err = e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr(table), Item: itemOf(h, a, ia)}); err == nil {
							time.Sleep(time.Millisecond)
							_, err = e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr(table), Item: itemOf(h, b, ib)})
						}
						o.Step, o.Desc = PutPair(a, b, ia, ib), fmt.Sprintf("c%d split put %d %+v, %d %+v", c, a, ia, b, ib)
						break
					}
					old := last[cc]
					_, err = e.x.TransactWriteItems(octx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
						{Put: &api.Put{TableName: api.Ptr(table), Item: itemOf(h, a, ia)}},
						{Put: &api.Put{TableName: api.Ptr(table), Item: itemOf(h, b, ib)}},
						{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr(table), Key: key(h, cc), ConditionExpression: api.Ptr("v = :old"),
							ExpressionAttributeValues: types.Values{":old": num(old)}}},
					}}, nil)
					oc, classified = r.classify(err), true
					o.Step = TxPut(a, b, cc, old, ia, ib, oc == done, oc == unknown)
					o.Desc = fmt.Sprintf("c%d txput %d %+v, %d %+v if %d=%d (%d)", c, a, ia, b, ib, cc, old, oc)
				case k < 100:
					perm := rng.Perm(K)
					a, b := perm[0], perm[1]
					d := int64(1 + rng.Intn(5))
					in := &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
						{Update: &api.Update{TableName: api.Ptr(table), Key: key(h, a), UpdateExpression: api.Ptr("ADD v :m"),
							ConditionExpression: api.Ptr("v >= :d"), ExpressionAttributeValues: types.Values{":m": num(-d), ":d": num(d)}}},
						{Update: &api.Update{TableName: api.Ptr(table), Key: key(h, b), UpdateExpression: api.Ptr("ADD v :d"),
							ExpressionAttributeValues: types.Values{":d": num(d)}}},
					}}
					if rng.Intn(2) == 0 {
						in.ClientRequestToken = api.Ptr(fmt.Sprintf("m-%d-%d-%d", h, c, n))
					}
					_, err = e.x.TransactWriteItems(octx, in, nil)
					oc, classified = r.classify(err), true
					o.Step = TxMove(a, b, d, oc == done, oc == unknown)
					o.Desc = fmt.Sprintf("c%d move %d from %d to %d (%d)", c, d, a, b, oc)
				default:
					// BatchWriteItem of 1 to K items; one call in eight puts
					// fillers after its first item, so that its items are
					// written by two group transactions.
					perm := rng.Perm(K)
					multi := rng.Intn(8) == 0
					nItems := 1 + rng.Intn(K)
					if multi {
						nItems = 2 + rng.Intn(K-1)
					}
					var reqs []api.WriteRequest
					for x, i := range perm[:nItems] {
						it := Item{V: val + int64(x), G: int8(rng.Intn(Groups))}
						reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: itemOf(h, i, it)}})
						batchItems = append(batchItems, i)
						batch = append(batch, Op[State]{Call: o.Call, Step: BatchPut(i, it), Desc: fmt.Sprintf("c%d batch put %d %+v", c, i, it)})
						if multi && x == 0 {
							for j := range fillerCount {
								fk := fillerKey(h, c, n, j)
								mu.Lock()
								fillers = append(fillers, fk)
								mu.Unlock()
								reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": fk["pk"], "pad": fillerPad}}})
							}
						}
					}
					r.st.batches.Add(1)
					if multi {
						r.st.multi.Add(1)
					}
					// One call in four: a real commit reported unknown with
					// the retry budget spent, the case of review finding C6
					// (such a group was returned in UnprocessedItems). The
					// fault is shared by the parallel histories: it lands on
					// this call's group only some of the time.
					if r.faults != nil && r.kind("budget") && r.kind("unknown") && rng.Intn(4) == 0 {
						r.faults.UnknownNext(1)
						octx = fdbx.WithRetryDeadline(ctx, time.Now())
						r.st.batchUnknown.Add(1)
					}
					var out *api.BatchWriteItemOutput
					out, err = e.eng.BatchWriteItem(octx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{table: reqs}})
					if err == nil {
						unprocessed = map[string]bool{}
						for tn, l := range out.UnprocessedItems {
							for _, wr := range l {
								if tn != table || wr.PutRequest == nil {
									r.t.Errorf("batch: unexpected unprocessed request %s %+v", tn, wr)
									continue
								}
								unprocessed[wr.PutRequest.Item["pk"].S] = true
							}
						}
					} else if pe, ok := protocol.AsError(err); ok {
						r.t.Errorf("batch: unexpected error %s: %v", pe.Name(), err)
					}
				}
				o.Return = r.tick()
				if batch != nil {
					// A successful call: its processed requests took effect
					// within the call, its unprocessed ones must not have.
					// A failed call: each request may have taken effect.
					r.st.write.Add(1)
					if err != nil {
						r.st.batchFailed.Add(1)
						r.st.unknown.Add(1)
					}
					for x, bo := range batch {
						i := batchItems[x]
						switch {
						case err != nil:
							bo.Return, bo.Desc = Unknown, bo.Desc+" ?"
						case unprocessed[pk(h, i)]:
							r.st.unprocessed.Add(1)
							continue
						default:
							bo.Return = o.Return
							last[i] = val + int64(x)
						}
						record(bo)
					}
					continue
				}
				if !write {
					r.st.reads.Add(1)
					if err != nil {
						r.st.dropped.Add(1) // a failed read observed nothing
						if pe, ok := protocol.AsError(err); ok && !strings.Contains(pe.Name(), "Conflict") && reasons(err) == nil {
							r.t.Errorf("read: %v", err)
						}
						continue
					}
					record(o)
					continue
				}
				r.st.write.Add(1)
				if !classified {
					oc = r.classify(err)
				}
				switch oc {
				case notApplied:
					r.st.dropped.Add(1)
					continue
				case refused:
					r.st.refused.Add(1)
				case unknown:
					r.st.unknown.Add(1)
					o.Return = Unknown
					o.Desc += " ?"
				}
				record(o)
			}
		}()
	}
	close(gate)
	wg.Wait()
	for _, fk := range fillers { // best effort: the test root is removed at the end
		_, _ = e.eng.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr(table), Key: fk})
	}
	return ops
}

// runHistories runs n histories, parallel at a time, and returns the
// number that are not linearizable.
func (r *run) runHistories(n, parallel, clients, perClient int, seed int64) int {
	ctx := context.Background()
	var bad atomic.Int64
	next := atomic.Int64{}
	var wg sync.WaitGroup
	for range parallel {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				h := int(next.Add(1)) - 1
				if h >= n || r.t.Failed() && !r.split {
					return
				}
				var before int64
				if r.faults != nil {
					before = r.faults.InjectedUnknown.Load() + r.faults.InjectedConflicts.Load() + r.faults.InjectedTimeouts.Load() + r.faults.InjectedRestarts.Load()
				}
				ops := r.history(ctx, h, clients, perClient, seed+int64(h)*1000)
				r.st.histories.Add(1)
				r.st.ops.Add(int64(len(ops)))
				if Overlapping(ops) {
					r.st.overlapping.Add(1)
				}
				if r.faults != nil && r.faults.InjectedUnknown.Load()+r.faults.InjectedConflicts.Load()+r.faults.InjectedTimeouts.Load()+r.faults.InjectedRestarts.Load() > before {
					r.st.withFault.Add(1) // a fault fired while this history ran (maybe in another one)
				}
				if !Check(ops, State{}) {
					if bad.Add(1) == 1 && !r.split {
						r.t.Errorf("history %d (seed %d) is not linearizable:\n%s", h, seed+int64(h)*1000, Describe(ops))
					}
				}
			}
		}()
	}
	wg.Wait()
	return int(bad.Load())
}

// TestLinearizableHistories runs LIN_HISTORIES (default 300; 10 000 for
// the P2 exit criterion) independent histories of LIN_CLIENTS (3)
// concurrent clients × LIN_OPS (6) operations on 3 items, LIN_PARALLEL (16)
// histories at a time, with injected faults (conflicts, commit_unknown_result,
// timeouts after commit, fresh transactions), and checks each one.
func TestLinearizableHistories(t *testing.T) {
	n := envInt("LIN_HISTORIES", 300)
	parallel, clients, perClient := envInt("LIN_PARALLEL", 16), envInt("LIN_CLIENTS", 3), envInt("LIN_OPS", 6)
	seed := int64(envInt("LIN_SEED", int(time.Now().UnixNano()%1_000_000_000)))
	e := newEnv(t)
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	r := &run{t: t, e: e, faults: f, putReturn: os.Getenv("LIN_PUT_RETURN")}
	if k := os.Getenv("LIN_FAULTS"); k != "" {
		r.kinds = map[string]bool{}
		for _, x := range strings.Split(k, ",") {
			r.kinds[x] = true
		}
	}
	start := time.Now()
	bad := r.runHistories(n, parallel, clients, perClient, seed)
	e.db.SetFaults(nil)
	st := &r.st
	t.Logf("seed %d: %d histories in %s, %d not linearizable; %d operations kept (%d reads, %d writes: %d refused by their condition, %d unknown, %d dropped); %d histories with overlapping operations, %d with a fault injected during the history; injected: unknown %d, conflicts %d, timeouts %d, restarts %d; marker hits %d; BatchWriteItem: %d calls (%d over two groups, %d with an unknown commit and a spent budget injected), %d failed, %d requests unprocessed",
		seed, st.histories.Load(), time.Since(start).Round(time.Millisecond), bad, st.ops.Load(), st.reads.Load(), st.write.Load(), st.refused.Load(), st.unknown.Load(), st.dropped.Load(),
		st.overlapping.Load(), st.withFault.Load(), f.InjectedUnknown.Load(), f.InjectedConflicts.Load(), f.InjectedTimeouts.Load(), f.InjectedRestarts.Load(), f.MarkerHits.Load(),
		st.batches.Load(), st.multi.Load(), st.batchUnknown.Load(), st.batchFailed.Load(), st.unprocessed.Load())
	if st.batches.Load() == 0 {
		t.Error("no BatchWriteItem in the histories")
	}
	if int(st.histories.Load()) != n && !t.Failed() {
		t.Errorf("%d histories run, want %d", st.histories.Load(), n)
	}
	if st.overlapping.Load() < st.histories.Load()*9/10 {
		t.Errorf("only %d of %d histories have concurrent operations", st.overlapping.Load(), st.histories.Load())
	}
}

// TestBatchFillersSpanGroups checks the premise of the BatchWriteItem calls
// with fillers: an item, the fillers, then two items are written by two
// transactions (the engine splits a call's writes into groups of at most
// batchTxBytes of items), the first item in the first, the others in the
// second.
func TestBatchFillersSpanGroups(t *testing.T) {
	e := newEnv(t)
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	defer e.db.SetFaults(nil)
	ctx := context.Background()
	reqs := []api.WriteRequest{{PutRequest: &api.PutRequest{Item: itemOf(0, 0, Item{V: 1})}}}
	for j := range fillerCount {
		reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: types.Item{"pk": fillerKey(0, 0, 0, j)["pk"], "pad": fillerPad}}})
	}
	reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: itemOf(0, 1, Item{V: 2})}},
		api.WriteRequest{PutRequest: &api.PutRequest{Item: itemOf(0, 2, Item{V: 3})}})
	before := f.Commits.Load()
	out, err := e.eng.BatchWriteItem(ctx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{table: reqs}})
	if err != nil || len(out.UnprocessedItems) != 0 {
		t.Fatalf("BatchWriteItem: %v, unprocessed %v", err, out)
	}
	if n := f.Commits.Load() - before; n != 2 {
		t.Errorf("a call with %d fillers of %d bytes committed in %d transactions, want 2", fillerCount, fillerBytes, n)
	}
}

// TestCheckerCatchesTornWrites is the negative control on real data: the
// two puts of a "transaction" are written one after the other, so
// TransactGetItems and GSI queries can see one without the other; the
// checker must find such histories.
func TestCheckerCatchesTornWrites(t *testing.T) {
	n := envInt("LIN_CONTROL_HISTORIES", 200)
	e := newEnv(t)
	r := &run{t: t, e: e, split: true}
	seed := time.Now().UnixNano() % 1_000_000_000
	bad := r.runHistories(n, 16, 4, 8, seed)
	t.Logf("seed %d: %d of %d histories with torn writes are not linearizable", seed, bad, n)
	if bad == 0 {
		t.Errorf("no violation found in %d histories with torn writes", n)
	}
}

// TestMarkerCost (LIN_MEASURE=1) measures blind PutItem throughput, 32
// clients, item of about 1 KB, alternating ReturnValues NONE and ALL_OLD.
// Since D20 both write an idempotency marker (ALL_OLD's holds the old
// item); before, NONE wrote none: the figures of both are in D20.
func TestMarkerCost(t *testing.T) {
	if os.Getenv("LIN_MEASURE") == "" {
		t.Skip("LIN_MEASURE not set")
	}
	e := newEnv(t)
	ctx := context.Background()
	pad := strings.Repeat("x", 1000)
	for pass := range 6 {
		rv := []string{"NONE", "ALL_OLD"}[pass%2]
		var n atomic.Int64
		deadline := time.Now().Add(10 * time.Second)
		var wg sync.WaitGroup
		for c := range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; time.Now().Before(deadline); i++ {
					it := types.Item{"pk": types.S(fmt.Sprintf("m%d-%d", c, i%500)), "v": num(int64(i)), "pad": types.S(pad), "g": num(0), "gk": types.S("m")}
					if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr(table), Item: it, ReturnValues: api.Ptr(api.ReturnValue(rv))}); err != nil {
						t.Error(err)
						return
					}
					n.Add(1)
				}
			}()
		}
		wg.Wait()
		t.Logf("pass %d %s: %.0f puts/s", pass, rv, float64(n.Load())/10)
	}
}
