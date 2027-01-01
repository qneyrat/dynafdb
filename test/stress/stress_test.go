// Package stress cross-checks, under faults, schema changes and two
// processes (two catalogs, so two descriptor caches), the answers given to
// the clients with the table, its indexes, its counters, its stream and an
// on-demand backup taken meanwhile.
package stress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"os"
	"sort"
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
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/types"
)

func p[T any](v T) *T { return &v }

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

type status int

const (
	applied status = iota + 1
	notApplied
	unknown
)

type write struct {
	id   string // op attribute written ("" for a delete)
	key  string
	st   status
	old  string     // for an applied write with ReturnValues ALL_OLD: the op id replaced
	hasO bool       // old is known ("" = no item)
	new  types.Item // for an applied update with ALL_NEW
	desc string
}

type proc struct {
	cat *catalog.Catalog
	eng *engine.Engine
	srv *server.Server
	reg *jobs.Registry
	str *streams.Service
}

func newProc(t *testing.T, db *fdbx.DB, q *jobs.Queue) *proc {
	t.Helper()
	ctx := context.Background()
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	eng := engine.New(cat)
	reg := jobs.NewRegistry()
	cfg := streams.Config{Shards: 2, SplitThreshold: -1}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Jobs: reg, Streams: cfg}, cat, eng)
	if err != nil {
		t.Fatal(err)
	}
	str, err := streams.New(ctx, cat, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &proc{cat, eng, srv, reg, str}
}

const tbl = "stress"

func s(v string) types.AV { return types.S(v) }

func keyOf(k string) types.Item {
	a, b, _ := strings.Cut(k, "/")
	return types.Item{"pk": s(a), "sk": s(b)}
}
func keyStr(it types.Item) string { return it["pk"].S + "/" + it["sk"].S }

func TestStress(t *testing.T) {
	rounds := envInt("STRESS_ROUNDS", 2)
	for r := range rounds {
		seed := int64(envInt("STRESS_SEED", int(time.Now().UnixNano()%1e9))) + int64(r)
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { stress(t, seed, envInt("STRESS_TOGGLE", r%2) == 1) })
	}
}

func stress(t *testing.T, seed int64, toggle bool) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	q, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	ps := []*proc{newProc(t, db, q), newProc(t, db, q)}
	st := api.ScalarAttributeType("S")
	nt := api.ScalarAttributeType("N")
	h, rg := api.KeyType("HASH"), api.KeyType("RANGE")
	all := &api.Projection{ProjectionType: p(api.ProjectionTypeAll)}
	_, err = ps[0].cat.CreateTable(ctx, &api.CreateTableInput{TableName: p(tbl), BillingMode: p(api.BillingModePayPerRequest),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: p("pk"), AttributeType: &st}, {AttributeName: p("sk"), AttributeType: &st},
			{AttributeName: p("l"), AttributeType: &nt}, {AttributeName: p("g"), AttributeType: &st}},
		KeySchema: []api.KeySchemaElement{{AttributeName: p("pk"), KeyType: &h}, {AttributeName: p("sk"), KeyType: &rg}},
		LocalSecondaryIndexes: []api.LocalSecondaryIndex{{IndexName: p("lix"), Projection: all,
			KeySchema: []api.KeySchemaElement{{AttributeName: p("pk"), KeyType: &h}, {AttributeName: p("l"), KeyType: &rg}}}},
		GlobalSecondaryIndexes: []api.GlobalSecondaryIndex{{IndexName: p("gix"), Projection: all,
			KeySchema: []api.KeySchemaElement{{AttributeName: p("g"), KeyType: &h}, {AttributeName: p("l"), KeyType: &rg}}}},
		StreamSpecification: &api.StreamSpecification{StreamEnabled: p(true), StreamViewType: p(api.StreamViewType("NEW_AND_OLD_IMAGES"))},
	})
	if err != nil {
		t.Fatal(err)
	}
	f := &fdbx.Faults{}
	db.SetFaults(f)

	var (
		mu     sync.Mutex
		writes []write
		stop   atomic.Bool
		wg     sync.WaitGroup
		nextID atomic.Int64
		pads   = []int{0, 0, 0, 50, 100_000, 350_000}
	)
	rec := func(w write) { mu.Lock(); writes = append(writes, w); mu.Unlock() }
	classify := func(err error, desc string) status {
		if err == nil {
			return applied
		}
		if pe, ok := protocol.AsError(err); ok {
			if pe.Name() != "ConditionalCheckFailedException" {
				t.Errorf("%s: %v", desc, err)
			}
			return notApplied
		}
		var re *fdbx.RetryError
		if !errors.As(err, &re) {
			t.Errorf("%s: %v", desc, err)
		}
		return unknown
	}
	for c := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed*100 + int64(c)))
			key := func() string { return fmt.Sprintf("p%d/s%d", rng.Intn(4), rng.Intn(4)) }
			attrs := func(it types.Item) {
				if rng.Intn(3) > 0 {
					it["g"] = s(fmt.Sprintf("g%d", rng.Intn(3)))
				}
				if rng.Intn(3) > 0 {
					it["l"] = types.N(strconv.Itoa(rng.Intn(5)))
				}
				if rng.Intn(3) > 0 {
					it["g2"] = s(fmt.Sprintf("h%d", rng.Intn(3)))
				}
				if n := pads[rng.Intn(len(pads))]; n > 0 {
					it["filler"] = s(strings.Repeat("x", n))
				}
			}
			for !stop.Load() {
				e := ps[rng.Intn(2)].eng
				switch x := rng.Intn(100); {
				case x < 6:
					f.UnknownNext(1)
				case x < 9:
					f.ConflictNext(1)
				case x < 11:
					f.TimeoutAfterCommitNext(1)
				case x < 13:
					f.RestartNext(1)
				}
				octx := ctx
				if rng.Intn(100) < 5 {
					octx = fdbx.WithRetryDeadline(ctx, time.Now())
				}
				id := fmt.Sprintf("w%d", nextID.Add(1))
				k := key()
				switch x := rng.Intn(10); {
				case x < 3: // put, returning the old item
					it := keyOf(k)
					it["op"] = s(id)
					attrs(it)
					out, err := e.PutItem(octx, &api.PutItemInput{TableName: p(tbl), Item: it, ReturnValues: p(api.ReturnValueAllOld)})
					w := write{id: id, key: k, desc: "put"}
					if w.st = classify(err, "put"); err == nil {
						w.old, w.hasO = out.Attributes["op"].S, true
					}
					rec(w)
				case x < 6: // update
					expr, vals := "SET #o = :id ADD n :one", types.Values{":id": s(id), ":one": types.N("1")}
					names := map[string]string{"#o": "op"}
					switch rng.Intn(4) {
					case 0:
						expr = "SET #o = :id, g = :g, g2 = :g ADD n :one"
						vals[":g"] = s(fmt.Sprintf("g%d", rng.Intn(3)))
					case 1:
						expr = "SET #o = :id REMOVE g, l, filler ADD n :one"
					case 2:
						expr = "SET #o = :id ADD n :one, l :one"
					}
					in := &api.UpdateItemInput{TableName: p(tbl), Key: keyOf(k), UpdateExpression: &expr, ExpressionAttributeValues: vals,
						ExpressionAttributeNames: names, ReturnValues: p(api.ReturnValueAllNew)}
					if rng.Intn(4) == 0 {
						in.ConditionExpression = p("attribute_exists(g)")
					}
					out, err := e.UpdateItem(octx, in)
					w := write{id: id, key: k, desc: "update"}
					if w.st = classify(err, "update"); err == nil {
						w.new = out.Attributes
					}
					rec(w)
				case x < 7: // delete
					out, err := e.DeleteItem(octx, &api.DeleteItemInput{TableName: p(tbl), Key: keyOf(k), ReturnValues: p(api.ReturnValueAllOld)})
					w := write{key: k, desc: "delete"}
					if w.st = classify(err, "delete"); err == nil {
						w.old, w.hasO = out.Attributes["op"].S, true
					}
					rec(w)
				default: // batch
					var reqs []api.WriteRequest
					var ws []write
					seen := map[string]bool{}
					for range 1 + rng.Intn(10) {
						k := key()
						if seen[k] {
							continue
						}
						seen[k] = true
						if rng.Intn(4) == 0 {
							reqs = append(reqs, api.WriteRequest{DeleteRequest: &api.DeleteRequest{Key: keyOf(k)}})
							ws = append(ws, write{key: k, desc: "batch delete"})
							continue
						}
						id := fmt.Sprintf("w%d", nextID.Add(1))
						it := keyOf(k)
						it["op"] = s(id)
						attrs(it)
						reqs = append(reqs, api.WriteRequest{PutRequest: &api.PutRequest{Item: it}})
						ws = append(ws, write{id: id, key: k, desc: "batch put"})
					}
					out, err := e.BatchWriteItem(octx, &api.BatchWriteItemInput{RequestItems: map[string][]api.WriteRequest{tbl: reqs}})
					un := map[string]bool{}
					if err == nil {
						for _, r := range out.UnprocessedItems[tbl] {
							if r.PutRequest != nil {
								un[keyStr(r.PutRequest.Item)] = true
							} else {
								un[keyStr(r.DeleteRequest.Key)] = true
							}
						}
					}
					cst := classify(err, "batch")
					for _, w := range ws {
						w.st = cst
						if un[w.key] {
							w.st = notApplied
						}
						rec(w)
					}
				}
			}
		}()
	}

	// Jobs, with the handlers of the first process.
	rctx, cancelRunner := context.WithCancel(ctx)
	runnerDone := make(chan struct{})
	go func() {
		defer close(runnerDone)
		r := &jobs.Runner{Queue: q, Registry: ps[0].reg, Owner: "w", Concurrency: 4, Poll: 20 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
		_ = r.Run(rctx)
	}()

	// Schema changes, from the other process.
	admin := ps[1]
	waitIndex := func(want string) bool {
		for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			d, err := admin.cat.DescribeTable(ctx, &api.DescribeTableInput{TableName: p(tbl)})
			if err != nil {
				t.Errorf("describe: %v", err)
				return false
			}
			got := ""
			for _, g := range d.Table.GlobalSecondaryIndexes {
				if *g.IndexName == "hix" {
					got = string(*g.IndexStatus)
				}
			}
			if got == want {
				return true
			}
		}
		t.Errorf("index hix never %q", want)
		return false
	}
	var arn string
	deadline := time.Now().Add(time.Duration(envInt("STRESS_SECONDS", 3)) * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if _, err := admin.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: p(tbl),
			AttributeDefinitions: []api.AttributeDefinition{{AttributeName: p("g2"), AttributeType: &st}, {AttributeName: p("op"), AttributeType: &st}},
			GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{IndexName: p("hix"), Projection: all,
				KeySchema: []api.KeySchemaElement{{AttributeName: p("g2"), KeyType: &h}, {AttributeName: p("op"), KeyType: &rg}}}}}}); err != nil {
			t.Errorf("create hix: %v", err)
			break
		}
		if i == 2 {
			b, err := ps[0].srv.Backup().CreateBackup(ctx, &api.CreateBackupInput{TableName: p(tbl), BackupName: p("bk-stress")})
			if err != nil {
				t.Errorf("backup: %v", err)
			} else {
				arn = *b.BackupDetails.BackupArn
			}
		}
		if !waitIndex("ACTIVE") {
			break
		}
		if i < 4 {
			if err := admin.str.Split(ctx, tbl); err != nil && !errors.Is(err, streams.ErrNoStream) {
				t.Errorf("split: %v", err)
			}
		}
		if toggle {
			if _, err := admin.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: p(tbl), StreamSpecification: &api.StreamSpecification{StreamEnabled: p(false)}}); err != nil {
				t.Errorf("disable: %v", err)
			}
			time.Sleep(30 * time.Millisecond)
			if _, err := admin.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: p(tbl), StreamSpecification: &api.StreamSpecification{StreamEnabled: p(true), StreamViewType: p(api.StreamViewType("NEW_AND_OLD_IMAGES"))}}); err != nil {
				t.Errorf("enable: %v", err)
			}
		}
		if err := check(ctx, admin.cat, "hix"); err != nil {
			t.Error(err)
		}
		if time.Now().After(deadline) {
			break
		}
		if _, err := admin.cat.UpdateTable(ctx, &api.UpdateTableInput{TableName: p(tbl),
			GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Delete: &api.DeleteGlobalSecondaryIndexAction{IndexName: p("hix")}}}}); err != nil {
			t.Errorf("delete hix: %v", err)
			break
		}
		if !waitIndex("") {
			break
		}
	}
	stop.Store(true)
	wg.Wait()
	db.SetFaults(nil)
	for _, ix := range []string{"lix", "gix", "hix"} {
		if err := check(ctx, admin.cat, ix); err != nil && !strings.Contains(err.Error(), "has no index") {
			t.Error(err)
		}
	}

	// The table and its counters.
	table := scan(t, ps[0].eng, tbl)
	var size int64
	for _, it := range table {
		size += int64(types.ItemSize(it))
	}
	d, err := ps[0].cat.DescribeTable(ctx, &api.DescribeTableInput{TableName: p(tbl)})
	if err != nil {
		t.Fatal(err)
	}
	if *d.Table.ItemCount != int64(len(table)) || *d.Table.TableSizeBytes != size {
		t.Errorf("counters %d items %d bytes, table %d items %d bytes", *d.Table.ItemCount, *d.Table.TableSizeBytes, len(table), size)
	}

	// The stream: every item's records chain, each write appears as answered.
	byLabel := readStreams(t, ps[0])
	landed := map[string]int{} // op id -> records whose NewImage has it and OldImage has not
	newOf := map[string]types.Item{}
	prevOf := map[string]string{}
	removed := map[string]int{} // op id -> REMOVE records of it
	type version struct{ seq, op string }
	chains := map[string][]version{}
	n := 0
	for li, recs := range byLabel {
		last := map[string]*api.StreamRecord{}
		for i := range recs {
			r := recs[i].Dynamodb
			n++
			k := keyStr(r.Keys)
			oldOp, newOp := r.OldImage["op"].S, r.NewImage["op"].S
			if prev := last[k]; prev != nil && !types.EqualItems(prev.NewImage, r.OldImage) {
				t.Errorf("stream %d, item %s: a record's old image (%s) is not the previous record's new image (%s)", li, k, oldOp, prev.NewImage["op"].S)
			} else if prev == nil && li == 0 && r.OldImage != nil {
				t.Errorf("item %s: first record has an old image", k)
			}
			last[k] = r
			if r.NewImage != nil {
				landed[newOp]++
				newOf[newOp], prevOf[newOp] = r.NewImage, oldOp
			} else {
				removed[oldOp]++
			}
			chains[k] = append(chains[k], version{*r.SequenceNumber, newOp})
		}
		if li == len(byLabel)-1 {
			for k, r := range last {
				if !types.EqualItems(r.NewImage, table[k]) {
					t.Errorf("item %s: last record holds op %q, the table %q", k, r.NewImage["op"].S, table[k]["op"].S)
				}
			}
		}
	}
	counts := map[status]int{}
	for _, w := range writes {
		counts[w.st]++
		if w.id == "" {
			if w.st == applied && w.hasO && w.old != "" && removed[w.old] != 1 && !(toggle && removed[w.old] == 0) {
				t.Errorf("%s of %s answered old op %s: %d REMOVE records of it", w.desc, w.key, w.old, removed[w.old])
			}
			continue
		}
		switch c := landed[w.id]; {
		case c > 1:
			t.Errorf("%s %s of %s applied %d times", w.desc, w.id, w.key, c)
		case w.st == applied && c == 0 && !toggle:
			t.Errorf("%s %s of %s acknowledged, never written", w.desc, w.id, w.key)
		case w.st == notApplied && c == 1:
			t.Errorf("%s %s of %s answered as not applied, and written", w.desc, w.id, w.key)
		case w.st == applied && c == 1 && w.hasO && prevOf[w.id] != w.old:
			t.Errorf("%s %s of %s answered old op %q, the stream says %q", w.desc, w.id, w.key, w.old, prevOf[w.id])
		case w.st == applied && c == 1 && w.new != nil && !types.EqualItems(w.new, newOf[w.id]):
			t.Errorf("%s %s of %s: ALL_NEW differs from what was committed", w.desc, w.id, w.key)
		}
	}
	t.Logf("toggle %v: %d writes (%d applied, %d not, %d unknown), %d records in %d streams, %d items; injected unknown %d timeouts %d conflicts %d restarts %d, marker hits %d",
		toggle, len(writes), counts[applied], counts[notApplied], counts[unknown], n, len(byLabel), len(table),
		f.InjectedUnknown.Load(), f.InjectedTimeouts.Load(), f.InjectedConflicts.Load(), f.InjectedRestarts.Load(), f.MarkerHits.Load())

	// The backup is the table at one version: there is a sequence number at
	// which every item's chain gives the restored item.
	if arn != "" && !toggle {
		backupCheck(t, ps[0], arn, func(k string, got types.Item) (ivs [][2]string) {
			prev := version{"", ""}
			ch := append(append([]version{}, chains[k]...), version{"~", "end"})
			for _, v := range ch {
				if prev.op == got["op"].S {
					ivs = append(ivs, [2]string{prev.seq, v.seq})
				}
				prev = v
			}
			return ivs
		})
	}
	cancelRunner()
	<-runnerDone
}

func check(ctx context.Context, cat *catalog.Catalog, name string) error {
	r, err := index.Check(ctx, cat, tbl, name, index.CheckOptions{})
	if err != nil {
		return err
	}
	if !r.Consistent() {
		return fmt.Errorf("index %s: %+v", name, r)
	}
	return nil
}

func scan(t *testing.T, e *engine.Engine, name string) map[string]types.Item {
	t.Helper()
	out := map[string]types.Item{}
	var start types.Item
	for {
		r, err := e.Scan(context.Background(), &api.ScanInput{TableName: p(name), ExclusiveStartKey: start, ConsistentRead: p(true)})
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range r.Items {
			out[keyStr(it)] = it
		}
		if start = r.LastEvaluatedKey; start == nil {
			return out
		}
	}
}

// readStreams returns the records of every stream of the table, oldest
// stream first, each in sequence order.
func readStreams(t *testing.T, pr *proc) [][]api.Record {
	t.Helper()
	ctx := context.Background()
	ls, err := pr.str.ListStreams(ctx, &api.ListStreamsInput{TableName: p(tbl)})
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(ls.Streams, func(i, j int) bool { return *ls.Streams[i].StreamLabel < *ls.Streams[j].StreamLabel })
	var out [][]api.Record
	for _, x := range ls.Streams {
		var recs []api.Record
		var start *string
		for {
			d, err := pr.str.DescribeStream(ctx, &api.DescribeStreamInput{StreamArn: x.StreamArn, ExclusiveStartShardId: start})
			if err != nil {
				t.Fatal(err)
			}
			for _, sh := range d.StreamDescription.Shards {
				it, err := pr.str.GetShardIterator(ctx, &api.GetShardIteratorInput{StreamArn: x.StreamArn, ShardId: sh.ShardId, ShardIteratorType: p(api.ShardIteratorType("TRIM_HORIZON"))})
				if err != nil {
					t.Fatal(err)
				}
				for next := it.ShardIterator; next != nil; {
					r, err := pr.str.GetRecords(ctx, &api.GetRecordsInput{ShardIterator: next})
					if err != nil {
						t.Fatal(err)
					}
					recs = append(recs, r.Records...)
					next = r.NextShardIterator
					if len(r.Records) == 0 {
						break
					}
				}
			}
			if start = d.StreamDescription.LastEvaluatedShardId; start == nil {
				break
			}
		}
		sort.Slice(recs, func(i, j int) bool { return *recs[i].Dynamodb.SequenceNumber < *recs[j].Dynamodb.SequenceNumber })
		out = append(out, recs)
	}
	return out
}

func backupCheck(t *testing.T, pr *proc, arn string, intervals func(k string, got types.Item) [][2]string) {
	t.Helper()
	ctx := context.Background()
	for end := time.Now().Add(60 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		d, err := pr.srv.Backup().DescribeBackup(ctx, &api.DescribeBackupInput{BackupArn: p(arn)})
		if err != nil {
			t.Error(err)
			return
		}
		if *d.BackupDescription.BackupDetails.BackupStatus == "AVAILABLE" {
			break
		}
		if time.Now().After(end) {
			t.Error("backup never AVAILABLE")
			return
		}
	}
	if _, err := pr.srv.Backup().RestoreTableFromBackup(ctx, &api.RestoreTableFromBackupInput{BackupArn: p(arn), TargetTableName: p("restored")}); err != nil {
		t.Error(err)
		return
	}
	for end := time.Now().Add(60 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		d, err := pr.cat.DescribeTable(ctx, &api.DescribeTableInput{TableName: p("restored")})
		if err != nil {
			t.Error(err)
			return
		}
		if *d.Table.TableStatus == "ACTIVE" {
			break
		}
		if time.Now().After(end) {
			t.Error("restored table never ACTIVE")
			return
		}
	}
	got := scan(t, pr.eng, "restored")
	perKey := map[string][][2]string{}
	var cands []string
	for a := range 4 {
		for b := range 4 {
			k := fmt.Sprintf("p%d/s%d", a, b)
			perKey[k] = intervals(k, got[k])
			if len(perKey[k]) == 0 {
				t.Errorf("backup: item %s holds op %q, which it never held", k, got[k]["op"].S)
			}
			for _, iv := range perKey[k] {
				cands = append(cands, iv[0])
			}
		}
	}
	best, bestN := "", -1
	for _, c := range cands { // the cut, if any, is the start of one interval
		n := 0
		for _, ivs := range perKey {
			for _, iv := range ivs {
				if iv[0] <= c && c < iv[1] {
					n++
					break
				}
			}
		}
		if n > bestN {
			best, bestN = c, n
		}
	}
	if bestN != len(perKey) {
		t.Errorf("backup: no version of the table gives the restored items (best %s: %d of %d items)", best, bestN, len(perKey))
	}
	t.Logf("backup: %d items, cut at %s", len(got), best)
}
