package index_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

func fill(t *testing.T, e *env, n int) {
	t.Helper()
	for i := range n {
		put(t, e, fmt.Sprintf(`{"pk":{"S":"p%d"},"sk":{"S":"s%03d"},"l":{"N":"%d"},"g":{"S":"G%d"},"r":{"N":"%d"},"v":{"S":"v"}}`, i%7, i, i, i%5, i))
	}
}

// Abort removes a GSI whose backfill FAILED: descriptor, key space,
// attribute definitions; the job is ABORTED; the table takes writes and
// a new GSI of the same name can be created and filled.
func TestAbortCreatingGSI(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.mgr.Segments = 2
	e.createTable(t, []byte(baseTable))
	fill(t, e, 30)
	createGSI(t, e, "base", "gix", true)
	// A broken worker fails the backfill.
	broken := jobs.NewRegistry()
	broken.Register(index.KindBackfill, jobs.Handler{MaxFailures: 1, Step: func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
		return jobs.Step{}, errors.New("boom")
	}})
	r := &jobs.Runner{Queue: e.q, Registry: broken, Owner: "broken"}
	_, _ = r.RunOnce(ctx)
	list, _ := e.q.List(ctx)
	if len(list) != 1 || list[0].Status != jobs.StatusFailed {
		t.Fatalf("jobs %+v", list)
	}
	put(t, e, `{"pk":{"S":"new"},"sk":{"S":"x"},"g":{"S":"G9"},"r":{"N":"1"}}`) // maintained while CREATING
	tb := e.table(t, "base")
	ix := tb.Index("gix")
	if ix.Status != catalog.StatusCreating || len(rawEntries(t, e.db, tb, ix)) == 0 {
		t.Fatalf("gix %+v", ix)
	}

	if _, err := index.Abort(ctx, e.cat, e.q, "base", "byl"); err != nil {
		t.Fatalf("abort of an LSI name: %v", err) // not a GSI: nothing to do
	}
	removed, err := index.Abort(ctx, e.cat, e.q, "base", "gix")
	if err != nil || removed == nil || removed.Num != ix.Num {
		t.Fatalf("abort: %+v %v", removed, err)
	}
	after := e.table(t, "base")
	if after.Index("gix") != nil {
		t.Fatal("gix still in the descriptor")
	}
	if n := len(rawEntries(t, e.db, tb, ix)); n != 0 {
		t.Fatalf("%d entries left", n)
	}
	for _, a := range after.AttributeDefinitions {
		if a.Name == "g" || a.Name == "r" {
			t.Fatalf("attribute definition %s kept", a.Name)
		}
	}
	if j, _ := e.q.Get(ctx, list[0].ID); j.Status != jobs.StatusAborted {
		t.Fatalf("job %s", j.Status)
	}
	if again, err := index.Abort(ctx, e.cat, e.q, "base", "gix"); again != nil || err != nil {
		t.Fatalf("second abort: %+v %v", again, err)
	}
	put(t, e, `{"pk":{"S":"new2"},"sk":{"S":"x"},"g":{"S":"G9"}}`)

	// Same name again: a new index (new Num), filled and ACTIVE.
	createGSI(t, e, "base", "gix", true)
	e.runJobs(t)
	tb = e.table(t, "base")
	nix := tb.Index("gix")
	if nix.Status != catalog.StatusActive || nix.Num == ix.Num {
		t.Fatalf("new gix %+v", nix)
	}
	rep, err := index.Check(ctx, e.cat, "base", "gix", index.CheckOptions{})
	if err != nil || !rep.Consistent() || rep.Entries != 31 {
		t.Fatalf("check of the new gix: %+v %v", rep, err)
	}
	if _, err := index.Abort(ctx, e.cat, e.q, "base", "gix"); !errors.Is(err, index.ErrIndexActive) {
		t.Fatalf("abort of an ACTIVE GSI: %v", err)
	}
}

// Check finds missing and orphan entries of a GSI and of an LSI, repairs
// them, and finds nothing afterwards.
func TestCheckAndRepair(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.mgr.Segments = 2
	e.createTable(t, []byte(baseTable))
	fill(t, e, 40)
	createGSI(t, e, "base", "gix", true)
	e.runJobs(t)
	tb := e.table(t, "base")
	gix, lsi := tb.Index("gix"), tb.Index("byl")
	for _, name := range []string{"gix", "byl"} {
		rep, err := index.Check(ctx, e.cat, "base", name, index.CheckOptions{Batch: 7})
		if err != nil || !rep.Consistent() || rep.Items != 40 || rep.Entries != 40 {
			t.Fatalf("check %s before damage: %+v %v", name, rep, err)
		}
	}

	// Damage: two GSI entries removed, one entry for an item that does not
	// exist, one entry with a stale key (item p1/s001 with g=OLD), an LSI
	// entry removed and garbage in the LSI space.
	item := func(i int) types.Item {
		return types.Item{"pk": types.S(fmt.Sprintf("p%d", i%7)), "sk": types.S(fmt.Sprintf("s%03d", i)), "l": types.N(fmt.Sprint(i)),
			"g": types.S(fmt.Sprintf("G%d", i%5)), "r": types.N(fmt.Sprint(i))}
	}
	key := func(ix *catalog.Index, it types.Item) []byte {
		k, ok, err := index.EntryKey(tb, ix, it)
		if err != nil || !ok {
			t.Fatalf("entry key: %v %v", ok, err)
		}
		return k
	}
	ghost := item(1000)
	stale := item(1)
	stale["g"] = types.S("OLD")
	_, err := fdbx.Run(ctx, e.db, func(tr fdb.Transaction) (struct{}, error) {
		tr.Clear(fdb.Key(key(gix, item(3))))
		tr.Clear(fdb.Key(key(gix, item(4))))
		tr.Set(fdb.Key(key(gix, ghost)), nil)
		tr.Set(fdb.Key(key(gix, stale)), nil)
		tr.Clear(fdb.Key(key(lsi, item(5))))
		tr.Set(fdb.Key(append(keys.LSISpace(tb.Prefix, lsi.Num), 0xfe, 0x01)), nil)
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	rep, err := index.Check(ctx, e.cat, "base", "gix", index.CheckOptions{Batch: 7})
	if err != nil || rep.Missing != 2 || rep.Orphans != 2 || rep.Repaired != 0 || len(rep.Samples) != 4 {
		t.Fatalf("check gix: %+v %v", rep, err)
	}
	reasons := map[string]int{}
	for _, f := range rep.Samples {
		reasons[f.Kind+"/"+f.Reason]++
	}
	if reasons["orphan/no item"] != 1 || reasons["orphan/other entry key"] != 1 || reasons["missing/"] != 2 {
		t.Fatalf("findings %v", reasons)
	}
	rep, err = index.Check(ctx, e.cat, "base", "byl", index.CheckOptions{})
	if err != nil || rep.Missing != 1 || rep.Orphans != 1 || rep.Samples[0].Reason != "undecodable" {
		t.Fatalf("check byl: %+v %v", rep, err)
	}

	for _, name := range []string{"gix", "byl"} {
		rep, err := index.Check(ctx, e.cat, "base", name, index.CheckOptions{Repair: true, Batch: 7})
		if err != nil || rep.Repaired != rep.Missing+rep.Orphans || rep.Repaired == 0 {
			t.Fatalf("repair %s: %+v %v", name, rep, err)
		}
		rep, err = index.Check(ctx, e.cat, "base", name, index.CheckOptions{})
		if err != nil || !rep.Consistent() || rep.Entries != 40 {
			t.Fatalf("check %s after repair: %+v %v", name, rep, err)
		}
	}
	if _, err := index.Check(ctx, e.cat, "base", "nope", index.CheckOptions{}); err == nil {
		t.Fatal("check of an unknown index")
	}
}

// Check on a table under concurrent writes (key changes, deletes) reports
// nothing: each verdict is made within one transaction.
func TestCheckUnderWrites(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	e.mgr.Segments = 2
	e.createTable(t, []byte(baseTable))
	fill(t, e, 60)
	createGSI(t, e, "base", "gix", true)
	e.runJobs(t)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				i := (n*4 + w) % 60
				if n%5 == 4 {
					_, _ = e.call(ctx, "DeleteItem", fmt.Appendf(nil, `{"TableName":"base","Key":{"pk":{"S":"p%d"},"sk":{"S":"s%03d"}}}`, i%7, i))
					continue
				}
				_, _ = e.call(ctx, "PutItem", fmt.Appendf(nil, `{"TableName":"base","Item":{"pk":{"S":"p%d"},"sk":{"S":"s%03d"},"g":{"S":"W%d"},"r":{"N":"%d"}}}`, i%7, i, n%9, n))
			}
		}()
	}
	for range 5 {
		rep, err := index.Check(ctx, e.cat, "base", "gix", index.CheckOptions{Batch: 5})
		if err != nil || !rep.Consistent() {
			close(stop)
			wg.Wait()
			t.Fatalf("check under writes: %+v %v", rep, err)
		}
	}
	close(stop)
	wg.Wait()
}
