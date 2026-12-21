package index_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// env is a catalog, an engine with the index hook, a job queue and a
// registry with the index handlers, on a private FDB root.
type env struct {
	db  *fdbx.DB
	cat *catalog.Catalog
	eng *engine.Engine
	q   *jobs.Queue
	reg *jobs.Registry
	mgr *index.Manager
}

func newEnv(t *testing.T) *env {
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
	eng.AddHook(index.Hook{})
	mgr := &index.Manager{Catalog: cat}
	cat.SetIndexHooks(mgr.CatalogHooks())
	reg := jobs.NewRegistry()
	mgr.Register(reg)
	return &env{db: db, cat: cat, eng: eng, q: q, reg: reg, mgr: mgr}
}

func (e *env) runJobs(t *testing.T) {
	t.Helper()
	r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "test"}
	for {
		n, err := r.RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
}

func decode(t *testing.T, body []byte, v any) {
	t.Helper()
	if err := protocol.Unmarshal(body, v); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (e *env) createTable(t *testing.T, body []byte) {
	t.Helper()
	var in api.CreateTableInput
	decode(t, body, &in)
	if _, err := e.cat.CreateTable(context.Background(), &in); err != nil {
		t.Fatal(err)
	}
}

func (e *env) table(t *testing.T, name string) *catalog.Table {
	t.Helper()
	tb, err := e.cat.Get(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func (e *env) call(ctx context.Context, op string, body []byte) (any, error) {
	switch op {
	case "PutItem":
		var in api.PutItemInput
		if err := protocol.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return e.eng.PutItem(ctx, &in)
	case "UpdateItem":
		var in api.UpdateItemInput
		if err := protocol.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return e.eng.UpdateItem(ctx, &in)
	case "DeleteItem":
		var in api.DeleteItemInput
		if err := protocol.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return e.eng.DeleteItem(ctx, &in)
	case "Query":
		var in api.QueryInput
		if err := protocol.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return e.eng.Query(ctx, &in)
	case "Scan":
		var in api.ScanInput
		if err := protocol.Unmarshal(body, &in); err != nil {
			return nil, err
		}
		return e.eng.Scan(ctx, &in)
	}
	panic(op)
}

// rawEntries returns the raw keys stored in the key space of ix.
func rawEntries(t *testing.T, db *fdbx.DB, tb *catalog.Table, ix *catalog.Index) map[string]bool {
	t.Helper()
	space := keys.LSISpace(tb.Prefix, ix.Num)
	if ix.Global {
		space = keys.GSISpace(tb.Prefix, ix.Num)
	}
	b, e := keys.ComponentRange(space)
	kvs, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) {
		return tr.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{}).GetSliceWithError()
	})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, kv := range kvs {
		if len(kv.Value) != 0 {
			t.Errorf("index %s: entry with a value", ix.Name)
		}
		out[string(kv.Key)] = true
	}
	return out
}

// allItems reads every item of the table (several transactions).
func allItems(t *testing.T, db *fdbx.DB, tb *catalog.Table) []types.Item {
	t.Helper()
	b, e := keys.SpaceRange(tb.Prefix, keys.TagItem)
	var out []types.Item
	for {
		res, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) (engine.ScanResult, error) {
			var page []types.Item
			r, err := engine.ScanItems(tr, tb, engine.RangeOptions{Begin: b, End: e, Limit: 1000}, func(r engine.ItemRecord) (bool, error) {
				page = append(page, r.Item)
				return true, nil
			})
			if err == nil {
				out = append(out, page...)
			}
			return r, err
		})
		if err != nil {
			t.Fatal(err)
		}
		if !res.More {
			return out
		}
		b = res.ResumeBegin
	}
}

// expectedEntries computes the entries of ix from a full table scan.
func expectedEntries(t *testing.T, tb *catalog.Table, ix *catalog.Index, items []types.Item) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	for _, it := range items {
		k, ok, err := index.EntryKey(tb, ix, it)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			out[string(k)] = true
		}
	}
	return out
}

// checkIndexes compares, for every maintained index of the table, the raw
// entries with the entries computed from a full scan, both ways. The items
// and the entries are read in one transaction (a write cancelled by its
// context may still commit after the writers stopped).
func checkIndexes(t *testing.T, db *fdbx.DB, tb *catalog.Table) {
	t.Helper()
	type view struct {
		items   []types.Item
		entries map[string]map[string]bool
	}
	v, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) (view, error) {
		v := view{entries: map[string]map[string]bool{}}
		b, e := keys.SpaceRange(tb.Prefix, keys.TagItem)
		_, err := engine.ScanItems(tr, tb, engine.RangeOptions{Begin: b, End: e}, func(r engine.ItemRecord) (bool, error) {
			v.items = append(v.items, r.Item)
			return true, nil
		})
		if err != nil {
			return v, err
		}
		for _, ix := range tb.Indexes() {
			space := keys.LSISpace(tb.Prefix, ix.Num)
			if ix.Global {
				space = keys.GSISpace(tb.Prefix, ix.Num)
			}
			b, e := keys.ComponentRange(space)
			kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{}).GetSliceWithError()
			if err != nil {
				return v, err
			}
			m := map[string]bool{}
			for _, kv := range kvs {
				m[string(kv.Key)] = true
			}
			v.entries[ix.Name] = m
		}
		return v, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, ix := range tb.Indexes() {
		if !index.Maintained(ix) {
			continue
		}
		got, want := v.entries[ix.Name], expectedEntries(t, tb, ix, v.items)
		for k := range got {
			if !want[k] {
				t.Errorf("index %s: stale entry %x", ix.Name, k)
			}
		}
		for k := range want {
			if !got[k] {
				t.Errorf("index %s: missing entry %x", ix.Name, k)
			}
		}
	}
}
