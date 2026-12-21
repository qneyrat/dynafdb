package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	ikeys "github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/ttl"
	"github.com/qneyrat/dynafdb/internal/types"
)

// cell is one cell under a private parent directory of the test root,
// wired like a server: catalog with job queue, engine with the index and
// TTL hooks.
type cell struct {
	db  *fdbx.DB
	cat *catalog.Catalog
	eng *engine.Engine
	q   *jobs.Queue
	reg *jobs.Registry
}

func openCell(t *testing.T, root *fdbx.DB, parent []string, name string) *cell {
	t.Helper()
	ctx := context.Background()
	db, err := fdbx.OpenRoot(ctx, root.FDB, append(append([]string(nil), parent...), name))
	if err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.New(ctx, db, catalog.Config{})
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
	mgr := &index.Manager{Catalog: cat, Segments: 2}
	cat.SetIndexHooks(mgr.CatalogHooks())
	reg := jobs.NewRegistry()
	mgr.Register(reg)
	svc, err := ttl.New(ctx, eng, ttl.Config{InlineItems: 1})
	if err != nil {
		t.Fatal(err)
	}
	eng.AddHook(svc.Hook())
	reg.Register(ttl.KindBackfill, svc.BackfillHandler())
	return &cell{db: db, cat: cat, eng: eng, q: q, reg: reg}
}

func (c *cell) createTable(t *testing.T, name string) {
	t.Helper()
	_, err := c.cat.CreateTable(context.Background(), &api.CreateTableInput{
		TableName:            api.Ptr(name),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
		BillingMode:          api.Ptr(api.BillingModePayPerRequest),
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		_, err := c.eng.PutItem(context.Background(), &api.PutItemInput{TableName: api.Ptr(name), Item: types.Item{
			"pk": types.S(fmt.Sprint(i)), "g": types.S(fmt.Sprintf("G%d", i%3)), "exp": types.N("4000000000")}})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func (c *cell) createGSI(t *testing.T, table, name string) {
	t.Helper()
	_, err := c.cat.UpdateTable(context.Background(), &api.UpdateTableInput{
		TableName:            api.Ptr(table),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("g"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		GlobalSecondaryIndexUpdates: []api.GlobalSecondaryIndexUpdate{{Create: &api.CreateGlobalSecondaryIndexAction{
			IndexName:  api.Ptr(name),
			KeySchema:  []api.KeySchemaElement{{AttributeName: api.Ptr("g"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			Projection: &api.Projection{ProjectionType: api.Ptr(api.ProjectionType("ALL"))},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// failJobs runs the pending jobs with a registry whose handlers of kinds
// always fail, until they are FAILED.
func (c *cell) failJobs(t *testing.T, kinds ...string) {
	t.Helper()
	reg := jobs.NewRegistry()
	for _, k := range kinds {
		reg.Register(k, jobs.Handler{MaxFailures: 1, Step: func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
			return jobs.Step{}, errors.New("worker broken")
		}})
	}
	r := &jobs.Runner{Queue: c.q, Registry: reg, Owner: "broken"}
	for range 4 {
		_, _ = r.RunOnce(context.Background())
	}
}

func (c *cell) runJobs(t *testing.T) {
	t.Helper()
	r := &jobs.Runner{Queue: c.q, Registry: c.reg, Owner: "ok"}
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

func run(t *testing.T, fn func(w *bytes.Buffer) error) string {
	t.Helper()
	var b bytes.Buffer
	if err := fn(&b); err != nil {
		t.Fatalf("%v\n%s", err, b.String())
	}
	return b.String()
}

func TestCellsList(t *testing.T) {
	ctx := context.Background()
	root := fdbtest.Open(t)
	parent := append(append([]string(nil), root.Path...), "cells")
	var b bytes.Buffer
	if err := cellsList(ctx, root.FDB, parent, &b); err != nil || strings.Count(b.String(), "\n") != 1 {
		t.Fatalf("empty parent: %q %v", b.String(), err)
	}
	a := openCell(t, root, parent, "alpha")
	a.createTable(t, "t_one")
	a.createTable(t, "t_two")
	a.createGSI(t, "t_one", "gix")
	a.failJobs(t, index.KindBackfill)
	openCell(t, root, parent, "beta")
	out := run(t, func(w *bytes.Buffer) error { return cellsList(ctx, root.FDB, parent, w) })
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 || strings.Join(strings.Fields(lines[1]), " ") != "alpha 2 0 1 0" ||
		strings.Join(strings.Fields(lines[2]), " ") != "beta 0 0 0 0" {
		t.Fatalf("cells list:\n%s", out)
	}
}

// The runbook of a GSI stuck in CREATING: the job is FAILED, jobs show
// says why, jobs retry finishes it, index check finds it consistent;
// a second one is aborted (jobs abort, then index abort).
func TestIndexRunbook(t *testing.T) {
	ctx := context.Background()
	root := fdbtest.Open(t)
	c := openCell(t, root, root.Path, "c")
	c.createTable(t, "tbl")
	c.createGSI(t, "tbl", "gix")
	c.failJobs(t, index.KindBackfill)
	list, _ := c.q.List(ctx)
	if len(list) != 1 || list[0].Status != jobs.StatusFailed {
		t.Fatalf("jobs %+v", list)
	}
	id := list[0].ID
	out := run(t, func(w *bytes.Buffer) error { return jobsAdmin(ctx, c.q, []string{"show", id}, w) })
	if !strings.Contains(out, "status: FAILED") || !strings.Contains(out, "worker broken") {
		t.Fatalf("jobs show:\n%s", out)
	}
	run(t, func(w *bytes.Buffer) error { return jobsAdmin(ctx, c.q, []string{"retry", id}, w) })
	c.runJobs(t)
	tb, _ := c.cat.Get(ctx, "tbl")
	if tb.Index("gix").Status != catalog.StatusActive {
		t.Fatalf("gix %s after retry", tb.Index("gix").Status)
	}
	out = run(t, func(w *bytes.Buffer) error { return indexAdmin(ctx, c.cat, c.q, []string{"check", "tbl", "gix"}, w) })
	if !strings.Contains(out, "10 entries, 10 items") || !strings.Contains(out, "consistent") {
		t.Fatalf("index check:\n%s", out)
	}
	// Damage one entry: check exits with errInconsistent, -repair fixes.
	k, _, _ := index.EntryKey(tb, tb.Index("gix"), types.Item{"pk": types.S("3"), "g": types.S("G0")})
	if _, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) { tr.Clear(fdb.Key(k)); return struct{}{}, nil }); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := indexAdmin(ctx, c.cat, c.q, []string{"check", "-json", "tbl", "gix"}, &b); !errors.Is(err, errInconsistent) || !strings.Contains(b.String(), `"missing": 1`) {
		t.Fatalf("check of a damaged index: %v\n%s", err, b.String())
	}
	run(t, func(w *bytes.Buffer) error {
		return indexAdmin(ctx, c.cat, c.q, []string{"check", "-repair", "tbl", "gix"}, w)
	})
	run(t, func(w *bytes.Buffer) error { return indexAdmin(ctx, c.cat, c.q, []string{"check", "tbl", "gix"}, w) })

	// A second GSI: abort its job, then remove it.
	c.createTable(t, "tbl2")
	c.createGSI(t, "tbl2", "gix2")
	list, _ = c.q.List(ctx)
	var id2 string
	for _, j := range list {
		if j.Status == jobs.StatusPending && j.Kind == index.KindBackfill {
			id2 = j.ID
		}
	}
	out = run(t, func(w *bytes.Buffer) error { return jobsAdmin(ctx, c.q, []string{"abort", "-reason", "test", id2}, w) })
	if !strings.Contains(out, "ABORTED") || !strings.Contains(out, "index abort") {
		t.Fatalf("jobs abort:\n%s", out)
	}
	out = run(t, func(w *bytes.Buffer) error { return indexAdmin(ctx, c.cat, c.q, []string{"abort", "tbl2", "gix2"}, w) })
	if !strings.Contains(out, "removed") {
		t.Fatalf("index abort:\n%s", out)
	}
	tb2, _ := c.cat.Get(ctx, "tbl2")
	if tb2.Index("gix2") != nil {
		t.Fatal("gix2 still there")
	}
	if err := indexAdmin(ctx, c.cat, c.q, []string{"abort", "tbl", "gix"}, &b); !errors.Is(err, index.ErrIndexActive) {
		t.Fatalf("abort of an ACTIVE index: %v", err)
	}
	if err := indexAdmin(ctx, c.cat, c.q, []string{"check", "tbl"}, &b); !errors.Is(err, errUsage) {
		t.Fatalf("usage: %v", err)
	}
}

// The runbook of a TTL stuck in ENABLING: ttl reset restarts it, or turns
// it off with -disable.
func TestTTLRunbook(t *testing.T) {
	ctx := context.Background()
	root := fdbtest.Open(t)
	c := openCell(t, root, root.Path, "c")
	svc, err := ttl.New(ctx, c.eng, ttl.Config{InlineItems: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"t_restart", "t_disable"} {
		c.createTable(t, name)
		if _, err := svc.UpdateTimeToLive(ctx, &api.UpdateTimeToLiveInput{TableName: api.Ptr(name),
			TimeToLiveSpecification: &api.TimeToLiveSpecification{AttributeName: api.Ptr("exp"), Enabled: api.Ptr(true)}}); err != nil {
			t.Fatal(err)
		}
	}
	c.failJobs(t, ttl.KindBackfill)
	status := func(name string) string {
		tb, err := c.cat.Get(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return string(ttl.Status(tb))
	}
	if status("t_restart") != "ENABLING" || status("t_disable") != "ENABLING" {
		t.Fatal("not ENABLING")
	}
	out := run(t, func(w *bytes.Buffer) error { return ttlAdmin(ctx, c.cat, c.q, []string{"reset", "t_restart"}, w) })
	if !strings.Contains(out, "ENABLING again") {
		t.Fatalf("ttl reset:\n%s", out)
	}
	out = run(t, func(w *bytes.Buffer) error {
		return ttlAdmin(ctx, c.cat, c.q, []string{"reset", "-disable", "t_disable"}, w)
	})
	if !strings.Contains(out, "DISABLED") {
		t.Fatalf("ttl reset -disable:\n%s", out)
	}
	c.runJobs(t)
	if status("t_restart") != "ENABLED" || status("t_disable") != "DISABLED" {
		t.Fatalf("after reset: %s %s", status("t_restart"), status("t_disable"))
	}
	tb, _ := c.cat.Get(ctx, "t_restart")
	b, e := ikeys.SpaceRange(tb.Prefix, ikeys.TagTTL)
	n, err := fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (int, error) {
		kvs, err := fdbx.ReadAll(tr, b, e)
		return len(kvs), err
	})
	if err != nil || n != 10 {
		t.Fatalf("%d TTL entries, want 10 (%v)", n, err)
	}
	var w bytes.Buffer
	if err := ttlAdmin(ctx, c.cat, c.q, []string{"reset", "t_restart"}, &w); !errors.Is(err, ttl.ErrNotEnabling) {
		t.Fatalf("reset of ENABLED: %v", err)
	}
}
