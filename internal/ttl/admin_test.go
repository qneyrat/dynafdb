package ttl

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/types"
)

// stuckEnabling leaves a table with TTL ENABLING and its backfill job
// FAILED (a step that always fails).
func stuckEnabling(t *testing.T, name string) (*env, string) {
	t.Helper()
	e := newEnv(t, Config{InlineItems: 2, BackfillBatch: 4})
	e.createTable(t, name, false)
	now := time.Now().Unix()
	for i := range 20 {
		e.put(t, name, types.Item{"pk": types.S(fmt.Sprintf("p%02d", i)), "exp": num(now + 3600 + int64(i))})
	}
	e.mustUpdate(t, name, "exp", true)
	if st := e.status(t, name); st != api.TimeToLiveStatusEnabling {
		t.Fatalf("status %s", st)
	}
	// A broken worker: every backfill step fails.
	broken := jobs.NewRegistry()
	broken.Register(KindBackfill, jobs.Handler{MaxFailures: 1, Step: func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
		return jobs.Step{}, errors.New("disk on fire")
	}})
	r := &jobs.Runner{Queue: e.q, Registry: broken, Logger: quiet}
	_, _ = r.RunOnce(context.Background())
	list, err := e.q.List(context.Background())
	if err != nil || len(list) != 1 || list[0].Status != jobs.StatusFailed {
		t.Fatalf("jobs %+v %v", list, err)
	}
	return e, list[0].ID
}

// Reset restarts a stuck enabling: new generation and backfill job, the
// FAILED one ABORTED, TTL ENABLED once the new job ran, with every item
// indexed.
func TestResetRestart(t *testing.T) {
	ctx := context.Background()
	e, old := stuckEnabling(t, "rs_tab")
	gen0 := StateOf(e.table(t, "rs_tab")).Gen
	st, err := e.svc.Reset(ctx, e.q, "rs_tab", false)
	if err != nil || st.Gen != gen0+1 || st.Status != string(api.TimeToLiveStatusEnabling) {
		t.Fatalf("reset: %+v %v", st, err)
	}
	if j, _ := e.q.Get(ctx, old); j.Status != jobs.StatusAborted {
		t.Fatalf("old job %s", j.Status)
	}
	e.runAll(t)
	if s := e.status(t, "rs_tab"); s != api.TimeToLiveStatusEnabled {
		t.Fatalf("status %s after the new backfill", s)
	}
	if n := len(e.entries(t, "rs_tab")); n != 20 {
		t.Fatalf("%d entries, want 20", n)
	}
	if _, err := e.svc.Reset(ctx, e.q, "rs_tab", false); !errors.Is(err, ErrNotEnabling) {
		t.Fatalf("reset of an ENABLED TTL: %v", err)
	}
}

// Reset -disable turns TTL off, clears its index, keeps the generation,
// and a later enabling works normally.
func TestResetDisable(t *testing.T) {
	ctx := context.Background()
	e, old := stuckEnabling(t, "rd_tab")
	gen0 := StateOf(e.table(t, "rd_tab")).Gen
	if len(e.entries(t, "rd_tab")) == 0 {
		t.Fatal("expected the inline part of the enabling to be indexed")
	}
	st, err := e.svc.Reset(ctx, e.q, "rd_tab", true)
	if err != nil || st.Status != string(api.TimeToLiveStatusDisabled) || st.Gen != gen0 {
		t.Fatalf("reset: %+v %v", st, err)
	}
	if s := e.status(t, "rd_tab"); s != api.TimeToLiveStatusDisabled {
		t.Fatalf("status %s", s)
	}
	if n := len(e.entries(t, "rd_tab")); n != 0 {
		t.Fatalf("%d entries left", n)
	}
	if j, _ := e.q.Get(ctx, old); j.Status != jobs.StatusAborted {
		t.Fatalf("old job %s", j.Status)
	}
	// The stale job retried by mistake cannot enable anything.
	if _, err := e.q.Retry(ctx, old); err != nil {
		t.Fatal(err)
	}
	e.runAll(t)
	if s := e.status(t, "rd_tab"); s != api.TimeToLiveStatusDisabled {
		t.Fatalf("status %s after the stale job", s)
	}
	e.mustUpdate(t, "rd_tab", "exp", true)
	if StateOf(e.table(t, "rd_tab")).Gen != gen0+1 {
		t.Fatal("generation not incremented by the new enabling")
	}
	e.runAll(t)
	if s := e.status(t, "rd_tab"); s != api.TimeToLiveStatusEnabled {
		t.Fatalf("status %s", s)
	}
	if n := len(e.entries(t, "rd_tab")); n != 20 {
		t.Fatalf("%d entries, want 20", n)
	}
}
