package backup_test

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The journal records an on-demand backup's capture leaves behind are not
// PITR history (TestReviewPITRReplaysStaleCaptureJournal covers the
// restore): neither MaterializeAt (ReadTableAt, exports) nor a compaction
// applies them.
func TestPITRIgnoresJournalBeforeEnable(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Day: 20 * time.Second, CompactEvery: time.Second, LatestLag: time.Second, CutMargin: 2 * time.Second})
	e.createSimple("old")
	put := func(pk, v string) {
		t.Helper()
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("old"),
			Item: map[string]ddb.AttributeValue{"pk": s(pk), "v": s(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	put("k", "before")
	put("d", "before")
	if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("old"), BackupName: aws.String("bak")}); err != nil {
		t.Fatal(err)
	}
	put("k", "A")
	put("d", "D")
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	put("k", "B") // journal off: not journaled
	if _, err := e.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("old"),
		Key: map[string]ddb.AttributeValue{"pk": s("d")}}); err != nil {
		t.Fatal(err)
	}
	e.enablePITR("old", 1)
	e.runOnly(backup.KindBaseCopy)
	read := func(at time.Time) map[string]string {
		t.Helper()
		got := map[string]string{}
		if err := e.srv.Backup().ReadTableAt(ctx, "old", at, func(it types.Item) error {
			got[it["pk"].S] = it["v"].S
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	e.clock.Add(3 * time.Second)
	if got := read(e.clock.Now().Add(-1500 * time.Millisecond)); len(got) != 1 || got["k"] != "B" {
		t.Fatalf("ReadTableAt after the enable = %v, want only k = B", got)
	}

	// The window moves past the base: a compaction folds the journal
	// before its cut into the base.
	e.clock.Add(30 * time.Second)
	put("other", "x")
	e.clock.Add(3 * time.Second)
	before := e.pitr("old").EarliestRestorableDateTime
	e.maintain()
	e.runOnly(backup.KindCompact)
	if after := e.pitr("old").EarliestRestorableDateTime; before == nil || after == nil || !after.After(*before) {
		t.Fatalf("setup: no compaction (earliest %v then %v)", before, after)
	}
	if got := read(e.clock.Now().Add(-1500 * time.Millisecond)); len(got) != 2 || got["k"] != "B" || got["other"] != "x" {
		t.Fatalf("ReadTableAt after the compaction = %v, want k = B, other = x", got)
	}
}

// A PITR state enabled by a version that did not record the history's
// start ('ps') replays the records an on-demand backup's capture left
// before the enable, until the maintenance job sets the start from
// EnabledMs - CutMargin. The capture's records are older than that, the
// writes after the enable are not (also one whose request time is a bit
// before the enable); a compaction afterwards keeps the right state.
func TestPITRLegacyStateGetsHistoryStart(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Day: 20 * time.Second, CompactEvery: time.Second, LatestLag: time.Second, CutMargin: 2 * time.Second})
	e.createSimple("leg")
	put := func(pk, v string) {
		t.Helper()
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("leg"),
			Item: map[string]ddb.AttributeValue{"pk": s(pk), "v": s(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	put("k", "before")
	put("d", "before")
	if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("leg"), BackupName: aws.String("bak")}); err != nil {
		t.Fatal(err)
	}
	put("k", "A")
	put("d", "D")
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	put("k", "B") // journal off: not journaled
	if _, err := e.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("leg"),
		Key: map[string]ddb.AttributeValue{"pk": s("d")}}); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(5 * time.Second) // more than CutMargin after the capture's writes
	e.enablePITR("leg", 1)
	e.runOnly(backup.KindBaseCopy)
	put("after", "y") // journaled, after the enable
	// A write committed after the enable whose request time is earlier
	// (taken before its retry loop), within CutMargin: kept.
	e.clock.Add(-1500 * time.Millisecond)
	put("late", "z")
	e.clock.Add(1500 * time.Millisecond)
	tb, err := e.cat.Get(ctx, "leg")
	if err != nil {
		t.Fatal(err)
	}
	if err := backup.ForgetHistoryStart(ctx, e.srv.Backup(), tb.ID); err != nil {
		t.Fatal(err)
	}
	read := func(at time.Time) map[string]string {
		t.Helper()
		got := map[string]string{}
		if err := e.srv.Backup().ReadTableAt(ctx, "leg", at, func(it types.Item) error {
			got[it["pk"].S] = it["v"].S
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	e.clock.Add(3 * time.Second)
	if got := read(e.clock.Now().Add(-1500 * time.Millisecond)); got["k"] != "A" {
		t.Fatalf("setup: the legacy state does not replay the capture's records: %v", got)
	}
	e.maintain()
	if ok, err := backup.HasHistoryStart(ctx, e.srv.Backup(), tb.ID); err != nil || !ok {
		t.Fatalf("maintenance did not set the history's start: %v %v", ok, err)
	}
	want := map[string]string{"k": "B", "after": "y", "late": "z"}
	if got := read(e.clock.Now().Add(-1500 * time.Millisecond)); !maps.Equal(got, want) {
		t.Fatalf("ReadTableAt after the maintenance = %v, want %v", got, want)
	}

	e.clock.Add(30 * time.Second)
	put("other", "x")
	e.clock.Add(3 * time.Second)
	before := e.pitr("leg").EarliestRestorableDateTime
	e.maintain()
	e.runOnly(backup.KindCompact)
	if after := e.pitr("leg").EarliestRestorableDateTime; before == nil || after == nil || !after.After(*before) {
		t.Fatalf("setup: no compaction (earliest %v then %v)", before, after)
	}
	want["other"] = "x"
	if got := read(e.clock.Now().Add(-1500 * time.Millisecond)); !maps.Equal(got, want) {
		t.Fatalf("ReadTableAt after the compaction = %v, want %v", got, want)
	}
}

// The maintenance schedule enqueues a job every MaintainEvery, whether or
// not the previous one finished. A pass that cannot end (a step failing
// again and again: its job stays PENDING) must not be joined by more
// pending passes: a maintenance job that starts while another pass is
// unfinished ends at once. Once that pass's job ends (here aborted), the
// next one runs in full.
func TestMaintainOnePassAtATime(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	real, ok := e.reg.Lookup(backup.KindMaintain)
	if !ok {
		t.Fatal("no maintenance handler")
	}
	// Every step after the first of a pass never commits (ErrLeaseLost:
	// the job stays PENDING without counting a failure, and RunOnce goes
	// on with the next job).
	reg := jobs.NewRegistry()
	reg.Register(backup.KindMaintain, jobs.Handler{MaxFailures: 1000,
		Step: func(c context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
			if task.Steps >= 1 {
				return jobs.Step{}, jobs.ErrLeaseLost
			}
			return real.Step(c, tr, task)
		}})
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "stuck"}
	var ids []string
	for range 3 { // three periods of the schedule
		id, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		for range 4 {
			_, _ = r.RunOnce(ctx)
		}
	}
	pending := 0
	for _, id := range ids {
		j, err := e.q.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if j.Status == jobs.StatusPending {
			pending++
		}
	}
	if pending != 1 {
		t.Fatalf("%d maintenance jobs pending, want 1 (the stuck pass)", pending)
	}
	if _, err := e.q.Abort(ctx, ids[0], "test"); err != nil {
		t.Fatal(err)
	}
	id, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindMaintain)
	tk, err := e.q.Task(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !tk.Done || tk.Steps < 4 { // phases f, r, p and l
		t.Fatalf("pass after the stuck one ended: done %v after %d steps", tk.Done, tk.Steps)
	}
}
