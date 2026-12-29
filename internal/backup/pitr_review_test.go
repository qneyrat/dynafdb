package backup_test

import (
	"context"
	"errors"
	"fmt"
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

// Review test. The journal of a table is replayed from the start of each
// shard (replayStep, compactStep), but enableTx never clears records left
// by an earlier journal period: an on-demand backup's capture leaves its
// records until the next maintenance pass, and PITR enabled before that
// pass keeps them forever (maintainJournals skips a table with a PITR
// state). A change made while the journal was off (between the capture's
// end and the enable) is then overwritten by the stale record at restore.
func TestReviewPITRReplaysStaleCaptureJournal(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("gap")
	put := func(pk, v string) {
		t.Helper()
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("gap"),
			Item: map[string]ddb.AttributeValue{"pk": s(pk), "v": s(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	put("k", "before")
	put("d", "before")

	// On-demand backup: writes during its capture are journaled.
	if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("gap"), BackupName: aws.String("bak")}); err != nil {
		t.Fatal(err)
	}
	put("k", "A-during-capture")
	put("d", "D-during-capture")
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo) // backup AVAILABLE, capture ended
	tb, err := e.cat.Get(ctx, "gap")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tb.Ext[backup.ExtName]; ok {
		t.Fatalf("setup: capture still on: %s", tb.Ext[backup.ExtName])
	}
	if n, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID); err != nil || n == 0 {
		t.Fatalf("setup: journal of the capture: %d keys, %v", n, err)
	}

	// Journal off now: these changes are not journaled.
	put("k", "B-after-capture")
	if _, err := e.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("gap"),
		Key: map[string]ddb.AttributeValue{"pk": s("d")}}); err != nil {
		t.Fatal(err)
	}
	want := e.scanAll("gap")

	// PITR enabled within the minute (before a maintenance pass).
	e.enablePITR("gap", 0)
	e.runOnly(backup.KindBaseCopy)
	if d := e.pitr("gap"); d.EarliestRestorableDateTime == nil {
		t.Fatal("setup: base not ready")
	}
	e.clock.Add(6 * time.Minute) // past LatestLag
	// A maintenance pass does not clear the stale records (the table has a
	// PITR state now): they are permanent.
	if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindMaintain)
	if n, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID); err != nil || n == 0 {
		t.Fatalf("journal after maintenance: %d keys, %v", n, err)
	} else {
		t.Logf("journal keys left by the capture after a maintenance pass: %d", n)
	}
	if _, err := e.client.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String("gap"),
		TargetTableName: aws.String("gap-r"), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindRestore, backup.KindReplay)
	if st, _ := e.status("gap-r"); st != "ACTIVE" {
		t.Fatalf("setup: target %s", st)
	}
	// The table has not changed since the base copy: the restore must equal it.
	diff(t, "restored to the latest time", e.scanAll("gap-r"), want)
}

// Review test. Disabling PITR with nothing pinned drops the PITR state, so
// enabling it again restarts at BaseSeq 0 and reuses the base image name
// "p-<table>-0". The base copy job of the first enable, still running,
// passes the guard of baseCopyStep/baseCopyDone (st.Base == p.Base): it
// marks the new base ready although the segments it copied before the
// disable were dropped and the new copy has not run.
func TestReviewPITRBaseNameReuseAfterDisable(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Segments: 4, StepItems: 1})
	e.createSimple("seq")
	for i := range 40 {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("seq"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "v": s("x")}}); err != nil {
			t.Fatal(err)
		}
	}
	want := e.scanAll("seq")
	tb, err := e.cat.Get(ctx, "seq")
	if err != nil {
		t.Fatal(err)
	}
	e.enablePITR("seq", 0)
	st1, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
	if err != nil || st1 == nil {
		t.Fatalf("setup: state %v %v", st1, err)
	}
	j1 := e.job(backup.KindBaseCopy, jobs.StatusPending)

	// Scheduling only (no operator action): a worker runs j1's tasks as
	// allowed below; any other base copy job (j2, after the re-enable) is
	// not scheduled yet (its steps error, MaxFailures high: it stays
	// PENDING). Phase 1: only segment 0 of j1 runs (a slow copy).
	real, _ := e.reg.Lookup(backup.KindBaseCopy)
	allowAll := false
	reg := jobs.NewRegistry()
	reg.Register(backup.KindBaseCopy, jobs.Handler{MaxFailures: 1000, OnComplete: real.OnComplete,
		Step: func(c context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
			if task.Job.ID != j1 || (!allowAll && task.Index != 0) {
				return jobs.Step{}, errors.New("not scheduled yet")
			}
			return real.Step(c, tr, task)
		}})
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "sched"}
	drive := func(done func() bool) {
		t.Helper()
		for range 500 {
			_, _ = r.RunOnce(ctx)
			if done() {
				return
			}
		}
		t.Fatal("setup: scheduling did not converge")
	}
	taskDone := func(id string, i int) bool {
		tk, err := e.q.Task(ctx, id, i)
		return err == nil && tk != nil && tk.Done
	}
	drive(func() bool { return taskDone(j1, 0) })

	// Disable (nothing pinned: the state is dropped), enable again.
	if _, err := e.client.UpdateContinuousBackups(ctx, &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String("seq"),
		PointInTimeRecoverySpecification: &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(false)}}); err != nil {
		t.Fatal(err)
	}
	e.enablePITR("seq", 0)
	st2, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
	if err != nil || st2 == nil {
		t.Fatalf("setup: state %v %v", st2, err)
	}
	t.Logf("base image before %q, after re-enable %q", st1.Base, st2.Base)
	// Phase 2: j1 (still PENDING, never failed for good) runs to its end
	// before j2 is scheduled.
	allowAll = true
	drive(func() bool {
		j, err := e.q.Get(ctx, j1)
		return err == nil && j != nil && j.Status == jobs.StatusDone
	})
	// Fixed: the old job no longer matches the new base (each enable has
	// its own base name), so it ends without marking anything; the new
	// base copy then runs.
	if d := e.pitr("seq"); d.EarliestRestorableDateTime != nil {
		t.Fatal("the base copy job of the first enable marked the new base ready")
	}
	e.runOnly(backup.KindBaseCopy)
	if d := e.pitr("seq"); d.EarliestRestorableDateTime == nil {
		t.Fatal("setup: new base not ready")
	}
	e.clock.Add(6 * time.Minute)
	if _, err := e.client.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String("seq"),
		TargetTableName: aws.String("seq-r"), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindRestore, backup.KindReplay)
	if st, _ := e.status("seq-r"); st != "ACTIVE" {
		t.Fatalf("setup: target %s", st)
	}
	got := e.scanAll("seq-r")
	t.Logf("restored %d items, table has %d (no write since the base)", len(got), len(want))
	diff(t, "restored", got, want)
}

// Review test. maybeCompact checks pins and BaseReady but not captures: a
// compaction clears journal records that the undo phase of an on-demand
// backup still being taken needs (a backup older than the recovery window;
// one "day" is 20 s here).
func TestReviewCompactionClearsCaptureRecords(t *testing.T) {
	t.Run("control-without-compaction", func(t *testing.T) { compactDuringCapture(t, false) })
	t.Run("with-compaction", func(t *testing.T) { compactDuringCapture(t, true) })
}

func compactDuringCapture(t *testing.T, compact bool) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Day: 20 * time.Second, CompactEvery: time.Second, LatestLag: time.Second, CutMargin: 2 * time.Second})
	e.createSimple("cap")
	put := func(pk, v string) {
		t.Helper()
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("cap"),
			Item: map[string]ddb.AttributeValue{"pk": s(pk), "v": s(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	put("k", "A")
	e.enablePITR("cap", 1)
	e.runOnly(backup.KindBaseCopy)
	e.clock.Add(2 * time.Second)
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("cap"), BackupName: aws.String("slow")})
	if err != nil {
		t.Fatal(err)
	}
	put("k", "B") // after the backup's commit: the backup must hold A
	// The backup's copy has not run yet; the window moves past its start.
	e.clock.Add(30 * time.Second)
	put("other", "x") // a record after the window start (the compaction cut)
	e.clock.Add(2 * time.Second)
	if compact {
		if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
			t.Fatal(err)
		}
		e.runOnly(backup.KindMaintain, backup.KindCompact)
	}
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	if st, err := e.backupStatus(*cb.BackupDetails.BackupArn); err != nil || st != "AVAILABLE" {
		t.Fatalf("setup: backup %s %v", st, err)
	}
	got := map[string]string{}
	if err := e.srv.Backup().ReadBackup(ctx, *cb.BackupDetails.BackupArn, func(it types.Item) error {
		got[it["pk"].S] = it["v"].S
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got["k"] != "A" {
		t.Fatalf("backup taken when k was A holds k = %q (items %v)", got["k"], got)
	}
}

// Review check (expected to pass): DeleteTable while two on-demand backups
// of the table are being taken. The first capture to end takes the
// MutateTx branch of endCapture on a DELETING table, the second drops it.
func TestReviewDeleteTableDuringTwoBackups(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("two")
	put := func(v string) {
		t.Helper()
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("two"),
			Item: map[string]ddb.AttributeValue{"pk": s("k"), "v": s(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	put("A")
	var arns []string
	for _, name := range []string{"one", "two"} {
		cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("two"), BackupName: aws.String(name)})
		if err != nil {
			t.Fatal(err)
		}
		arns = append(arns, *cb.BackupDetails.BackupArn)
	}
	put("B")
	if _, err := e.client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("two")}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	for _, arn := range arns {
		if st, err := e.backupStatus(arn); err != nil || st != "AVAILABLE" {
			t.Fatalf("%s: %s %v", arn, st, err)
		}
		got := ""
		if err := e.srv.Backup().ReadBackup(ctx, arn, func(it types.Item) error { got = it["v"].S; return nil }); err != nil {
			t.Fatal(err)
		}
		if got != "A" {
			t.Fatalf("%s holds %q, want A", arn, got)
		}
	}
	if _, err := e.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("two")}); err == nil {
		t.Fatal("table still there after both backups ended")
	}
	e.createSimple("two") // the name is free
}
