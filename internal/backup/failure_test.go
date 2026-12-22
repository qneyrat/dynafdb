package backup_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// runOnly runs the pending tasks of the given kinds with their real
// handlers; the others stay pending.
func (e *env) runOnly(kinds ...string) {
	e.t.Helper()
	reg := jobs.NewRegistry()
	for _, k := range kinds {
		h, ok := e.reg.Lookup(k)
		if !ok {
			e.t.Fatalf("no handler for %s", k)
		}
		reg.Register(k, h)
	}
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "only"}
	for {
		n, err := r.RunOnce(context.Background())
		if err != nil {
			e.t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
}

// failKind runs the pending tasks of kind with a handler whose steps fail:
// the job ends FAILED after one failure.
func (e *env) failKind(kind string) {
	e.t.Helper()
	reg := jobs.NewRegistry()
	reg.Register(kind, jobs.Handler{MaxFailures: 1, Step: func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
		return jobs.Step{}, errors.New("injected failure")
	}})
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "fail"}
	for range 100 {
		if n, _ := r.RunOnce(context.Background()); n == 0 {
			if e.job(kind, jobs.StatusFailed) == "" {
				e.t.Fatalf("no FAILED %s job", kind)
			}
			return
		}
	}
	e.t.Fatalf("%s never failed", kind)
}

// job returns the ID of the latest job of kind with that status ("" when none).
func (e *env) job(kind, status string) string {
	e.t.Helper()
	list, err := e.q.List(context.Background())
	if err != nil {
		e.t.Fatal(err)
	}
	id := ""
	for _, j := range list {
		if j.Kind == kind && j.Status == status && j.ID > id {
			id = j.ID
		}
	}
	return id
}

func (e *env) abortKind(kind string) string {
	e.t.Helper()
	id := e.job(kind, jobs.StatusPending)
	if id == "" {
		e.t.Fatalf("no pending %s job", kind)
	}
	if _, err := e.q.Abort(context.Background(), id, "test abort"); err != nil {
		e.t.Fatal(err)
	}
	return id
}

// maintain runs one maintenance pass (and whatever it starts).
func (e *env) maintain() {
	e.t.Helper()
	if _, err := e.q.Enqueue(context.Background(), backup.KindMaintain, nil, nil); err != nil {
		e.t.Fatal(err)
	}
	e.runJobs()
}

func (e *env) backupStatus(arn string) (string, error) {
	r, err := e.client.DescribeBackup(context.Background(), &dynamodb.DescribeBackupInput{BackupArn: aws.String(arn)})
	if err != nil {
		return "", err
	}
	return string(r.BackupDescription.BackupDetails.BackupStatus), nil
}

func (e *env) captures(table string) bool {
	e.t.Helper()
	tb, err := e.cat.Get(context.Background(), table)
	if err != nil {
		e.t.Fatal(err)
	}
	_, ok := tb.Ext[backup.ExtName]
	return ok
}

// A backup whose copy job fails, or whose undo job is aborted, ends DELETED
// at the next maintenance pass: not listed, not restorable, its capture
// ended (journal cleared, a table deleted meanwhile dropped); a retry of
// the job afterwards changes nothing, and new backups work.
func TestBackupJobFailure(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 7})
	c := e.client
	e.createIndexed("fbk", 30)
	tb, err := e.cat.Get(ctx, "fbk")
	if err != nil {
		t.Fatal(err)
	}

	// 1. The copy fails.
	cb, err := c.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("fbk"), BackupName: aws.String("bk1")})
	if err != nil {
		t.Fatal(err)
	}
	arn := *cb.BackupDetails.BackupArn
	e.put("fbk", 100, 1) // journaled with its old image
	e.failKind(backup.KindBackupCopy)
	failed := e.job(backup.KindBackupCopy, jobs.StatusFailed)
	if st, err := e.backupStatus(arn); err != nil || st != "CREATING" {
		t.Fatalf("before maintenance: %s %v", st, err)
	}
	e.maintain()
	if st, err := e.backupStatus(arn); err != nil || st != "DELETED" {
		t.Fatalf("after a failed copy: %s %v", st, err)
	}
	if e.captures("fbk") {
		t.Fatal("capture still on")
	}
	_, err = c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("fbk-r")})
	e.wantErr(err, "BackupNotFoundException", "")
	l, err := c.ListBackups(ctx, &dynamodb.ListBackupsInput{})
	if err != nil || len(l.BackupSummaries) != 0 {
		t.Fatalf("ListBackups = %+v %v", l, err)
	}
	e.maintain() // the journal of a table without PITR or capture is cleared
	if n, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID); err != nil || n != 0 {
		t.Fatalf("journal keys %d %v", n, err)
	}
	// A retry of the failed job is harmless.
	if _, err := e.q.Retry(ctx, failed); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if st, err := e.backupStatus(arn); err != nil || st != "DELETED" {
		t.Fatalf("after retry: %s %v", st, err)
	}
	if e.captures("fbk") {
		t.Fatal("capture on after retry")
	}

	// 2. The copy ends, the undo is aborted, the table is deleted meanwhile
	// (kept DELETING by the capture).
	cb, err = c.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("fbk"), BackupName: aws.String("bk2")})
	if err != nil {
		t.Fatal(err)
	}
	arn2 := *cb.BackupDetails.BackupArn
	e.runOnly(backup.KindBackupCopy)
	e.abortKind(backup.KindBackupUndo)
	if _, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("fbk")}); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.status("fbk"); st != "DELETING" {
		t.Fatalf("deleted table during capture: %s", st)
	}
	e.maintain()
	if st, err := e.backupStatus(arn2); err != nil || st != "DELETED" {
		t.Fatalf("after an aborted undo: %s %v", st, err)
	}
	_, err = c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("fbk")})
	e.wantErr(err, "ResourceNotFoundException", "")

	// 3. A new backup of a new table of the same name works.
	e.createIndexed("fbk", 5)
	cb, err = c.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("fbk"), BackupName: aws.String("bk3")})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if st, err := e.backupStatus(*cb.BackupDetails.BackupArn); err != nil || st != "AVAILABLE" {
		t.Fatalf("new backup: %s %v", st, err)
	}
}

// A restore whose copy job fails, or a point-in-time restore whose replay
// is aborted, loses its target table at the next maintenance pass: the
// name is free, the backup is no longer in use, the PITR pin is gone, and
// the same restore then succeeds; a retry of the failed job changes
// nothing.
func TestRestoreJobFailure(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 7, LatestLag: time.Second})
	c := e.client
	e.createIndexed("src", 40)
	want := e.scanAll("src")
	cb, err := c.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("src"), BackupName: aws.String("bkp")})
	if err != nil {
		t.Fatal(err)
	}
	arn := *cb.BackupDetails.BackupArn
	e.runJobs()

	// 1. From a backup: the copy into the target fails.
	r, err := c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("dst")})
	if err != nil {
		t.Fatal(err)
	}
	dstID := *r.TableDescription.TableId
	e.failKind(backup.KindRestore)
	failed := e.job(backup.KindRestore, jobs.StatusFailed)
	if st, _ := e.status("dst"); st != "CREATING" {
		t.Fatalf("before maintenance: %s", st)
	}
	_, err = c.DeleteBackup(ctx, &dynamodb.DeleteBackupInput{BackupArn: aws.String(arn)})
	e.wantErr(err, "BackupInUseException", "")
	e.maintain()
	_, err = c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("dst")})
	e.wantErr(err, "ResourceNotFoundException", "")
	if ok, err := backup.RestoreTracked(ctx, e.srv.Backup(), dstID); err != nil || ok {
		t.Fatalf("restore still tracked: %v %v", ok, err)
	}
	if _, err := c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("dst")}); err != nil {
		t.Fatal(err) // the name is free and the backup no longer in use
	}
	e.runJobs()
	diff(t, "dst", e.scanAll("dst"), want)
	if _, err := e.q.Retry(ctx, failed); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if st, _ := e.status("dst"); st != "ACTIVE" {
		t.Fatalf("dst after retry of the old job: %s", st)
	}
	diff(t, "dst after retry", e.scanAll("dst"), want)

	// 2. To a point in time: the replay is aborted.
	e.enablePITR("src", 0)
	e.runJobs()
	e.clock.Add(2 * time.Second)
	e.put("src", 3, 7)
	at := e.clock.Now()
	want = e.scanAll("src")
	e.clock.Add(3 * time.Second)
	e.put("src", 4, 8) // after the restore time
	if err := e.restoreAt("src", "ptr", at); err != nil {
		t.Fatal(err)
	}
	srcTb, err := e.cat.Get(ctx, "src")
	if err != nil {
		t.Fatal(err)
	}
	if st, err := backup.PITRState(ctx, e.srv.Backup(), srcTb.ID); err != nil || len(st.Pins) != 1 {
		t.Fatalf("pins during the restore: %+v %v", st, err)
	}
	e.runOnly(backup.KindRestore)
	e.abortKind(backup.KindReplay)
	e.maintain()
	_, err = c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("ptr")})
	e.wantErr(err, "ResourceNotFoundException", "")
	if st, err := backup.PITRState(ctx, e.srv.Backup(), srcTb.ID); err != nil || len(st.Pins) != 0 {
		t.Fatalf("pins after the failure: %+v %v", st, err)
	}
	if err := e.restoreAt("src", "ptr", at); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "ptr", e.scanAll("ptr"), want)
}

// A compaction whose job fails half way (half of the journal shards
// compacted) is ended as if done, since a partial compaction is
// consistent: the restore that waited for it starts and is exact, and the
// next compaction runs.
func TestCompactionJobFailure(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 7, StepRecords: 7, Segments: 4, CutMargin: 2 * time.Second, Day: 20 * time.Second, CompactEvery: time.Second, LatestLag: time.Second})
	e.createSimple("cfx")
	w := &writer{e: e, table: "cfx", n: 120, model: map[string]map[string]ddb.AttributeValue{}}
	_, _ = w.round(t, 200, 1)
	e.enablePITR("cfx", 1)
	e.runJobs()
	var at time.Time
	var model map[string]string
	for k := range 30 {
		at, model = w.round(t, 40, uint64(k+10))
	}
	at = at.Add(500 * time.Millisecond)
	e.clock.Add(2 * time.Second)
	tb, err := e.cat.Get(ctx, "cfx")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindMaintain) // starts the compaction
	st, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
	if err != nil || !st.Compacting || st.CompactJob == "" {
		t.Fatalf("no compaction started: %+v %v", st, err)
	}
	keysBefore, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Half of the shards compact, the others fail.
	real, _ := e.reg.Lookup(backup.KindCompact)
	reg := jobs.NewRegistry()
	reg.Register(backup.KindCompact, jobs.Handler{MaxFailures: 1, Step: func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		if task.Index%2 == 0 {
			return real.Step(ctx, tr, task)
		}
		return jobs.Step{}, errors.New("injected failure")
	}})
	run := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "half"}
	for range 1000 {
		if n, _ := run.RunOnce(ctx); n == 0 {
			break
		}
	}
	if e.job(backup.KindCompact, jobs.StatusFailed) == "" {
		t.Fatal("compaction did not fail")
	}
	keysHalf, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID)
	if err != nil {
		t.Fatal(err)
	}
	if keysHalf >= keysBefore {
		t.Fatalf("half compaction folded nothing: %d then %d journal keys", keysBefore, keysHalf)
	}
	// A restore asked during the compaction waits for it.
	if err := e.restoreAt("cfx", "cf-r", at); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if st, _ := e.status("cf-r"); st != "CREATING" {
		t.Fatalf("waiting restore: %s", st)
	}
	e.maintain() // ends the compaction, starts the restore (runJobs runs it)
	if st, _ := e.status("cf-r"); st != "ACTIVE" {
		t.Fatalf("restore after the failed compaction: %s", st)
	}
	diff(t, "cf-r", e.scanAll("cf-r"), model)
	st, err = backup.PITRState(ctx, e.srv.Backup(), tb.ID)
	if err != nil || st.Compacting || len(st.Pins) != 0 || len(st.Waiting) != 0 {
		t.Fatalf("PITR state after: %+v %v", st, err)
	}
	e.clock.Add(5 * time.Second)
	e.maintain() // the next compaction folds the rest
	keysAfter, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("journal keys: %d before, %d after the half compaction, %d after the next", keysBefore, keysHalf, keysAfter)
	if keysAfter >= keysHalf {
		t.Fatalf("the next compaction did not run: %d then %d journal keys", keysHalf, keysAfter)
	}
	if err := e.restoreAt("cfx", "cf-r2", at); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "cf-r2", e.scanAll("cf-r2"), model)
}
