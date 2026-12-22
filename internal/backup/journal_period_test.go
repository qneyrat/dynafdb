package backup_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/types"
)

func (e *env) putV(table, pk, v string) {
	e.t.Helper()
	if _, err := e.client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String(table),
		Item: map[string]ddb.AttributeValue{"pk": s(pk), "v": s(v)}}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) restoreLatest(source, target string) map[string]string {
	e.t.Helper()
	if _, err := e.client.RestoreTableToPointInTime(context.Background(), &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String(source),
		TargetTableName: aws.String(target), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
		e.t.Fatal(err)
	}
	e.runOnly(backup.KindRestore, backup.KindReplay)
	if st, _ := e.status(target); st != "ACTIVE" {
		e.t.Fatalf("target %s", st)
	}
	return e.scanAll(target)
}

// TestPITRSkipsJournalOfEarlierPeriod: the records an on-demand backup
// left in the journal (not cleared yet) are older than the PITR period
// enabled after it, with changes in between that nothing journaled. A
// restore replays the journal from the enable only.
func TestPITRSkipsJournalOfEarlierPeriod(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("per")
	e.putV("per", "k", "0")
	e.putV("per", "d", "0")
	if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("per"), BackupName: aws.String("bak")}); err != nil {
		t.Fatal(err)
	}
	e.putV("per", "k", "during")
	e.putV("per", "d", "during")
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	e.putV("per", "k", "after") // journal off
	if _, err := e.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("per"),
		Key: map[string]ddb.AttributeValue{"pk": s("d")}}); err != nil {
		t.Fatal(err)
	}
	want := e.scanAll("per")
	e.enablePITR("per", 0)
	e.runOnly(backup.KindBaseCopy)
	e.clock.Add(6 * time.Minute)
	diff(t, "restored", e.restoreLatest("per", "per-r"), want)
}

// TestPITRBaseNamedPerEnable: a disable that drops the PITR state, then an
// enable, gives a new base image, so that the base copy job of the first
// enable cannot complete the second one's base.
func TestPITRBaseNamedPerEnable(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Segments: 2})
	e.createSimple("ren")
	for i := range 10 {
		e.putV("ren", fmt.Sprintf("k%d", i), "x")
	}
	want := e.scanAll("ren")
	tb, err := e.cat.Get(ctx, "ren")
	if err != nil {
		t.Fatal(err)
	}
	e.enablePITR("ren", 0)
	st1, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
	if err != nil || st1 == nil {
		t.Fatalf("state %v %v", st1, err)
	}
	if _, err := e.client.UpdateContinuousBackups(ctx, &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String("ren"),
		PointInTimeRecoverySpecification: &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(false)}}); err != nil {
		t.Fatal(err)
	}
	e.enablePITR("ren", 0)
	st2, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
	if err != nil || st2 == nil {
		t.Fatalf("state %v %v", st2, err)
	}
	if st1.Base == st2.Base {
		t.Fatalf("base image %q reused after disable and enable", st1.Base)
	}
	e.runJobs()
	e.clock.Add(6 * time.Minute)
	diff(t, "restored", e.restoreLatest("ren", "ren-r"), want)
}

// TestCompactionWaitsForCapture: no compaction starts while an on-demand
// backup is taken (its undo reads the records a compaction clears); one
// starts at the first maintenance pass after it.
func TestCompactionWaitsForCapture(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Day: 20 * time.Second, CompactEvery: time.Second, LatestLag: time.Second, CutMargin: 2 * time.Second})
	e.createSimple("cwt")
	e.putV("cwt", "k", "A")
	e.enablePITR("cwt", 1)
	e.runOnly(backup.KindBaseCopy)
	e.clock.Add(2 * time.Second)
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("cwt"), BackupName: aws.String("slow")})
	if err != nil {
		t.Fatal(err)
	}
	e.putV("cwt", "k", "B")
	e.clock.Add(30 * time.Second)
	e.putV("cwt", "other", "x")
	e.clock.Add(2 * time.Second)
	if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindMaintain, backup.KindCompact)
	if e.job(backup.KindCompact, jobs.StatusDone) != "" || e.job(backup.KindCompact, jobs.StatusPending) != "" {
		t.Fatal("compaction started during a capture")
	}
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	got := map[string]string{}
	if err := e.srv.Backup().ReadBackup(ctx, *cb.BackupDetails.BackupArn, func(it types.Item) error {
		got[it["pk"].S] = it["v"].S
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got["k"] != "A" {
		t.Fatalf("backup holds k = %q, want A", got["k"])
	}
	if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runOnly(backup.KindMaintain, backup.KindCompact)
	if e.job(backup.KindCompact, jobs.StatusDone) == "" {
		t.Fatal("no compaction once the capture ended")
	}
}

// TestLargeTransactDuringBackup: a TransactWriteItems whose journal
// records, with the old images of an on-demand backup, exceed one
// FoundationDB transaction is run again after its old images were
// journaled apart; the backup still holds the table as it was.
func TestLargeTransactDuringBackup(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepRecords: 7})
	e.createSimple("ltx")
	pad := strings.Repeat("y", 380_000)
	const n = 30
	for i := range n {
		e.putV("ltx", fmt.Sprintf("k%02d", i), pad)
	}
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("ltx"), BackupName: aws.String("bak")})
	if err != nil {
		t.Fatal(err)
	}
	e.putV("ltx", "k00", "changed") // a record with its old image before the large write
	var items []ddb.TransactWriteItem
	for i := range n {
		items = append(items, ddb.TransactWriteItem{Delete: &ddb.Delete{TableName: aws.String("ltx"),
			Key: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i))}}})
	}
	items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: aws.String("ltx"),
		Item: map[string]ddb.AttributeValue{"pk": s("new"), "v": s("n")}}})
	if _, err := e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}); err != nil {
		code, msg := apiErr(err)
		t.Fatalf("TransactWriteItems: %s %.300s", code, msg)
	}
	if got := e.scanAll("ltx"); len(got) != 1 {
		t.Fatalf("table after the write: %d items, want 1", len(got))
	}
	e.putV("ltx", "k01", "later") // after the rerun: a record without old image is not the oldest
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	got := map[string]string{}
	if err := e.srv.Backup().ReadBackup(ctx, *cb.BackupDetails.BackupArn, func(it types.Item) error {
		got[it["pk"].S] = it["v"].S
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != n {
		t.Fatalf("backup holds %d items, want %d", len(got), n)
	}
	for k, v := range got {
		if v != pad {
			t.Fatalf("backup holds %s = %.20q, want the item at the backup", k, v)
		}
	}
}
