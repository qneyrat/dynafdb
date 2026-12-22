package backup_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Review test. While an on-demand backup is being taken, every journal
// record carries the old item: a TransactWriteItems deleting 30 items of
// 380 KB (a request of a few KB, well under the 4 MB payload, which counts
// keys for a Delete) writes about 11 MB of old images in the write's
// transaction, past FoundationDB's 10 MB limit. The same request succeeds
// without a backup in progress.
//
// Fixed: the write is run again after its old images were journaled in
// transactions of their own (engine.PrepareLargeWrite, journal.go). It
// succeeds whole, and the backup still holds the table as it was at the
// request (the undo finds the old images in the earlier records).
func TestReviewDeletesDuringBackupExceedTxLimit(t *testing.T) {
	t.Run("control-without-backup", func(t *testing.T) { bigDeletes(t, false) })
	t.Run("during-backup", func(t *testing.T) { bigDeletes(t, true) })
}

func bigDeletes(t *testing.T, during bool) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("big")
	pad := strings.Repeat("x", 380_000)
	const n = 30
	for i := range n {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("big"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "pad": s(pad)}}); err != nil {
			t.Fatal(err)
		}
	}
	var arn string
	if during {
		cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("big"), BackupName: aws.String("bak")})
		if err != nil {
			t.Fatal(err)
		}
		arn = *cb.BackupDetails.BackupArn
	}
	var items []ddb.TransactWriteItem
	for i := range n {
		items = append(items, ddb.TransactWriteItem{Delete: &ddb.Delete{TableName: aws.String("big"),
			Key: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i))}}})
	}
	_, err := e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
	if err != nil {
		code, msg := apiErr(err)
		if len(msg) > 300 {
			msg = msg[:300]
		}
		t.Fatalf("TransactWriteItems of %d deletes: %s %q (%d items left)", n, code, msg, len(e.scanAll("big")))
	}
	// Applied whole: nothing left half-done.
	if got := len(e.scanAll("big")); got != 0 {
		t.Fatalf("TransactWriteItems of %d deletes left %d items", n, got)
	}
	if !during {
		return
	}
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	got := 0
	if err := e.srv.Backup().ReadBackup(ctx, arn, func(it types.Item) error {
		if it["pad"].S != pad {
			t.Fatalf("backup holds %s with another value", it["pk"].S)
		}
		got++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got != n {
		t.Fatalf("backup taken before the deletes holds %d items, want %d", got, n)
	}
}

// Review test. BatchWriteItem sizes a delete by its key (engine/batch.go,
// batchTxBytes), so 25 deletes of ~400 KB items go in one transaction;
// during an on-demand backup their old images (~10.2 MB) are journaled in
// it.
func TestReviewBatchDeletesDuringBackupExceedTxLimit(t *testing.T) {
	t.Run("control-without-backup", func(t *testing.T) { batchDeletes(t, false) })
	t.Run("during-backup", func(t *testing.T) { batchDeletes(t, true) })
}

func batchDeletes(t *testing.T, during bool) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("bigb")
	pad := strings.Repeat("x", 409_000)
	const n = 25
	for i := range n {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("bigb"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "pad": s(pad)}}); err != nil {
			t.Fatal(err)
		}
	}
	if during {
		if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("bigb"), BackupName: aws.String("bak")}); err != nil {
			t.Fatal(err)
		}
	}
	var reqs []ddb.WriteRequest
	for i := range n {
		reqs = append(reqs, ddb.WriteRequest{DeleteRequest: &ddb.DeleteRequest{Key: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i))}}})
	}
	out, err := e.client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddb.WriteRequest{"bigb": reqs}})
	if err != nil {
		code, msg := apiErr(err)
		if len(msg) > 300 {
			msg = msg[:300]
		}
		t.Fatalf("BatchWriteItem of %d deletes: %s %q", n, code, msg)
	}
	t.Logf("unprocessed: %d", len(out.UnprocessedItems["bigb"]))
}
