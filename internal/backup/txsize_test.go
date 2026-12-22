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

// A TransactWriteItems whose transaction stays under FoundationDB's 10 MB
// with its journal records commits, also close to the limit: 8 Puts of
// 385 KB over items of 385 KB during an on-demand backup write about
// 3.1 MB of items and 6.2 MB of journal (new and old images), a valid
// request of 3.1 MB: it commits at its first run, nothing journaled
// apart.
func TestTransactNearTxLimitDuringBackup(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("near")
	const n = 8
	item := func(i int, c string) map[string]ddb.AttributeValue {
		return map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "pad": s(strings.Repeat(c, 385_000))}
	}
	for i := range n {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("near"), Item: item(i, "x")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("near"), BackupName: aws.String("bak")}); err != nil {
		t.Fatal(err)
	}
	var items []ddb.TransactWriteItem
	for i := range n {
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: aws.String("near"), Item: item(i, "y")}})
	}
	if _, err := e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}); err != nil {
		code, msg := apiErr(err)
		t.Fatalf("TransactWriteItems of %d puts of 385 KB during a backup: %s %.300q", n, code, msg)
	}
	got := e.scanAll("near")
	if len(got) != n {
		t.Fatalf("%d items, want %d", len(got), n)
	}
	for k, v := range got {
		if !strings.Contains(v, "yyyy") || strings.Contains(v, "xxxx") {
			t.Fatalf("item %s not overwritten", k)
		}
	}
}

// A TransactWriteItems whose journaled writes are followed by writes that
// are not journaled: 22 deletes of 380 KB items on a table being backed up
// (8.4 MB of old images), then 9 Puts of 399 KB on another table (a
// 3.6 MB request). Its first run cannot commit (about 12 MB); the client
// must never get a 500, nor a half-applied write. The rerun after the old
// images were journaled apart (engine.PrepareLargeWrite) fits: the whole
// write applies, and the backup holds the first table as it was.
func TestTransactTailPastTxLimit(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("tailb")
	e.createSimple("tailo")
	const nd, np = 22, 9
	pad := strings.Repeat("x", 380_000)
	for i := range nd {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("tailb"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "pad": s(pad)}}); err != nil {
			t.Fatal(err)
		}
	}
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("tailb"), BackupName: aws.String("bak")})
	if err != nil {
		t.Fatal(err)
	}
	var items []ddb.TransactWriteItem
	for i := range nd {
		items = append(items, ddb.TransactWriteItem{Delete: &ddb.Delete{TableName: aws.String("tailb"),
			Key: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i))}}})
	}
	for i := range np {
		items = append(items, ddb.TransactWriteItem{Put: &ddb.Put{TableName: aws.String("tailo"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("p%02d", i)), "pad": s(strings.Repeat("y", 399_000))}}})
	}
	if _, err := e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items}); err != nil {
		code, msg := apiErr(err)
		t.Fatalf("TransactWriteItems past the limit at its first run: %s %.300q (tailb %d items, tailo %d)",
			code, msg, len(e.scanAll("tailb")), len(e.scanAll("tailo")))
	}
	if got := len(e.scanAll("tailb")); got != 0 {
		t.Fatalf("%d items left in tailb, want 0", got)
	}
	if got := len(e.scanAll("tailo")); got != np {
		t.Fatalf("%d items in tailo, want %d", got, np)
	}
	e.runOnly(backup.KindBackupCopy, backup.KindBackupUndo)
	n := 0
	if err := e.srv.Backup().ReadBackup(ctx, *cb.BackupDetails.BackupArn, func(it types.Item) error {
		if it["pad"].S != pad {
			t.Fatalf("backup holds %s with another value", it["pk"].S)
		}
		n++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if n != nd {
		t.Fatalf("backup holds %d items, want %d", n, nd)
	}
}
