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
	"github.com/qneyrat/dynafdb/internal/catalog"
)

// createIndexed creates a table with a sort key, an LSI, a GSI, a stream
// and TTL, then fills it with n items.
func (e *env) createIndexed(name string, n int) {
	e.t.Helper()
	ctx := context.Background()
	_, err := e.client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(name),
		AttributeDefinitions: []ddb.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddb.ScalarAttributeTypeN},
			{AttributeName: aws.String("g"), AttributeType: ddb.ScalarAttributeTypeS},
			{AttributeName: aws.String("l"), AttributeType: ddb.ScalarAttributeTypeS},
		},
		KeySchema: []ddb.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddb.KeyTypeRange},
		},
		LocalSecondaryIndexes: []ddb.LocalSecondaryIndex{{
			IndexName:  aws.String("byl"),
			KeySchema:  []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}, {AttributeName: aws.String("l"), KeyType: ddb.KeyTypeRange}},
			Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll},
		}},
		GlobalSecondaryIndexes: []ddb.GlobalSecondaryIndex{{
			IndexName:  aws.String("byg"),
			KeySchema:  []ddb.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: ddb.KeyTypeHash}},
			Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeKeysOnly},
		}},
		BillingMode:         ddb.BillingModePayPerRequest,
		StreamSpecification: &ddb.StreamSpecification{StreamEnabled: aws.Bool(true), StreamViewType: ddb.StreamViewTypeNewImage},
	})
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.client.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{TableName: aws.String(name),
		TimeToLiveSpecification: &ddb.TimeToLiveSpecification{AttributeName: aws.String("exp"), Enabled: aws.Bool(true)}}); err != nil {
		e.t.Fatal(err)
	}
	for i := range n {
		e.put(name, i, 0)
	}
}

// put writes item i (partition p<i%7>, sort key i) at version v.
func (e *env) put(table string, i, v int) {
	e.t.Helper()
	it := map[string]ddb.AttributeValue{
		"pk":  s(fmt.Sprintf("p%d", i%7)),
		"sk":  n(fmt.Sprint(i)),
		"v":   n(fmt.Sprint(v)),
		"l":   s(fmt.Sprintf("l%03d", i)),
		"doc": &ddb.AttributeValueMemberM{Value: map[string]ddb.AttributeValue{"tags": &ddb.AttributeValueMemberSS{Value: []string{"a", fmt.Sprint(i)}}, "ok": &ddb.AttributeValueMemberBOOL{Value: i%2 == 0}}},
	}
	if i%3 != 0 {
		it["g"] = s(fmt.Sprintf("g%d", i%5))
	}
	if i%11 == 0 {
		it["big"] = s(strings.Repeat("x", 120_000)) // two chunks
	}
	if _, err := e.client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String(table), Item: it}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) queryIndex(table, index, attr, value string) []string {
	e.t.Helper()
	var out []string
	r, err := e.client.Query(context.Background(), &dynamodb.QueryInput{TableName: aws.String(table), IndexName: aws.String(index),
		KeyConditionExpression: aws.String("#a = :v"), ExpressionAttributeNames: map[string]string{"#a": attr},
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":v": s(value)}})
	if err != nil {
		e.t.Fatal(err)
	}
	for _, it := range r.Items {
		out = append(out, canon(it))
	}
	return out
}

func TestBackupRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 13})
	c := e.client
	e.createIndexed("src", 60)
	want := e.scanAll("src")

	cb, err := c.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("src"), BackupName: aws.String("bk1")})
	if err != nil {
		t.Fatal(err)
	}
	arn := *cb.BackupDetails.BackupArn
	if cb.BackupDetails.BackupStatus != ddb.BackupStatusCreating || !strings.HasPrefix(arn, "arn:aws:dynamodb:us-east-1:123456789012:table/src/backup/") {
		t.Fatalf("CreateBackup = %+v", cb.BackupDetails)
	}
	// Restoring a backup still CREATING is refused; so is deleting it.
	_, err = c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("dst")})
	e.wantErr(err, "BackupInUseException", "")
	_, err = c.DeleteBackup(ctx, &dynamodb.DeleteBackupInput{BackupArn: aws.String(arn)})
	e.wantErr(err, "BackupInUseException", "")
	// Writes after CreateBackup are not in the backup.
	e.put("src", 1000, 1)
	e.put("src", 3, 9)
	e.runJobs()

	db, err := c.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: aws.String(arn)})
	if err != nil {
		t.Fatal(err)
	}
	d := db.BackupDescription
	if d.BackupDetails.BackupStatus != ddb.BackupStatusAvailable || *d.BackupDetails.BackupSizeBytes <= 0 ||
		*d.SourceTableDetails.ItemCount != 60 || d.SourceTableDetails.BillingMode != ddb.BillingModePayPerRequest ||
		len(d.SourceTableFeatureDetails.GlobalSecondaryIndexes) != 1 || len(d.SourceTableFeatureDetails.LocalSecondaryIndexes) != 1 ||
		d.SourceTableFeatureDetails.StreamDescription == nil || d.SourceTableFeatureDetails.TimeToLiveDescription == nil {
		t.Fatalf("DescribeBackup = %+v %+v %+v", d.BackupDetails, d.SourceTableDetails, d.SourceTableFeatureDetails)
	}

	r, err := c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("dst")})
	if err != nil {
		t.Fatal(err)
	}
	td := r.TableDescription
	if td.TableStatus != ddb.TableStatusCreating || td.RestoreSummary == nil || *td.RestoreSummary.SourceBackupArn != arn ||
		!*td.RestoreSummary.RestoreInProgress || td.DeletionProtectionEnabled != nil {
		t.Fatalf("restore response = %+v", td)
	}
	// While CREATING: reads are refused, DeleteTable too, and the same
	// backup or name cannot be restored again.
	_, err = c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("dst"), Key: map[string]ddb.AttributeValue{"pk": s("p0"), "sk": n("0")}})
	e.wantErr(err, "ResourceNotFoundException", "")
	_, err = c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("dst")})
	e.wantErr(err, "ResourceInUseException", "")
	_, err = c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("dst")})
	e.wantErr(err, "TableInUseException", "Table: dst is already being restored from backup: "+arn)
	_, err = c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("dst2")})
	e.wantErr(err, "BackupInUseException", "")
	_, err = c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("src")})
	e.wantErr(err, "TableAlreadyExistsException", "Table already exists: src")
	_, err = c.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("dst"), BackupName: aws.String("early")})
	e.wantErr(err, "TableNotFoundException", "Table not found: dst")

	e.runJobs()
	st, rs := e.status("dst")
	if st != "ACTIVE" || rs != nil {
		t.Fatalf("dst = %s %+v", st, rs)
	}
	diff(t, "restored", e.scanAll("dst"), want)
	for _, g := range []string{"g0", "g1", "g2", "g3", "g4"} {
		if got, w := e.queryIndex("dst", "byg", "g", g), e.queryIndex("src", "byg", "g", g); len(got) == 0 || len(got) > len(w)+1 {
			t.Fatalf("GSI %s: %d items, source %d", g, len(got), len(w))
		}
	}
	if got := e.queryIndex("dst", "byl", "pk", "p1"); len(got) != 9 {
		t.Fatalf("LSI p1: %d items", len(got))
	}
	dt, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("dst")})
	if err != nil {
		t.Fatal(err)
	}
	if dt.Table.StreamSpecification != nil || *dt.Table.ItemCount != 60 || len(dt.Table.GlobalSecondaryIndexes) != 1 ||
		dt.Table.GlobalSecondaryIndexes[0].IndexStatus != ddb.IndexStatusActive {
		t.Fatalf("restored table = %+v", dt.Table)
	}
	ttl, err := c.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: aws.String("dst")})
	if err != nil || ttl.TimeToLiveDescription.TimeToLiveStatus != ddb.TimeToLiveStatusDisabled {
		t.Fatalf("TTL of the restored table = %+v %v", ttl, err)
	}
	// The restored table takes writes; the source was not touched.
	e.put("dst", 2000, 1)
	if got := e.scanAll("src"); len(got) != 61 {
		t.Fatalf("source has %d items", len(got))
	}

	// The backup outlives its table.
	if _, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("src")}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	lb, err := c.ListBackups(ctx, &dynamodb.ListBackupsInput{TableName: aws.String("src")})
	if err != nil || len(lb.BackupSummaries) != 1 || *lb.BackupSummaries[0].BackupArn != arn {
		t.Fatalf("ListBackups = %+v %v", lb, err)
	}
	// What CreateTable refuses as not supported, a restore does too.
	_, err = c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("src"),
		SSESpecificationOverride: &ddb.SSESpecification{Enabled: aws.Bool(true), SSEType: ddb.SSETypeKms, KMSMasterKeyId: aws.String("alias/k")}})
	e.wantErr(err, "ValidationException", catalog.MsgNoKMSKey)
	if _, err := c.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("src"),
		GlobalSecondaryIndexOverride: []ddb.GlobalSecondaryIndex{}, LocalSecondaryIndexOverride: []ddb.LocalSecondaryIndex{},
		SSESpecificationOverride: &ddb.SSESpecification{Enabled: aws.Bool(true), SSEType: ddb.SSETypeKms}}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "restored after drop", e.scanAll("src"), want)
	dt, err = c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("src")})
	if err != nil || len(dt.Table.GlobalSecondaryIndexes) != 0 || len(dt.Table.AttributeDefinitions) != 2 ||
		dt.Table.SSEDescription == nil || dt.Table.SSEDescription.SSEType != ddb.SSETypeKms {
		t.Fatalf("restored with overrides = %+v %v", dt.Table, err)
	}

	del, err := c.DeleteBackup(ctx, &dynamodb.DeleteBackupInput{BackupArn: aws.String(arn)})
	if err != nil || del.BackupDescription.BackupDetails.BackupStatus != ddb.BackupStatusDeleted {
		t.Fatalf("DeleteBackup = %+v %v", del, err)
	}
	_, err = c.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: aws.String(arn)})
	e.wantErr(err, "BackupNotFoundException", "Backup not found: "+arn)
}
