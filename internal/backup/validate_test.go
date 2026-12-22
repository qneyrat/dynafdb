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
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// TestValidationMessages pins the texts measured on Amazon DynamoDB by the
// ExtendDB suite (DynamoDB Local implements none of these operations).
func TestValidationMessages(t *testing.T) {
	e := newEnv(t, backup.Config{})
	e.createSimple("val")
	tbl := "arn:aws:dynamodb:us-east-1:123456789012:table/val"
	missing := tbl + "/backup/01700000000000-abcdef12"
	short := "Member must have length greater than or equal to 3"
	pattern := "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
	period := "at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy constraint: Member must have value"
	flagNull := "Value null at 'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' failed to satisfy constraint: Member must not be null"
	cases := []struct{ op, body, typ, msg string }{
		{"CreateBackup", `{"TableName":"val","BackupName":"ab"}`, "ValidationException", "1 validation error detected: Value 'ab' at 'backupName' failed to satisfy constraint: " + short},
		{"CreateBackup", `{"TableName":"val","BackupName":"a!"}`, "ValidationException", "2 validation errors detected: Value 'a!' at 'backupName' failed to satisfy constraint: " + short + "; Value 'a!' at 'backupName' failed to satisfy constraint: " + pattern},
		{"CreateBackup", `{"TableName":"t t","BackupName":"fine"}`, "ValidationException", "1 validation error detected: Value 't t' at 'tableName' failed to satisfy constraint: " + pattern},
		{"CreateBackup", `{"TableName":"nope","BackupName":"fine"}`, "TableNotFoundException", "Table not found: nope"},
		{"ListBackups", `{"TableName":"ab"}`, "ValidationException", "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: " + short},
		{"ListBackups", `{"BackupType":"user"}`, "ValidationException", "1 validation error detected: Value 'user' at 'backupType' failed to satisfy constraint: Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]"},
		{"ListBackups", `{"BackupType":"BAD","Limit":0}`, "ValidationException", "2 validation errors detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1; Value 'BAD' at 'backupType' failed to satisfy constraint: Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]"},
		{"ListBackups", `{"TimeRangeLowerBound":20,"TimeRangeUpperBound":10}`, "ValidationException", backup.MsgTimeRange},
		{"DescribeBackup", `{}`, "ValidationException", "Invalid Backup ARN"},
		{"DescribeBackup", `{"BackupArn":"` + missing + `"}`, "BackupNotFoundException", "Backup not found: " + missing},
		{"DescribeBackup", `{"BackupArn":"` + tbl + `/backup/*"}`, "ValidationException", "Invalid Backup ARN"},
		{"DescribeBackup", `{"BackupArn":"` + tbl + `/backup/01700000000000-abcdef1"}`, "ValidationException", "Invalid Request: BackupArn is not valid"},
		{"DeleteBackup", `{"BackupArn":"` + strings.Replace(missing, "123456789012", "111111111111", 1) + `"}`, "AccessDeniedException", "Access is denied"},
		{"RestoreTableFromBackup", `{"BackupArn":"x","TargetTableName":"ab"}`, "ValidationException", "Invalid Backup ARN"},
		{"RestoreTableFromBackup", `{"BackupArn":"` + tbl + `/backup/bad","TargetTableName":"ab"}`, "ValidationException", backup.MsgTargetNameLength},
		{"RestoreTableFromBackup", `{"BackupArn":"` + missing + `"}`, "ValidationException", backup.MsgTableNameRequired},
		{"RestoreTableFromBackup", `{"BackupArn":"` + missing + `","TargetTableName":"a b"}`, "ValidationException", "1 validation error detected: Value 'a b' at 'targetTableName' failed to satisfy constraint: " + pattern},
		{"RestoreTableFromBackup", `{"BackupArn":"` + missing + `","TargetTableName":"val-r","GlobalSecondaryIndexOverride":[{"IndexName":"ab","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}],"LocalSecondaryIndexOverride":[{"IndexName":"g i","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}]}`,
			"ValidationException", "2 validation errors detected: Value 'g i' at 'localSecondaryIndexOverride.1.member.indexName' failed to satisfy constraint: " + pattern + "; Value 'ab' at 'globalSecondaryIndexOverride.1.member.indexName' failed to satisfy constraint: " + short},
		{"RestoreTableFromBackup", `{"BackupArn":"` + strings.ToUpper(missing[len(missing)-8:]) + `"}`, "ValidationException", "Invalid Backup ARN"},
		{"DescribeContinuousBackups", `{}`, "ValidationException", backup.MsgTableNameRequired},
		{"DescribeContinuousBackups", `{"TableName":"nope"}`, "TableNotFoundException", "Table not found: nope"},
		{"UpdateContinuousBackups", `{"TableName":"val"}`, "ValidationException", "1 validation error detected: Value null at 'pointInTimeRecoverySpecification' failed to satisfy constraint: Member must not be null"},
		{"UpdateContinuousBackups", `{"TableName":"a","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true}}`, "ValidationException", "1 validation error detected: Value 'a' at 'tableName' failed to satisfy constraint: " + short},
		{"UpdateContinuousBackups", `{"TableName":"val","PointInTimeRecoverySpecification":{}}`, "ValidationException", "1 validation error detected: " + flagNull},
		{"UpdateContinuousBackups", `{"TableName":"val","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true,"RecoveryPeriodInDays":36}}`, "ValidationException", "1 validation error detected: Value '36' " + period + " less than or equal to 35"},
		{"UpdateContinuousBackups", `{"TableName":"nope","PointInTimeRecoverySpecification":{"RecoveryPeriodInDays":0}}`, "ValidationException", "2 validation errors detected: Value '0' " + period + " greater than or equal to 1; " + flagNull},
		{"UpdateContinuousBackups", `{"TableName":"val","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":false,"RecoveryPeriodInDays":7}}`, "ValidationException", backup.MsgPeriodOnDisable},
		{"UpdateContinuousBackups", `{"TableName":"nope","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true}}`, "TableNotFoundException", "Table not found: nope"},
	}
	for _, c := range cases {
		st, typ, msg := e.raw(c.op, c.body)
		if st != 400 || typ != c.typ || msg != c.msg {
			t.Errorf("%s %s:\n got %d %s %q\nwant %s %q", c.op, c.body, st, typ, msg, c.typ, c.msg)
		}
	}
	// A disable of a table without recovery answers the disabled shape;
	// CreateBackup accepts the table's ARN.
	if st, _, body := e.raw("UpdateContinuousBackups", `{"TableName":"val","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":false}}`); st != 200 ||
		body != `{"ContinuousBackupsDescription":{"ContinuousBackupsStatus":"ENABLED","PointInTimeRecoveryDescription":{"PointInTimeRecoveryStatus":"DISABLED"}}}` {
		t.Errorf("disable: %d %s", st, body)
	}
	if st, _, body := e.raw("CreateBackup", `{"TableName":"`+tbl+`","BackupName":"by-arn"}`); st != 200 || !strings.Contains(body, tbl+"/backup/") {
		t.Errorf("CreateBackup by ARN: %d %s", st, body)
	}
}

// TestListBackups pages and filters.
func TestListBackups(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("lba")
	e.createSimple("lbb")
	var arns []string
	var times []time.Time
	for i := range 5 {
		tb := "lba"
		if i == 2 {
			tb = "lbb"
		}
		r, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String(tb), BackupName: aws.String(fmt.Sprintf("b%d-x", i))})
		if err != nil {
			t.Fatal(err)
		}
		arns = append(arns, *r.BackupDetails.BackupArn)
		times = append(times, *r.BackupDetails.BackupCreationDateTime)
		e.clock.Add(2 * time.Second)
	}
	e.runJobs()
	list := func(in *dynamodb.ListBackupsInput) (out []string) {
		for {
			r, err := e.client.ListBackups(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			for _, b := range r.BackupSummaries {
				out = append(out, *b.BackupArn)
				if b.BackupStatus != ddb.BackupStatusAvailable || *b.BackupSizeBytes != 0 || b.BackupType != ddb.BackupTypeUser {
					t.Fatalf("summary %+v", b)
				}
			}
			if r.LastEvaluatedBackupArn == nil {
				return out
			}
			if *r.LastEvaluatedBackupArn != out[len(out)-1] {
				t.Fatalf("cursor %s", *r.LastEvaluatedBackupArn)
			}
			in.ExclusiveStartBackupArn = r.LastEvaluatedBackupArn
		}
	}
	eq := func(what string, got, want []string) {
		t.Helper()
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("%s = %v, want %v", what, got, want)
		}
	}
	eq("all", list(&dynamodb.ListBackupsInput{}), arns)
	eq("paged", list(&dynamodb.ListBackupsInput{Limit: aws.Int32(2)}), arns)
	eq("lba", list(&dynamodb.ListBackupsInput{TableName: aws.String("lba"), Limit: aws.Int32(1)}), []string{arns[0], arns[1], arns[3], arns[4]})
	eq("system", list(&dynamodb.ListBackupsInput{BackupType: ddb.BackupTypeFilterSystem}), nil)
	eq("range", list(&dynamodb.ListBackupsInput{TimeRangeLowerBound: aws.Time(times[1]), TimeRangeUpperBound: aws.Time(times[3])}), arns[1:3])
	_, err := e.client.ListBackups(ctx, &dynamodb.ListBackupsInput{TableName: aws.String("lbb"), ExclusiveStartBackupArn: aws.String(arns[0])})
	e.wantErr(err, "ValidationException", backup.MsgCursorTable)
}

// TestUnknownResult replays CreateBackup, RestoreTableFromBackup and
// UpdateContinuousBackups after commit_unknown_result: one backup, one
// table, one base (decision D11).
func TestUnknownResult(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("unk")
	w := &writer{e: e, table: "unk", n: 40, model: map[string]map[string]ddb.AttributeValue{}}
	_, want := w.round(t, 80, 3)
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.UnknownNext(1)
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("unk"), BackupName: aws.String("once")})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	lb, err := e.client.ListBackups(ctx, &dynamodb.ListBackupsInput{})
	if err != nil || len(lb.BackupSummaries) != 1 {
		t.Fatalf("ListBackups = %+v %v", lb, err)
	}
	f.UnknownNext(1)
	if _, err := e.client.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: cb.BackupDetails.BackupArn, TargetTableName: aws.String("unk-r")}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "restored", e.scanAll("unk-r"), want)
	f.UnknownNext(1)
	e.enablePITR("unk", 2)
	e.runJobs()
	if d := e.pitr("unk"); d.EarliestRestorableDateTime == nil || *d.RecoveryPeriodInDays != 2 {
		t.Fatalf("PITR = %+v", d)
	}
}

// TestTableDroppedDuringBackup: DeleteTable while an on-demand backup is
// copied keeps the table's data (DELETING, catalog.DropGuard) until the
// backup is done; the backup is the table at the request, then the table
// goes.
func TestTableDroppedDuringBackup(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("drp")
	w := &writer{e: e, table: "drp", n: 40, model: map[string]map[string]ddb.AttributeValue{}}
	_, want := w.round(t, 80, 5)
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("drp"), BackupName: aws.String("kept")})
	if err != nil {
		t.Fatal(err)
	}
	w.round(t, 40, 6) // journaled, undone in the backup
	dt, err := e.client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("drp")})
	if err != nil || dt.TableDescription.TableStatus != ddb.TableStatusDeleting {
		t.Fatalf("DeleteTable = %+v %v", dt, err)
	}
	if st, _ := e.status("drp"); st != "DELETING" {
		t.Fatalf("drp is %s while its backup is copied", st)
	}
	e.runJobs()
	_, err = e.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("drp")})
	e.wantErr(err, "ResourceNotFoundException", "")
	d, err := e.client.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: cb.BackupDetails.BackupArn})
	if err != nil || d.BackupDescription.BackupDetails.BackupStatus != ddb.BackupStatusAvailable {
		t.Fatalf("DescribeBackup = %+v %v", d, err)
	}
	if _, err := e.client.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: cb.BackupDetails.BackupArn, TargetTableName: aws.String("drp")}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "restored", e.scanAll("drp"), want)
}

// TestPITRTableDroppedDuringBackup: a PITR table deleted while an
// on-demand backup of it is copied; the maintenance job runs between the
// copy and the undo phase and must keep the journal the undo needs.
func TestPITRTableDroppedDuringBackup(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.createSimple("pdr")
	w := &writer{e: e, table: "pdr", n: 60, model: map[string]map[string]ddb.AttributeValue{}}
	w.round(t, 120, 7)
	e.enablePITR("pdr", 0)
	e.runJobs()
	_, want := w.round(t, 60, 8)
	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("pdr"), BackupName: aws.String("kept")})
	if err != nil {
		t.Fatal(err)
	}
	w.round(t, 120, 9) // after the backup: must be undone
	if _, err := e.client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("pdr")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runJobs() // copy, then maintenance (older job), then undo
	if _, err := e.client.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: cb.BackupDetails.BackupArn, TargetTableName: aws.String("pdr")}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "restored", e.scanAll("pdr"), want)
}
