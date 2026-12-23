package export_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/export"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// kinds are the job kinds an export or import runs.
var kinds = []string{backup.KindMaterializeBase, backup.KindMaterializeLog, export.KindJoin, export.KindFiles,
	export.KindFinish, export.KindFail, export.KindList, export.KindLoad}

// failing returns a registry with the real handlers of kinds (OnComplete
// and OnFail included), but the step of kind replaced by fail: its error
// fails the step (nil: the step commits whatever fail wrote, or fails at
// commit), and the job fails at the first failure.
func (e *env) failing(kind string, fail func(tr fdb.Transaction) error) *jobs.Registry {
	e.t.Helper()
	reg := jobs.NewRegistry()
	for _, k := range kinds {
		h, ok := e.reg.Lookup(k)
		if !ok {
			e.t.Fatalf("no handler for %s", k)
		}
		if k == kind {
			h.MaxFailures = 1
			h.Step = func(_ context.Context, tr fdb.Transaction, _ *jobs.Task) (jobs.Step, error) {
				return jobs.Step{}, fail(tr)
			}
		}
		reg.Register(k, h)
	}
	return reg
}

// drain runs reg's jobs until none is left (failures included), with a
// short retry budget.
func (e *env) drain(reg *jobs.Registry) {
	e.t.Helper()
	e.db.SetRetryBudget(300 * time.Millisecond)
	defer e.db.SetRetryBudget(0)
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "drain", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for range 500 {
		if n, err := r.RunOnce(e.ctx); err == nil && n == 0 {
			return
		}
	}
	e.t.Fatal("jobs do not end")
}

// failedJob reports whether a job of kind is FAILED.
func (e *env) failedJob(kind string) bool {
	e.t.Helper()
	list, err := e.q.List(e.ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, j := range list {
		if j.Kind == kind && j.Status == jobs.StatusFailed {
			return true
		}
	}
	return false
}

// released checks that an export left nothing behind: no image, and no
// pin (PITR can be disabled and enabled again: enabling a disabled state
// still pinned is refused).
func (e *env) released(table string, images ...string) {
	e.t.Helper()
	for _, img := range images {
		if items, bytes, err := e.srv.Backup().Store().Stats(e.ctx, img); err != nil || items != 0 || bytes != 0 {
			e.t.Fatalf("image %s: %d items, %d bytes, %v", img, items, bytes, err)
		}
	}
	for _, on := range []bool{false, true} {
		if _, err := e.client.UpdateContinuousBackups(e.ctx, &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String(table),
			PointInTimeRecoverySpecification: &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(on)}}); err != nil {
			e.t.Fatalf("PITR %v after the export: %v (cut still pinned)", on, err)
		}
	}
}

// TestJobFailureEndsExport: whatever makes a job of an export or import
// FAILED, the export or import ends FAILED in that transaction (OnFail),
// its cut unpinned and images dropped, or its table ACTIVE; nothing stays
// IN_PROGRESS. Before the hooks, only a handler error on the 20th attempt
// did (lastChance): an FDB error, a spent retry budget or a commit-time
// error left the export IN_PROGRESS with its cut pinned, or the table
// CREATING; so did a failed materialization or KindJoin.
func TestJobFailureEndsExport(t *testing.T) {
	big := make([]byte, 90_000)
	tooLarge := func(e *env) func(tr fdb.Transaction) error {
		return func(tr fdb.Transaction) error {
			for i := range 120 {
				tr.Set(e.db.Root.Pack(tuple.Tuple{"big", i}), big)
			}
			return nil
		}
	}
	full := []struct {
		name, kind string
		fail       func(e *env) func(tr fdb.Transaction) error
		msg        string
	}{
		{"files-fdb-error", export.KindFiles, func(*env) func(fdb.Transaction) error {
			return func(fdb.Transaction) error { return fdb.Error{Code: fdbx.CodeTransactionTooLarge} }
		}, "2101"},
		{"finish-commit-too-large", export.KindFinish, tooLarge, "2101"},
		{"materialize-base", backup.KindMaterializeBase, func(*env) func(fdb.Transaction) error {
			return func(fdb.Transaction) error { return errors.New("injected") }
		}, "materializing"},
		{"materialize-log-retry-budget", backup.KindMaterializeLog, func(*env) func(fdb.Transaction) error {
			return func(fdb.Transaction) error { return fdb.Error{Code: fdbx.CodeNotCommitted} }
		}, "materializing"},
	}
	for _, tc := range full {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, export.Config{Segments: 2})
			e.createTable("src")
			e.put(nil, "src", rich("a", 1, "g"))
			e.enablePITR("src")
			out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "src"), S3Bucket: aws.String("bkt")})
			if err != nil {
				t.Fatal(err)
			}
			e.drain(e.failing(tc.kind, tc.fail(e)))
			if !e.failedJob(tc.kind) {
				t.Fatalf("no FAILED %s job", tc.kind)
			}
			d := e.describeExport(*out.ExportDescription.ExportArn)
			if d.ExportStatus != ddb.ExportStatusFailed || aws.ToString(d.FailureCode) != "UnknownError" || !strings.Contains(aws.ToString(d.FailureMessage), tc.msg) {
				t.Fatalf("export %s %s %q, want FAILED UnknownError with %q", d.ExportStatus, aws.ToString(d.FailureCode), aws.ToString(d.FailureMessage), tc.msg)
			}
			e.released("src", "x-"+e.exportID(*d.ExportArn))
		})
	}

	// Incremental: one materialization fails; the other, still running,
	// sees its pin gone and writes nothing into the dropped images.
	t.Run("incremental-one-materialization-fails", func(t *testing.T) {
		e := newEnv(t, export.Config{Segments: 2, MinIncremental: -1})
		e.createTable("inc")
		e.put(nil, "inc", rich("a", 1, "g"))
		e.enablePITR("inc")
		e.clock.Add(time.Minute)
		from := e.clock.Now()
		e.clock.Add(time.Second)
		e.put(nil, "inc", rich("b", 2, "g"))
		e.put(nil, "inc", rich("a", 1, "h"))
		e.clock.Add(time.Second)
		to := e.clock.Now()
		e.clock.Add(2 * time.Second)
		out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "inc"), S3Bucket: aws.String("bkt"),
			ExportType: ddb.ExportTypeIncrementalExport, IncrementalExportSpecification: &ddb.IncrementalExportSpecification{ExportFromTime: aws.Time(from), ExportToTime: aws.Time(to)}})
		if err != nil {
			t.Fatal(err)
		}
		id := e.exportID(*out.ExportDescription.ExportArn)
		// The base copy of the start state fails first (the changes job
		// stays pending meanwhile), then everything else runs.
		reg := e.failing(backup.KindMaterializeBase, func(fdb.Transaction) error { return errors.New("injected") })
		only := jobs.NewRegistry()
		for _, k := range []string{backup.KindMaterializeBase, export.KindFail} {
			h, _ := reg.Lookup(k)
			only.Register(k, h)
		}
		e.drain(only)
		if d := e.describeExport(*out.ExportDescription.ExportArn); d.ExportStatus != ddb.ExportStatusFailed {
			t.Fatalf("export %s after the failed materialization", d.ExportStatus)
		}
		e.drain(reg)
		e.released("inc", "x-"+id+"-changes", "x-"+id+"-from")
	})

	// KindJoin (default MaxFailures) and the import kinds.
	t.Run("join-fails", func(t *testing.T) {
		e := newEnv(t, export.Config{Segments: 2, MinIncremental: -1})
		e.createTable("inc")
		e.put(nil, "inc", rich("a", 1, "g"))
		e.enablePITR("inc")
		e.clock.Add(time.Minute)
		from := e.clock.Now()
		e.clock.Add(time.Second)
		to := e.clock.Now()
		e.clock.Add(2 * time.Second)
		out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "inc"), S3Bucket: aws.String("bkt"),
			ExportType: ddb.ExportTypeIncrementalExport, IncrementalExportSpecification: &ddb.IncrementalExportSpecification{ExportFromTime: aws.Time(from), ExportToTime: aws.Time(to)}})
		if err != nil {
			t.Fatal(err)
		}
		e.drain(e.failing(export.KindJoin, func(fdb.Transaction) error { return fdb.Error{Code: fdbx.CodeTransactionTooLarge} }))
		d := e.describeExport(*out.ExportDescription.ExportArn)
		if d.ExportStatus != ddb.ExportStatusFailed {
			t.Fatalf("export %s", d.ExportStatus)
		}
		id := e.exportID(*d.ExportArn)
		e.released("inc", "x-"+id+"-changes", "x-"+id+"-from")
	})
	for _, tc := range []struct {
		name, kind string
		fail       func(e *env) func(tr fdb.Transaction) error
	}{
		{"list-commit-too-large", export.KindList, tooLarge},
		{"load-retry-budget", export.KindLoad, func(*env) func(fdb.Transaction) error {
			return func(fdb.Transaction) error { return fdb.Error{Code: fdbx.CodeNotCommitted} }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, export.Config{})
			if _, err := e.s3.Put(e.ctx, "bkt", "src/data.json", []byte(`{"Item":{"pk":{"S":"a"},"sk":{"N":"1"}}}`+"\n")); err != nil {
				t.Fatal(err)
			}
			out, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson,
				S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String("src/")}, TableCreationParameters: tableParams("dst")})
			if err != nil {
				t.Fatal(err)
			}
			e.drain(e.failing(tc.kind, tc.fail(e)))
			if !e.failedJob(tc.kind) {
				t.Fatalf("no FAILED %s job", tc.kind)
			}
			if d := e.describeImport(*out.ImportTableDescription.ImportArn); d.ImportStatus != ddb.ImportStatusFailed || aws.ToString(d.FailureCode) != "UnknownError" {
				t.Fatalf("import %s %s %q", d.ImportStatus, aws.ToString(d.FailureCode), aws.ToString(d.FailureMessage))
			}
			if dt, err := e.client.DescribeTable(e.ctx, &dynamodb.DescribeTableInput{TableName: aws.String("dst")}); err != nil || dt.Table.TableStatus != ddb.TableStatusActive {
				t.Fatalf("table %v %v, want ACTIVE", dt, err)
			}
		})
	}
}
