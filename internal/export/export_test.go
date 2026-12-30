package export_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/klauspost/compress/zstd"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/export"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/types"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type env struct {
	t      *testing.T
	db     *fdbx.DB
	srv    *server.Server
	q      *jobs.Queue
	reg    *jobs.Registry
	clock  *clock
	client *dynamodb.Client
	s3     *export.MemStore
	ctx    context.Context
}

func newEnv(t *testing.T, cfg export.Config) *env {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	clk := &clock{t: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)}
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012", Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	q, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	eng := engine.New(cat)
	eng.Now = clk.Now
	reg := jobs.NewRegistry()
	mem := export.NewMemStore()
	mem.CreateBucket("bkt")
	if cfg.Objects == nil {
		cfg.Objects = mem
	}
	cfg.Now = clk.Now
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Jobs: reg,
		Backup: backup.Config{Now: clk.Now, Segments: 4, StepItems: 7, LatestLag: time.Second}, Export: cfg}, cat, eng)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	client := dynamodb.New(dynamodb.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(hs.URL), RetryMaxAttempts: 1,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "x", SecretAccessKey: "x", Source: "test"}, nil
		}),
	})
	return &env{t: t, db: db, srv: srv, q: q, reg: reg, clock: clk, client: client, s3: mem, ctx: ctx}
}

func (e *env) runJobs() {
	e.t.Helper()
	r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "test"}
	for range 1000 {
		n, err := r.RunOnce(e.ctx)
		if err != nil {
			e.t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
	e.t.Fatal("jobs do not end")
}

func s(v string) ddb.AttributeValue { return &ddb.AttributeValueMemberS{Value: v} }
func n(v string) ddb.AttributeValue { return &ddb.AttributeValueMemberN{Value: v} }

func apiErr(err error) (string, string) {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode(), ae.ErrorMessage()
	}
	if err == nil {
		return "", ""
	}
	return "?", err.Error()
}

func (e *env) wantErr(err error, code, msg string) {
	e.t.Helper()
	c, m := apiErr(err)
	if c != code || (msg != "" && m != msg) {
		e.t.Fatalf("error = %s %q, want %s %q", c, m, code, msg)
	}
}

func avJSON(v ddb.AttributeValue) any {
	switch x := v.(type) {
	case *ddb.AttributeValueMemberS:
		return map[string]any{"S": x.Value}
	case *ddb.AttributeValueMemberN:
		return map[string]any{"N": x.Value}
	case *ddb.AttributeValueMemberB:
		return map[string]any{"B": x.Value}
	case *ddb.AttributeValueMemberBOOL:
		return map[string]any{"BOOL": x.Value}
	case *ddb.AttributeValueMemberNULL:
		return map[string]any{"NULL": x.Value}
	case *ddb.AttributeValueMemberSS:
		l := append([]string(nil), x.Value...)
		sort.Strings(l)
		return map[string]any{"SS": l}
	case *ddb.AttributeValueMemberNS:
		l := append([]string(nil), x.Value...)
		sort.Strings(l)
		return map[string]any{"NS": l}
	case *ddb.AttributeValueMemberBS:
		l := make([]string, len(x.Value))
		for i, b := range x.Value {
			l[i] = string(b)
		}
		sort.Strings(l)
		return map[string]any{"BS": l}
	case *ddb.AttributeValueMemberL:
		l := []any{}
		for _, e := range x.Value {
			l = append(l, avJSON(e))
		}
		return map[string]any{"L": l}
	case *ddb.AttributeValueMemberM:
		m := map[string]any{}
		for k, e := range x.Value {
			m[k] = avJSON(e)
		}
		return map[string]any{"M": m}
	}
	return fmt.Sprintf("%T", v)
}

func canon(it map[string]ddb.AttributeValue) string {
	m := map[string]any{}
	for k, v := range it {
		m[k] = avJSON(v)
	}
	b, _ := json.Marshal(m)
	return string(b)
}

func keyOf(it map[string]ddb.AttributeValue) string {
	return canon(map[string]ddb.AttributeValue{"pk": it["pk"], "sk": it["sk"]})
}

func (e *env) scanAll(table string) map[string]string {
	e.t.Helper()
	out := map[string]string{}
	var start map[string]ddb.AttributeValue
	for {
		r, err := e.client.Scan(e.ctx, &dynamodb.ScanInput{TableName: aws.String(table), ExclusiveStartKey: start, ConsistentRead: aws.Bool(true)})
		if err != nil {
			e.t.Fatalf("scan %s: %v", table, err)
		}
		for _, it := range r.Items {
			out[keyOf(it)] = canon(it)
		}
		if r.LastEvaluatedKey == nil {
			return out
		}
		start = r.LastEvaluatedKey
	}
}

func diff(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	for k, w := range want {
		if g, ok := got[k]; !ok {
			t.Errorf("%s: missing %s (want %s)", what, k, w)
		} else if g != w {
			t.Errorf("%s: %s = %s, want %s", what, k, g, w)
		}
	}
	for k, g := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("%s: unexpected %s = %s", what, k, g)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

const arnPrefix = "arn:aws:dynamodb:us-east-1:123456789012:table/"

var gsi = []ddb.GlobalSecondaryIndex{{
	IndexName:  aws.String("g-index"),
	KeySchema:  []ddb.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: ddb.KeyTypeHash}},
	Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll},
}}

var defs = []ddb.AttributeDefinition{
	{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS},
	{AttributeName: aws.String("sk"), AttributeType: ddb.ScalarAttributeTypeN},
	{AttributeName: aws.String("g"), AttributeType: ddb.ScalarAttributeTypeS},
}

var keySchema = []ddb.KeySchemaElement{
	{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash},
	{AttributeName: aws.String("sk"), KeyType: ddb.KeyTypeRange},
}

func (e *env) createTable(name string) {
	e.t.Helper()
	_, err := e.client.CreateTable(e.ctx, &dynamodb.CreateTableInput{TableName: aws.String(name), AttributeDefinitions: defs, KeySchema: keySchema,
		GlobalSecondaryIndexes: gsi, BillingMode: ddb.BillingModePayPerRequest})
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) enablePITR(name string) {
	e.t.Helper()
	_, err := e.client.UpdateContinuousBackups(e.ctx, &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String(name),
		PointInTimeRecoverySpecification: &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(true)}})
	if err != nil {
		e.t.Fatal(err)
	}
	e.runJobs() // the base copy
}

// model is the expected content of a table.
type model map[string]map[string]ddb.AttributeValue

func (m model) canon() map[string]string {
	out := map[string]string{}
	for k, it := range m {
		out[k] = canon(it)
	}
	return out
}

func (m model) clone() model {
	out := model{}
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (e *env) put(m model, table string, it map[string]ddb.AttributeValue) {
	e.t.Helper()
	if _, err := e.client.PutItem(e.ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: it}); err != nil {
		e.t.Fatal(err)
	}
	if m != nil {
		m[keyOf(it)] = it
	}
}

func (e *env) del(m model, table string, pk, sk string) {
	e.t.Helper()
	k := map[string]ddb.AttributeValue{"pk": s(pk), "sk": n(sk)}
	if _, err := e.client.DeleteItem(e.ctx, &dynamodb.DeleteItemInput{TableName: aws.String(table), Key: k}); err != nil {
		e.t.Fatal(err)
	}
	delete(m, keyOf(k))
}

// rich returns an item with every attribute type.
func rich(pk string, sk int, g string) map[string]ddb.AttributeValue {
	it := map[string]ddb.AttributeValue{
		"pk":   s(pk),
		"sk":   n(fmt.Sprint(sk)),
		"num":  n("-12.5"),
		"big":  n("12345678901234567890123456789012345678"),
		"bin":  &ddb.AttributeValueMemberB{Value: []byte{0, 1, 2, 255, byte(sk)}},
		"ss":   &ddb.AttributeValueMemberSS{Value: []string{"a", "b\n\"c\""}},
		"ns":   &ddb.AttributeValueMemberNS{Value: []string{"1", "2.5", "-3"}},
		"bs":   &ddb.AttributeValueMemberBS{Value: [][]byte{[]byte("x"), {0xff, 0}}},
		"ok":   &ddb.AttributeValueMemberBOOL{Value: sk%2 == 0},
		"nul":  &ddb.AttributeValueMemberNULL{Value: true},
		"list": &ddb.AttributeValueMemberL{Value: []ddb.AttributeValue{s("é"), n("0"), &ddb.AttributeValueMemberL{Value: []ddb.AttributeValue{}}, &ddb.AttributeValueMemberM{Value: map[string]ddb.AttributeValue{}}}},
		"map": &ddb.AttributeValueMemberM{Value: map[string]ddb.AttributeValue{
			"inner":           &ddb.AttributeValueMemberM{Value: map[string]ddb.AttributeValue{"deep": &ddb.AttributeValueMemberL{Value: []ddb.AttributeValue{n("10000000000"), s("")}}}},
			"name with space": s("v"),
		}},
	}
	if g != "" {
		it["g"] = s(g)
	}
	return it
}

func (e *env) exportID(arn string) string { return arn[strings.LastIndex(arn, "/")+1:] }

func (e *env) describeExport(arn string) *ddb.ExportDescription {
	e.t.Helper()
	d, err := e.client.DescribeExport(e.ctx, &dynamodb.DescribeExportInput{ExportArn: aws.String(arn)})
	if err != nil {
		e.t.Fatal(err)
	}
	return d.ExportDescription
}

func (e *env) describeImport(arn string) *ddb.ImportTableDescription {
	e.t.Helper()
	d, err := e.client.DescribeImport(e.ctx, &dynamodb.DescribeImportInput{ImportArn: aws.String(arn)})
	if err != nil {
		e.t.Fatal(err)
	}
	return d.ImportTableDescription
}

func gunzip(t *testing.T, b []byte) []byte {
	t.Helper()
	z, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

type fileEntry struct {
	ItemCount     int64  `json:"itemCount"`
	MD5Checksum   string `json:"md5Checksum"`
	ETag          string `json:"etag"`
	DataFileS3Key string `json:"dataFileS3Key"`
}

// manifest reads an export's manifests and the lines of its data files.
func (e *env) manifest(prefix, id string) (map[string]any, []fileEntry, [][]byte) {
	e.t.Helper()
	dir := prefix + "/AWSDynamoDB/" + id + "/"
	for _, k := range []string{"_started", "manifest-summary.json", "manifest-files.json", "manifest-summary.checksum", "manifest-files.checksum"} {
		if _, ok := e.s3.Object("bkt", dir+k); !ok {
			e.t.Fatalf("missing s3://bkt/%s%s (have %v)", dir, k, e.s3.Keys("bkt", prefix))
		}
	}
	raw, _ := e.s3.Object("bkt", dir+"manifest-summary.json")
	var sum map[string]any
	if err := json.Unmarshal(raw, &sum); err != nil {
		e.t.Fatal(err)
	}
	raw, _ = e.s3.Object("bkt", dir+"manifest-files.json")
	var files []fileEntry
	var lines [][]byte
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		var f fileEntry
		if err := json.Unmarshal(sc.Bytes(), &f); err != nil {
			e.t.Fatal(err)
		}
		files = append(files, f)
		body, ok := e.s3.Object("bkt", f.DataFileS3Key)
		if !ok {
			e.t.Fatalf("missing data file %s", f.DataFileS3Key)
		}
		data := gunzip(e.t, body)
		cnt := int64(0)
		for _, l := range bytes.Split(data, []byte("\n")) {
			if len(l) > 0 {
				lines = append(lines, l)
				cnt++
			}
		}
		if cnt != f.ItemCount {
			e.t.Fatalf("%s: %d lines, manifest says %d", f.DataFileS3Key, cnt, f.ItemCount)
		}
	}
	return sum, files, lines
}

func tableParams(name string) *ddb.TableCreationParameters {
	return &ddb.TableCreationParameters{TableName: aws.String(name), AttributeDefinitions: defs, KeySchema: keySchema,
		GlobalSecondaryIndexes: gsi, BillingMode: ddb.BillingModePayPerRequest}
}

// TestExportImportRoundTrip exports a table at a point in time (both
// formats), imports each export into a new table and compares the tables
// item by item, every attribute type included, then queries the GSI the
// import built.
func TestExportImportRoundTrip(t *testing.T) {
	for _, noCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("noCache=%v", noCache), func(t *testing.T) { testRoundTrip(t, noCache) })
	}
}

// noCache: every import step reopens its source object and skips the
// rows already imported (the path of a worker taking a task over).
func testRoundTrip(t *testing.T, noCache bool) {
	e := newEnv(t, export.Config{Segments: 3, FileItems: 4, ImportRows: 2})
	if noCache {
		export.SetFileCache(e.srv.Export(), 0)
	}
	e.createTable("src")
	m := model{}
	for i := range 20 {
		g := ""
		if i%3 != 0 {
			g = fmt.Sprintf("g%d", i%4)
		}
		e.put(m, "src", rich(fmt.Sprintf("p%d", i%7), i, g))
	}
	e.enablePITR("src")
	e.clock.Add(time.Minute)
	e.put(m, "src", rich("late", 1, "g1"))
	e.del(m, "src", "p0", "0")
	at := e.clock.Now()
	want := m.clone()
	e.clock.Add(time.Minute)
	// After the export time: not exported.
	e.put(m, "src", rich("after", 1, "g1"))
	e.del(m, "src", "p1", "1")

	for _, format := range []ddb.ExportFormat{ddb.ExportFormatDynamodbJson, ddb.ExportFormatIon} {
		t.Run(string(format), func(t *testing.T) {
			e.t = t
			prefix := "exp-" + strings.ToLower(string(format))
			out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "src"),
				S3Bucket: aws.String("bkt"), S3Prefix: aws.String(prefix), ExportTime: aws.Time(at), ExportFormat: format, S3SseAlgorithm: ddb.S3SseAlgorithmAes256})
			if err != nil {
				t.Fatal(err)
			}
			d := out.ExportDescription
			if d.ExportStatus != ddb.ExportStatusInProgress || d.ExportType != ddb.ExportTypeFullExport || !d.ExportTime.Equal(at) || d.ClientToken == nil || d.TableId == nil {
				t.Fatalf("started: %+v", d)
			}
			e.runJobs()
			d = e.describeExport(*d.ExportArn)
			if d.ExportStatus != ddb.ExportStatusCompleted || *d.ItemCount != int64(len(want)) || d.EndTime == nil || d.BilledSizeBytes == nil {
				t.Fatalf("completed: %+v", d)
			}
			id := e.exportID(*d.ExportArn)
			if *d.ExportManifest != prefix+"/AWSDynamoDB/"+id+"/manifest-summary.json" {
				t.Fatalf("manifest %s", *d.ExportManifest)
			}
			sum, files, lines := e.manifest(prefix, id)
			if sum["itemCount"].(float64) != float64(len(want)) || sum["outputFormat"] != string(format) || sum["exportArn"] != *d.ExportArn || sum["version"] != "2020-06-30" {
				t.Fatalf("summary %v", sum)
			}
			if len(files) < 3 || len(lines) != len(want) {
				t.Fatalf("%d files, %d lines", len(files), len(lines))
			}
			for _, f := range files {
				ext := ".json.gz"
				if format == ddb.ExportFormatIon {
					ext = ".ion.gz"
				}
				if !strings.HasPrefix(f.DataFileS3Key, prefix+"/AWSDynamoDB/"+id+"/data/") || !strings.HasSuffix(f.DataFileS3Key, ext) {
					t.Fatalf("data file %s", f.DataFileS3Key)
				}
			}
			if format == ddb.ExportFormatDynamodbJson && !bytes.HasPrefix(lines[0], []byte(`{"Item":{`)) || format == ddb.ExportFormatIon && !bytes.HasPrefix(lines[0], []byte(`$ion_1_0 {Item:{`)) {
				t.Fatalf("line %s", lines[0])
			}

			target := "dst-" + strings.ToLower(string(format))
			inFormat := ddb.InputFormatDynamodbJson
			if format == ddb.ExportFormatIon {
				inFormat = ddb.InputFormatIon
			}
			started, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: inFormat, InputCompressionType: ddb.InputCompressionTypeGzip,
				S3BucketSource:          &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String(prefix + "/AWSDynamoDB/" + id + "/data/")},
				TableCreationParameters: tableParams(target)})
			if err != nil {
				t.Fatal(err)
			}
			if started.ImportTableDescription.ImportStatus != ddb.ImportStatusInProgress {
				t.Fatalf("import started: %+v", started.ImportTableDescription)
			}
			dt, err := e.client.DescribeTable(e.ctx, &dynamodb.DescribeTableInput{TableName: aws.String(target)})
			if err != nil || dt.Table.TableStatus != ddb.TableStatusCreating {
				t.Fatalf("target while importing: %v %v", dt, err)
			}
			_, err = e.client.GetItem(e.ctx, &dynamodb.GetItemInput{TableName: aws.String(target), Key: map[string]ddb.AttributeValue{"pk": s("p1"), "sk": n("1")}})
			e.wantErr(err, "ResourceNotFoundException", "")
			e.runJobs()
			id2 := e.describeImport(*started.ImportTableDescription.ImportArn)
			if id2.ImportStatus != ddb.ImportStatusCompleted || id2.ImportedItemCount != int64(len(want)) || id2.ProcessedItemCount != int64(len(want)) || id2.ErrorCount != 0 || id2.EndTime == nil {
				t.Fatalf("import: %+v", id2)
			}
			diff(t, "imported", e.scanAll(target), want.canon())
			q, err := e.client.Query(e.ctx, &dynamodb.QueryInput{TableName: aws.String(target), IndexName: aws.String("g-index"),
				KeyConditionExpression: aws.String("g = :g"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":g": s("g1")}})
			if err != nil {
				t.Fatal(err)
			}
			wantG := 0
			for _, it := range want {
				if v, ok := it["g"]; ok && v.(*ddb.AttributeValueMemberS).Value == "g1" {
					wantG++
				}
			}
			if int(q.Count) != wantG || wantG == 0 {
				t.Fatalf("GSI query: %d items, want %d", q.Count, wantG)
			}
		})
	}
	e.t = t
	l, err := e.client.ListExports(e.ctx, &dynamodb.ListExportsInput{MaxResults: aws.Int32(1)})
	if err != nil || len(l.ExportSummaries) != 1 || l.NextToken == nil {
		t.Fatalf("list page 1: %+v %v", l, err)
	}
	l2, err := e.client.ListExports(e.ctx, &dynamodb.ListExportsInput{MaxResults: aws.Int32(1), NextToken: l.NextToken})
	if err != nil || len(l2.ExportSummaries) != 1 || l2.NextToken != nil || *l2.ExportSummaries[0].ExportArn == *l.ExportSummaries[0].ExportArn {
		t.Fatalf("list page 2: %+v %v", l2, err)
	}
	li, err := e.client.ListImports(e.ctx, &dynamodb.ListImportsInput{TableArn: aws.String(arnPrefix + "dst-ion")})
	if err != nil || len(li.ImportSummaryList) != 1 || li.ImportSummaryList[0].ImportStatus != ddb.ImportStatusCompleted {
		t.Fatalf("list imports: %+v %v", li, err)
	}
}

// TestIncrementalExport exports the changes of a period: insert, update,
// delete, insert then delete (no output), changes after the period
// (ignored), in both views.
func TestIncrementalExport(t *testing.T) {
	e := newEnv(t, export.Config{Segments: 2, FileItems: 3, MinIncremental: -1})
	e.createTable("inc")
	for i := range 6 {
		e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%d", i)), "sk": n("1"), "v": n("0")})
	}
	e.enablePITR("inc")
	e.clock.Add(time.Minute)
	from := e.clock.Now()
	e.clock.Add(time.Second)
	e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s("new"), "sk": n("1"), "v": n("1")}) // insert
	e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s("k1"), "sk": n("1"), "v": n("1")})  // update
	e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s("k1"), "sk": n("1"), "v": n("2")})  // update again
	e.del(nil, "inc", "k2", "1")                                                                // delete
	e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s("tmp"), "sk": n("1"), "v": n("1")}) // insert then delete
	e.del(nil, "inc", "tmp", "1")                                                               //
	e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s("k3"), "sk": n("1"), "v": n("0")})  // rewrite, same image
	lastWrite := e.clock.Now()
	e.clock.Add(time.Second)
	to := e.clock.Now()
	e.clock.Add(time.Second)
	e.put(nil, "inc", map[string]ddb.AttributeValue{"pk": s("k4"), "sk": n("1"), "v": n("9")}) // after the period

	for _, view := range []ddb.ExportViewType{ddb.ExportViewTypeNewAndOldImages, ddb.ExportViewTypeNewImage} {
		prefix := "inc-" + string(view)
		out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "inc"),
			S3Bucket: aws.String("bkt"), S3Prefix: aws.String(prefix), ExportType: ddb.ExportTypeIncrementalExport,
			IncrementalExportSpecification: &ddb.IncrementalExportSpecification{ExportFromTime: aws.Time(from), ExportToTime: aws.Time(to), ExportViewType: view}})
		if err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		d := e.describeExport(*out.ExportDescription.ExportArn)
		if d.ExportStatus != ddb.ExportStatusCompleted || d.IncrementalExportSpecification == nil || d.IncrementalExportSpecification.ExportViewType != view || d.ExportTime != nil {
			t.Fatalf("export %+v", d)
		}
		sum, files, lines := e.manifest(prefix, e.exportID(*d.ExportArn))
		if sum["exportType"] != "INCREMENTAL_EXPORT" || sum["outputView"] != string(view) || sum["version"] != "2023-08-01" {
			t.Fatalf("summary %v", sum)
		}
		for _, f := range files {
			if !strings.HasPrefix(f.DataFileS3Key, prefix+"/AWSDynamoDB/data/") {
				t.Fatalf("data file %s", f.DataFileS3Key)
			}
		}
		got := map[string]string{}
		for _, l := range lines {
			var rec struct {
				Metadata struct {
					WriteTimestampMicros struct{ N string }
				}
				Keys     map[string]types.AV
				OldImage map[string]types.AV
				NewImage map[string]types.AV
			}
			if err := json.Unmarshal(l, &rec); err != nil {
				t.Fatalf("%s: %v", l, err)
			}
			pk := rec.Keys["pk"].S
			v := func(it map[string]types.AV) string {
				if it == nil {
					return "-"
				}
				return it["v"].N
			}
			got[pk] = v(rec.OldImage) + ">" + v(rec.NewImage)
			if pk == "new" && rec.Metadata.WriteTimestampMicros.N != fmt.Sprint(lastWrite.UnixMilli()*1000) {
				t.Fatalf("timestamp %s, want %d", rec.Metadata.WriteTimestampMicros.N, lastWrite.UnixMilli()*1000)
			}
		}
		want := map[string]string{"new": "->1", "k1": "0>2", "k2": "0>-"}
		if view == ddb.ExportViewTypeNewImage {
			want = map[string]string{"new": "->1", "k1": "->2", "k2": "->-"}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: changes %v, want %v", view, got, want)
		}
		if int64(len(want)) != *d.ItemCount {
			t.Fatalf("item count %d", *d.ItemCount)
		}
	}
	_, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "inc"), S3Bucket: aws.String("bkt"),
		ExportType: ddb.ExportTypeIncrementalExport, IncrementalExportSpecification: &ddb.IncrementalExportSpecification{ExportFromTime: aws.Time(to), ExportToTime: aws.Time(from)}})
	e.wantErr(err, "InvalidExportTimeException", "")
	// An end after LatestRestorableDateTime (now - LatestLag, 1 s here).
	_, err = e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "inc"), S3Bucket: aws.String("bkt"),
		ExportType: ddb.ExportTypeIncrementalExport, IncrementalExportSpecification: &ddb.IncrementalExportSpecification{ExportFromTime: aws.Time(from), ExportToTime: aws.Time(e.clock.Now())}})
	e.wantErr(err, "InvalidExportTimeException", "")
}

// TestImportCSV imports zstd CSV files with HeaderList and a delimiter:
// the table and GSI keys take their declared types, other columns are
// strings, empty columns are left out; a refused row makes the import
// FAILED (ItemValidationError) and the other rows stay.
func TestImportCSV(t *testing.T) {
	for _, noCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("noCache=%v", noCache), func(t *testing.T) { testImportCSV(t, noCache) })
	}
}

func testImportCSV(t *testing.T, noCache bool) {
	e := newEnv(t, export.Config{ImportRows: 2})
	if noCache {
		export.SetFileCache(e.srv.Export(), 0)
	}
	enc, _ := zstd.NewWriter(nil)
	put := func(key, body string) {
		if _, err := e.s3.Put(e.ctx, "bkt", key, enc.EncodeAll([]byte(body), nil)); err != nil {
			t.Fatal(err)
		}
	}
	put("csv/a.csv", "u1;1;gA;hello;\nu2;2;;\"semi;colon\";x\nu3;3;gA;;\n")
	put("csv/b.csv", "u4;4;gB;w;z\nbad;notanumber;gB;w;z\nu5;5;gB;\"q\"\"uote\";\n")
	put("csv/dir/", "")
	params := &ddb.TableCreationParameters{TableName: aws.String("csvt"), AttributeDefinitions: defs, KeySchema: keySchema, GlobalSecondaryIndexes: gsi, BillingMode: ddb.BillingModePayPerRequest}
	out, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatCsv, InputCompressionType: ddb.InputCompressionTypeZstd,
		InputFormatOptions:      &ddb.InputFormatOptions{Csv: &ddb.CsvOptions{Delimiter: aws.String(";"), HeaderList: []string{"pk", "sk", "g", "text", "extra"}}},
		S3BucketSource:          &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String("csv/")},
		TableCreationParameters: params})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	d := e.describeImport(*out.ImportTableDescription.ImportArn)
	if d.ImportStatus != ddb.ImportStatusFailed || aws.ToString(d.FailureCode) != "ItemValidationError" || d.ProcessedItemCount != 6 || d.ImportedItemCount != 5 || d.ErrorCount != 1 ||
		!strings.HasPrefix(aws.ToString(d.FailureMessage), "Some of the items failed validation checks and were not imported.") {
		t.Fatalf("import %+v", d)
	}
	want := map[string]string{}
	for _, it := range []map[string]ddb.AttributeValue{
		{"pk": s("u1"), "sk": n("1"), "g": s("gA"), "text": s("hello")},
		{"pk": s("u2"), "sk": n("2"), "text": s("semi;colon"), "extra": s("x")},
		{"pk": s("u3"), "sk": n("3"), "g": s("gA")},
		{"pk": s("u4"), "sk": n("4"), "g": s("gB"), "text": s("w"), "extra": s("z")},
		{"pk": s("u5"), "sk": n("5"), "g": s("gB"), "text": s(`q"uote`)},
	} {
		want[keyOf(it)] = canon(it)
	}
	diff(t, "csv", e.scanAll("csvt"), want)
	q, err := e.client.Query(e.ctx, &dynamodb.QueryInput{TableName: aws.String("csvt"), IndexName: aws.String("g-index"),
		KeyConditionExpression: aws.String("g = :g"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":g": s("gA")}})
	if err != nil || q.Count != 2 {
		t.Fatalf("GSI: %v %v", q, err)
	}
	// The header line form.
	put("csv2/h.csv", "sk,pk,other\n7,h1,o\n")
	out, err = e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatCsv, InputCompressionType: ddb.InputCompressionTypeZstd,
		S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String("csv2/")}, TableCreationParameters: tableParams("csvh")})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if d := e.describeImport(*out.ImportTableDescription.ImportArn); d.ImportStatus != ddb.ImportStatusCompleted || d.ImportedItemCount != 1 {
		t.Fatalf("header import %+v", d)
	}
	diff(t, "csv header", e.scanAll("csvh"), map[string]string{keyOf(map[string]ddb.AttributeValue{"pk": s("h1"), "sk": n("7")}): canon(map[string]ddb.AttributeValue{"pk": s("h1"), "sk": n("7"), "other": s("o")})})
}

// TestImportRows follows the rows ExtendDB measured on DynamoDB
// (tests/test_import_export.py, 2026-11-03 to 2026-11-22).
func TestImportRows(t *testing.T) {
	e := newEnv(t, export.Config{ImportRows: 2})
	cases := []struct {
		name     string
		lines    []string
		imported []string
		counts   [3]int64 // processed, imported, errors
	}{
		{"unpadded-base64-ends-the-file", []string{`{"pk":{"S":"A1"}}`, `{"pk":{"S":"A2"},"b":{"B":"YQ"}}`, `{"pk":{"S":"A3"}}`}, []string{"A1"}, [3]int64{2, 1, 1}},
		{"not-json-ends-the-file", []string{`{"pk":{"S":"C1"}}`, `!{"Item": {"pk": {"S": "C2"}`, `{"pk":{"S":"C3"}}`}, []string{"C1"}, [3]int64{2, 1, 1}},
		{"missing-key-is-skipped", []string{`{"x":{"S":"D1"}}`, `{"pk":{"S":"D2"}}`}, []string{"D2"}, [3]int64{2, 1, 1}},
		{"first-line-ends-the-file", []string{`{"pk":{"S":"G1"},"b":{"B":"YQ"}}`, `{"pk":{"S":"G2"}}`}, nil, [3]int64{1, 0, 1}},
		{"empty-line-skipped", []string{`{"pk":{"S":"I1"}}`, ``, `{"pk":{"S":"I3"}}`}, []string{"I1", "I3"}, [3]int64{2, 2, 0}},
		{"no-item-member-ends-the-file", []string{`!{"pk": {"S": "J1"}}`, `{"pk":{"S":"J2"}}`}, nil, [3]int64{1, 0, 1}},
		{"skipped-item-then-unread-line", []string{`{"pk":{"S":"A1"}}`, `{"x":{"S":"D1"}}`, `{"pk":{"S":"A2"},"b":{"B":"YQ"}}`, `{"pk":{"S":"A3"}}`}, []string{"A1"}, [3]int64{3, 1, 2}},
		{"out-of-range-skipped", []string{`{"pk":{"S":"before"},"n":{"N":"1"}}`, `{"pk":{"S":"mid"},"n":{"N":"1E126"}}`, `{"pk":{"S":"after"},"n":{"N":"2"}}`}, []string{"after", "before"}, [3]int64{3, 2, 1}},
		{"not-a-number-ends", []string{`{"pk":{"S":"before"},"n":{"N":"1"}}`, `{"pk":{"S":"mid"},"n":{"N":"abc"}}`, `{"pk":{"S":"after"},"n":{"N":"2"}}`}, []string{"before"}, [3]int64{2, 1, 1}},
		{"key-type-mismatch-skipped", []string{`{"pk":{"S":"before"}}`, `{"pk":{"N":"2"}}`, `{"pk":{"S":"after"}}`}, []string{"after", "before"}, [3]int64{3, 2, 1}},
	}
	for i, c := range cases {
		var body strings.Builder
		for _, l := range c.lines {
			switch {
			case l == "":
			case strings.HasPrefix(l, "!"):
				l = l[1:]
			default:
				l = `{"Item":` + l + `}`
			}
			body.WriteString(l + "\n")
		}
		key := fmt.Sprintf("rows%d/data.json", i)
		if _, err := e.s3.Put(e.ctx, "bkt", key, []byte(body.String())); err != nil {
			t.Fatal(err)
		}
		table := fmt.Sprintf("rows%d", i)
		out, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson,
			S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String(key)},
			TableCreationParameters: &ddb.TableCreationParameters{TableName: aws.String(table), BillingMode: ddb.BillingModePayPerRequest,
				AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
				KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}}}})
		if err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		d := e.describeImport(*out.ImportTableDescription.ImportArn)
		if got := [3]int64{d.ProcessedItemCount, d.ImportedItemCount, d.ErrorCount}; got != c.counts {
			t.Errorf("%s: counts %v, want %v", c.name, got, c.counts)
		}
		wantStatus := ddb.ImportStatusCompleted
		if c.counts[2] > 0 {
			wantStatus = ddb.ImportStatusFailed
		}
		if d.ImportStatus != wantStatus {
			t.Errorf("%s: status %s", c.name, d.ImportStatus)
		}
		r, err := e.client.Scan(e.ctx, &dynamodb.ScanInput{TableName: aws.String(table)})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, it := range r.Items {
			got = append(got, it["pk"].(*ddb.AttributeValueMemberS).Value)
		}
		sort.Strings(got)
		if fmt.Sprint(got) != fmt.Sprint(c.imported) {
			t.Errorf("%s: imported %v, want %v", c.name, got, c.imported)
		}
	}
}

// TestErrors checks the refusals of the six operations.
func TestErrors(t *testing.T) {
	e := newEnv(t, export.Config{})
	e.createTable("nopitr")
	e.createTable("pitr")
	e.enablePITR("pitr")
	e.clock.Add(time.Minute)
	ctx := e.ctx
	exp := func(in *dynamodb.ExportTableToPointInTimeInput) (*dynamodb.ExportTableToPointInTimeOutput, error) {
		if in.S3Bucket == nil {
			in.S3Bucket = aws.String("bkt")
		}
		return e.client.ExportTableToPointInTime(ctx, in)
	}
	_, err := exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "nopitr")})
	e.wantErr(err, "PointInTimeRecoveryUnavailableException", "")
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "missing")})
	e.wantErr(err, "TableNotFoundException", "Table not found: missing")
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String("arn:aws:dynamodb:us-east-1:999999999999:table/pitr")})
	e.wantErr(err, "AccessDeniedException", "Access is denied")
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), ExportTime: aws.Time(e.clock.Now().Add(-time.Hour))})
	e.wantErr(err, "InvalidExportTimeException", "")
	// After LatestRestorableDateTime (now - LatestLag, 1 s here): a time
	// that recent has no stable cut yet.
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), ExportTime: aws.Time(e.clock.Now().Add(-500 * time.Millisecond))})
	e.wantErr(err, "InvalidExportTimeException", "")
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), S3Bucket: aws.String("-bad")})
	e.wantErr(err, "ValidationException", `1 validation error detected: Value '-bad' at 's3Bucket' failed to satisfy constraint: Member must satisfy regular expression pattern: ^[a-z0-9A-Z]+[\.\-\w]*[a-z0-9A-Z]+$`)
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), ExportType: ddb.ExportTypeIncrementalExport})
	e.wantErr(err, "ValidationException", "")

	// Client tokens: same request, same export; another request, a conflict.
	first, err := exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), ClientToken: aws.String("tok")})
	if err != nil {
		t.Fatal(err)
	}
	again, err := exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), ClientToken: aws.String("tok")})
	if err != nil || *again.ExportDescription.ExportArn != *first.ExportDescription.ExportArn {
		t.Fatalf("same token: %v %v", again, err)
	}
	_, err = exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), ClientToken: aws.String("tok"), S3Prefix: aws.String("other")})
	e.wantErr(err, "ExportConflictException", "There was a conflict when writing to the specified S3 bucket.")

	// A missing bucket fails the export.
	nb, err := exp(&dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "pitr"), S3Bucket: aws.String("nobucket")})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if d := e.describeExport(*nb.ExportDescription.ExportArn); d.ExportStatus != ddb.ExportStatusFailed || aws.ToString(d.FailureCode) != "S3NoSuchBucket" {
		t.Fatalf("no bucket: %+v", d)
	}
	if d := e.describeExport(*first.ExportDescription.ExportArn); d.ExportStatus != ddb.ExportStatusCompleted || *d.ItemCount != 0 {
		t.Fatalf("empty export: %+v", d)
	}
	_, err = e.client.DescribeExport(ctx, &dynamodb.DescribeExportInput{ExportArn: aws.String(arnPrefix + "pitr/export/01234567890123-00000000")})
	e.wantErr(err, "ExportNotFoundException", "")

	// ImportTable: parameters checked like CreateTable, with their paths
	// (measured by ExtendDB).
	imp := func(p *ddb.TableCreationParameters, token string) (*dynamodb.ImportTableOutput, error) {
		in := &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson, S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String("none/")}, TableCreationParameters: p}
		if token != "" {
			in.ClientToken = aws.String(token)
		}
		return e.client.ImportTable(ctx, in)
	}
	simple := func(name string) *ddb.TableCreationParameters {
		return &ddb.TableCreationParameters{TableName: aws.String(name), BillingMode: ddb.BillingModePayPerRequest,
			AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
			KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}}}
	}
	_, err = imp(simple("ab"), "")
	e.wantErr(err, "ValidationException", "TableName must be at least 3 characters long and at most 255 characters long")
	_, err = imp(simple("bad name"), "")
	e.wantErr(err, "ValidationException", "1 validation error detected: Value 'bad name' at 'tableCreationParameters.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
	p := simple("tput")
	p.ProvisionedThroughput = &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5)}
	_, err = imp(p, "")
	e.wantErr(err, "ValidationException", "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST")
	// What CreateTable refuses as not supported, ImportTable does too.
	p = simple("kms")
	p.SSESpecification = &ddb.SSESpecification{Enabled: aws.Bool(true), SSEType: ddb.SSETypeKms, KMSMasterKeyId: aws.String("alias/k")}
	_, err = imp(p, "")
	e.wantErr(err, "ValidationException", catalog.MsgNoKMSKey)
	_, err = imp(simple("pitr"), "")
	e.wantErr(err, "ResourceInUseException", "")
	if _, err = e.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("ab")}); err == nil {
		t.Fatal("a refused import created its table")
	}
	one, err := imp(simple("tok1"), "itok")
	if err != nil {
		t.Fatal(err)
	}
	two, err := imp(simple("tok1"), "itok")
	if err != nil || *two.ImportTableDescription.ImportArn != *one.ImportTableDescription.ImportArn {
		t.Fatalf("same import token: %v %v", two, err)
	}
	_, err = imp(simple("tok2"), "itok")
	e.wantErr(err, "ImportConflictException", "")
	_, err = e.client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("tok1")})
	e.wantErr(err, "ResourceInUseException", "")
	// No object under the prefix: FAILED, the table ACTIVE and empty.
	e.runJobs()
	d := e.describeImport(*one.ImportTableDescription.ImportArn)
	if d.ImportStatus != ddb.ImportStatusFailed || d.FailureCode == nil {
		t.Fatalf("empty source: %+v", d)
	}
	if dt, err := e.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("tok1")}); err != nil || dt.Table.TableStatus != ddb.TableStatusActive {
		t.Fatalf("table after a failed import: %v %v", dt, err)
	}
	_, err = e.client.DescribeImport(ctx, &dynamodb.DescribeImportInput{ImportArn: aws.String(arnPrefix + "tok1/import/01234567890123-00000000")})
	e.wantErr(err, "ImportNotFoundException", "")
}

// TestParallelWorkers runs an export and an import with two workers of
// four tasks each, while one PutObject in five fails with a transient
// error: the steps are retried and the result stays exact.
func TestParallelWorkers(t *testing.T) {
	e := newEnv(t, export.Config{Segments: 8, FileItems: 5, ImportRows: 7})
	var mu sync.Mutex
	puts := 0
	e.s3.FailPut = func(bucket, key string) error {
		mu.Lock()
		defer mu.Unlock()
		puts++
		if puts%5 == 0 {
			return &export.ObjectError{Op: "PutObject", Bucket: bucket, Key: key, Code: "SlowDown", Message: "Please reduce your request rate."}
		}
		return nil
	}
	e.createTable("par")
	m := model{}
	for i := range 300 {
		e.put(m, "par", rich(fmt.Sprintf("q%d", i%37), i, fmt.Sprintf("g%d", i%5)))
	}
	e.enablePITR("par")
	e.clock.Add(time.Minute)
	at := e.clock.Now()
	e.clock.Add(time.Second) // LatestLag
	ctx, cancel := context.WithCancel(e.ctx)
	var wg sync.WaitGroup
	for _, owner := range []string{"w1", "w2"} {
		r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: owner, Concurrency: 4, Poll: 10 * time.Millisecond,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
		wg.Add(1)
		go func() { defer wg.Done(); _ = r.Run(ctx) }()
	}
	defer func() { cancel(); wg.Wait() }()
	out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "par"),
		S3Bucket: aws.String("bkt"), S3Prefix: aws.String("par"), ExportTime: aws.Time(at)})
	if err != nil {
		t.Fatal(err)
	}
	var d *ddb.ExportDescription
	for start := time.Now(); ; time.Sleep(50 * time.Millisecond) {
		if d = e.describeExport(*out.ExportDescription.ExportArn); d.ExportStatus != ddb.ExportStatusInProgress || time.Since(start) > time.Minute {
			break
		}
	}
	if d.ExportStatus != ddb.ExportStatusCompleted || *d.ItemCount != int64(len(m)) {
		t.Fatalf("export %+v", d)
	}
	id := e.exportID(*d.ExportArn)
	imp, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson, InputCompressionType: ddb.InputCompressionTypeGzip,
		S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String("par/AWSDynamoDB/" + id + "/data/")}, TableCreationParameters: tableParams("par2")})
	if err != nil {
		t.Fatal(err)
	}
	var di *ddb.ImportTableDescription
	for start := time.Now(); ; time.Sleep(50 * time.Millisecond) {
		if di = e.describeImport(*imp.ImportTableDescription.ImportArn); di.ImportStatus != ddb.ImportStatusInProgress || time.Since(start) > time.Minute {
			break
		}
	}
	if di.ImportStatus != ddb.ImportStatusCompleted || di.ImportedItemCount != int64(len(m)) || di.ErrorCount != 0 {
		t.Fatalf("import %+v", di)
	}
	diff(t, "parallel", e.scanAll("par2"), m.canon())
	mu.Lock()
	t.Logf("%d PutObject calls (one in five failed)", puts)
	mu.Unlock()
}

// TestImportMeasuredParameters replays every TableCreationParameters
// refusal ExtendDB measured on DynamoDB
// (tests/test_import_table_creation_parameters.py, MEASURED).
func TestImportMeasuredParameters(t *testing.T) {
	e := newEnv(t, export.Config{})
	const length = "TableName must be at least 3 characters long and at most 255 characters long"
	const invalid = "One or more parameter values were invalid: "
	pkDef := []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}}
	gDefs := append(append([]ddb.AttributeDefinition{}, pkDef...), ddb.AttributeDefinition{AttributeName: aws.String("g"), AttributeType: ddb.ScalarAttributeTypeS})
	tput := &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5)}
	g := func(name string, mod func(*ddb.GlobalSecondaryIndex)) ddb.GlobalSecondaryIndex {
		x := ddb.GlobalSecondaryIndex{IndexName: aws.String(name), KeySchema: []ddb.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: ddb.KeyTypeHash}},
			Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll}}
		if mod != nil {
			mod(&x)
		}
		return x
	}
	params := func(name string, mod func(*ddb.TableCreationParameters)) *ddb.TableCreationParameters {
		p := &ddb.TableCreationParameters{TableName: aws.String(name), AttributeDefinitions: pkDef,
			KeySchema: []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}}, BillingMode: ddb.BillingModePayPerRequest}
		if mod != nil {
			mod(p)
		}
		return p
	}
	withGSI := func(gs ...ddb.GlobalSecondaryIndex) func(*ddb.TableCreationParameters) {
		return func(p *ddb.TableCreationParameters) { p.AttributeDefinitions = gDefs; p.GlobalSecondaryIndexes = gs }
	}
	prov := func(r int64, extra func(*ddb.TableCreationParameters)) func(*ddb.TableCreationParameters) {
		return func(p *ddb.TableCreationParameters) {
			p.BillingMode = ddb.BillingModeProvisioned
			p.ProvisionedThroughput = &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(r), WriteCapacityUnits: aws.Int64(5)}
			if extra != nil {
				extra(p)
			}
		}
	}
	cases := []struct {
		id, name string
		mod      func(*ddb.TableCreationParameters)
		msg      string
	}{
		{"name-of-2", "ab", nil, length},
		{"empty-name", "", nil, length},
		{"name-of-256", strings.Repeat("a", 256), nil, length},
		{"name-of-128-emoji", strings.Repeat("\U0001F600", 128), nil, length},
		{"name-with-a-space", "bad name", nil, "1 validation error detected: Value 'bad name' at 'tableCreationParameters.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"},
		{"on-demand-table-throughput", "", func(p *ddb.TableCreationParameters) { p.ProvisionedThroughput = tput },
			invalid + "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST"},
		{"on-demand-index-throughput", "", withGSI(g("gsi1", func(x *ddb.GlobalSecondaryIndex) { x.ProvisionedThroughput = tput })),
			invalid + "ProvisionedThroughput should not be specified for index: gsi1 when BillingMode is PAY_PER_REQUEST"},
		{"index-name-of-2", "", withGSI(g("ab", nil)),
			"1 validation error detected: Value 'ab' at 'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"},
		{"index-name-holding-at", "", withGSI(g("x' at 'y", nil)),
			"1 validation error detected: Value 'x' at 'y' at 'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"},
		{"index-name-holding-a-clause", "", withGSI(g("a' at 'b' failed to satisfy constraint: c", nil)),
			"1 validation error detected: Value 'a' at 'b' failed to satisfy constraint: c' at 'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"},
		{"index-name-holding-a-table-name-clause", "", withGSI(g("x' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3", nil)),
			"1 validation error detected: Value 'x' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3' at 'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"},
		{"table-read-units-0", "", prov(0, nil),
			"1 validation error detected: Value '0' at 'tableCreationParameters.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"},
		{"table-read-units-minus-3", "", prov(-3, nil),
			"1 validation error detected: Value '-3' at 'tableCreationParameters.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"},
		{"index-read-units-minus-3", "", prov(5, withGSI(g("gsi1", func(x *ddb.GlobalSecondaryIndex) {
			x.ProvisionedThroughput = &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(-3), WriteCapacityUnits: aws.Int64(5)}
		}))),
			"1 validation error detected: Value '-3' at 'tableCreationParameters.globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"},
		{"duplicate-index-name", "", withGSI(g("gsi1", nil), g("gsi1", nil)), invalid + "Duplicate index name: gsi1"},
		{"include-without-non-key-attributes", "", withGSI(g("gsi1", func(x *ddb.GlobalSecondaryIndex) {
			x.Projection = &ddb.Projection{ProjectionType: ddb.ProjectionTypeInclude}
		})),
			invalid + "ProjectionType is INCLUDE, but NonKeyAttributes is not specified"},
		{"index-key-not-defined", "", func(p *ddb.TableCreationParameters) {
			p.GlobalSecondaryIndexes = []ddb.GlobalSecondaryIndex{g("gsi1", nil)}
		},
			invalid + "Some index key attributes are not defined in AttributeDefinitions. Keys: [g], AttributeDefinitions: [pk]"},
		{"table-key-not-defined", "", func(p *ddb.TableCreationParameters) {
			p.AttributeDefinitions = []ddb.AttributeDefinition{{AttributeName: aws.String("x"), AttributeType: ddb.ScalarAttributeTypeS}}
		}, invalid + "Some index key attributes are not defined in AttributeDefinitions. Keys: [pk], AttributeDefinitions: [x]"},
	}
	for i, c := range cases {
		name := c.name
		if c.id != "empty-name" && name == "" {
			name = fmt.Sprintf("measured%d", i)
		}
		_, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson,
			S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt")}, TableCreationParameters: params(name, c.mod)})
		code, msg := apiErr(err)
		if code != "ValidationException" || msg != c.msg {
			t.Errorf("%s:\n got %s %q\nwant ValidationException %q", c.id, code, msg, c.msg)
		}
	}
}

// TestImportMeasuredNumbers replays ExtendDB's OUT_OF_RANGE and
// NOT_A_NUMBER rows (measured 2026-11-03 and 2026-11-11) and the numbers
// the service stores as it spells them.
func TestImportMeasuredNumbers(t *testing.T) {
	e := newEnv(t, export.Config{ImportRows: 2})
	run := func(id string, rows []string, keyType ddb.ScalarAttributeType) (*ddb.ImportTableDescription, map[string]map[string]ddb.AttributeValue) {
		var b strings.Builder
		for _, r := range rows {
			b.WriteString(`{"Item":` + r + "}\n")
		}
		key := "num/" + id + ".json"
		if _, err := e.s3.Put(e.ctx, "bkt", key, []byte(b.String())); err != nil {
			t.Fatal(err)
		}
		table := "num-" + id
		out, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson,
			S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String(key)},
			TableCreationParameters: &ddb.TableCreationParameters{TableName: aws.String(table), BillingMode: ddb.BillingModePayPerRequest,
				AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: keyType}},
				KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}}}})
		if err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		d := e.describeImport(*out.ImportTableDescription.ImportArn)
		r, err := e.client.Scan(e.ctx, &dynamodb.ScanInput{TableName: aws.String(table)})
		if err != nil {
			t.Fatal(err)
		}
		items := map[string]map[string]ddb.AttributeValue{}
		for _, it := range r.Items {
			switch v := it["pk"].(type) {
			case *ddb.AttributeValueMemberS:
				items[v.Value] = it
			case *ddb.AttributeValueMemberN:
				items[v.Value] = it
			}
		}
		return d, items
	}
	check := func(id string, d *ddb.ImportTableDescription, items map[string]map[string]ddb.AttributeValue, counts [3]int64, imported ...string) {
		t.Helper()
		if got := [3]int64{d.ProcessedItemCount, d.ImportedItemCount, d.ErrorCount}; got != counts {
			t.Errorf("%s: counts %v, want %v", id, got, counts)
		}
		if d.ImportStatus != ddb.ImportStatusFailed || aws.ToString(d.FailureCode) != "ItemValidationError" {
			t.Errorf("%s: %s %s", id, d.ImportStatus, aws.ToString(d.FailureCode))
		}
		var got []string
		for k := range items {
			got = append(got, k)
		}
		sort.Strings(got)
		if fmt.Sprint(got) != fmt.Sprint(imported) {
			t.Errorf("%s: imported %v, want %v", id, got, imported)
		}
	}
	outOfRange := map[string]string{
		"overflow": `"n":{"N":"1E126"}`, "underflow": `"n":{"N":"1E-131"}`, "39-digits": `"n":{"N":"` + strings.Repeat("1", 39) + `"}`,
		"large-exponent": `"n":{"N":"1E999999999"}`, "magnitude-wraps": `"n":{"N":"1E2147483647"}`, "magnitude-wraps-two-digits": `"n":{"N":"10E2147483647"}`,
		"number-set": `"s":{"NS":["1","1E126"]}`, "in-a-map": `"m":{"M":{"x":{"N":"1E126"}}}`, "in-a-list": `"l":{"L":[{"N":"1E-131"}]}`,
	}
	notANumber := map[string]string{
		"letters": `"n":{"N":"abc"}`, "empty": `"n":{"N":""}`, "leading-space": `"n":{"N":" 5"}`, "no-exponent-digits": `"n":{"N":"12e"}`,
		"exponent-over-32-bits": `"n":{"N":"1E2147483648"}`, "scale-over-32-bits": `"n":{"N":"1E-2147483648"}`,
		"exponent-over-64-bits": `"n":{"N":"1E9223372036854775808"}`, "nan-number-set": `"s":{"NS":["1","abc"]}`,
		"after-a-number-out-of-range": `"a":{"N":"1E126"},"b":{"N":"abc"}`,
	}
	for id, attrs := range outOfRange {
		d, items := run("r-"+id, []string{`{"pk":{"S":"before"},"n":{"N":"1"}}`, `{"pk":{"S":"under-test"},` + attrs + `}`, `{"pk":{"S":"after"},"n":{"N":"2"}}`}, ddb.ScalarAttributeTypeS)
		check(id, d, items, [3]int64{3, 2, 1}, "after", "before")
	}
	for id, attrs := range notANumber {
		d, items := run("n-"+id, []string{`{"pk":{"S":"before"},"n":{"N":"1"}}`, `{"pk":{"S":"under-test"},` + attrs + `}`, `{"pk":{"S":"after"},"n":{"N":"2"}}`}, ddb.ScalarAttributeTypeS)
		check(id, d, items, [3]int64{2, 1, 1}, "before")
	}
	d, items := run("nokey", []string{`{"pk":{"S":"before"},"n":{"N":"1"}}`, `{"other":{"S":"x"},"n":{"N":"abc"}}`, `{"pk":{"S":"after"},"n":{"N":"2"}}`}, ddb.ScalarAttributeTypeS)
	check("no-key-not-a-number", d, items, [3]int64{2, 1, 1}, "before")
	d, items = run("nkey-range", []string{`{"pk":{"N":"1"}}`, `{"pk":{"N":"1E126"}}`, `{"pk":{"N":"3"}}`}, ddb.ScalarAttributeTypeN)
	check("number-key-out-of-range", d, items, [3]int64{3, 2, 1}, "1", "3")
	d, items = run("nkey-nan", []string{`{"pk":{"N":"1"}}`, `{"pk":{"N":"abc"}}`, `{"pk":{"N":"3"}}`}, ddb.ScalarAttributeTypeN)
	check("number-key-not-a-number", d, items, [3]int64{2, 1, 1}, "1")
	d, items = run("five", []string{`{"pk":{"S":"before"},"n":{"N":"1"}}`, `{"pk":{"S":"out-of-range"},"n":{"N":"1E126"}}`, `{"pk":{"S":"middle"},"n":{"N":"3"}}`,
		`{"pk":{"S":"not-a-number"},"n":{"N":"abc"}}`, `{"pk":{"S":"after"},"n":{"N":"2"}}`}, ddb.ScalarAttributeTypeS)
	check("five-rows", d, items, [3]int64{4, 2, 2}, "before", "middle")

	spelled := map[string][2]string{"frac": {`{"N":"1.50"}`, "1.5"}, "negative-zero": {`{"N":"-0.0"}`, "0"}, "plus": {`{"N":"+5"}`, "5"},
		"exponent": {`{"N":"1.5E2"}`, "150"}, "zero-exponent": {`{"N":"0E125"}`, "0"},
		"max": {`{"N":"9.9999999999999999999999999999999999999E125"}`, strings.Repeat("9", 38) + strings.Repeat("0", 88)},
		"min": {`{"N":"1E-130"}`, "0." + strings.Repeat("0", 129) + "1"}}
	var rows []string
	for name, c := range spelled {
		rows = append(rows, `{"pk":{"S":"`+name+`"},"n":`+c[0]+`}`)
	}
	rows = append(rows, `{"pk":{"S":"number-set"},"n":{"NS":["1.0","2"]}}`)
	d, items = run("spelled", rows, ddb.ScalarAttributeTypeS)
	if d.ImportStatus != ddb.ImportStatusCompleted || d.ImportedItemCount != int64(len(rows)) {
		t.Fatalf("spelled: %+v", d)
	}
	for name, c := range spelled {
		if got := items[name]["n"].(*ddb.AttributeValueMemberN).Value; got != c[1] {
			t.Errorf("%s: stored %s, want %s", name, got, c[1])
		}
	}
	if ns := items["number-set"]["n"].(*ddb.AttributeValueMemberNS).Value; fmt.Sprint(sortedCopy(ns)) != "[1 2]" {
		t.Errorf("number-set: %v", ns)
	}
}

func sortedCopy(v []string) []string {
	out := append([]string(nil), v...)
	sort.Strings(out)
	return out
}

// TestIncrementalDeepItem exports the change of an item nested to the
// deepest level DynamoDB accepts: the change image wraps it two levels
// deeper.
func TestIncrementalDeepItem(t *testing.T) {
	e := newEnv(t, export.Config{MinIncremental: -1})
	e.createTable("deep")
	e.enablePITR("deep")
	e.clock.Add(time.Minute)
	from := e.clock.Now()
	e.clock.Add(time.Second)
	var v ddb.AttributeValue = s("leaf")
	depth := 0
	for {
		next := &ddb.AttributeValueMemberM{Value: map[string]ddb.AttributeValue{"x": v}}
		_, err := e.client.PutItem(e.ctx, &dynamodb.PutItemInput{TableName: aws.String("deep"), Item: map[string]ddb.AttributeValue{"pk": s("d"), "sk": n("1"), "m": next}})
		if err != nil {
			break
		}
		v, depth = next, depth+1
	}
	if depth < 30 {
		t.Fatalf("depth %d", depth)
	}
	e.clock.Add(time.Second)
	to := e.clock.Now()
	e.clock.Add(time.Second) // LatestLag
	out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "deep"), S3Bucket: aws.String("bkt"),
		S3Prefix: aws.String("deep"), ExportType: ddb.ExportTypeIncrementalExport,
		IncrementalExportSpecification: &ddb.IncrementalExportSpecification{ExportFromTime: aws.Time(from), ExportToTime: aws.Time(to)}})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	d := e.describeExport(*out.ExportDescription.ExportArn)
	if d.ExportStatus != ddb.ExportStatusCompleted || *d.ItemCount != 1 {
		t.Fatalf("%+v", d)
	}
	_, _, lines := e.manifest("deep", e.exportID(*d.ExportArn))
	if len(lines) != 1 || bytes.Count(lines[0], []byte(`{"M":{"x":`)) != depth {
		t.Fatalf("depth %d, line %s", depth, lines[0])
	}
}

// TestUnreachableS3 points the real S3 client at a closed port: every
// step fails with a transport error, and the last allowed failure ends the
// export (cut unpinned, images dropped) and the import (table ACTIVE)
// FAILED instead of leaving them IN_PROGRESS.
func TestUnreachableS3(t *testing.T) {
	e := newEnv(t, export.Config{Objects: export.NewS3(export.S3Config{Endpoint: "http://127.0.0.1:1", AccessKey: "a", SecretKey: "b", PathStyle: true})})
	e.createTable("down")
	e.put(nil, "down", map[string]ddb.AttributeValue{"pk": s("a"), "sk": n("1")})
	e.enablePITR("down")
	out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "down"), S3Bucket: aws.String("bkt")})
	if err != nil {
		t.Fatal(err)
	}
	imp, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatCsv, S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt")},
		TableCreationParameters: tableParams("down2")})
	if err != nil {
		t.Fatal(err)
	}
	r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "test", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	for i := 0; i < 200; i++ {
		n, err := r.RunOnce(e.ctx)
		if err == nil && n == 0 {
			break
		}
	}
	d := e.describeExport(*out.ExportDescription.ExportArn)
	if d.ExportStatus != ddb.ExportStatusFailed || aws.ToString(d.FailureCode) != "UnknownError" {
		t.Fatalf("export %+v", d)
	}
	di := e.describeImport(*imp.ImportTableDescription.ImportArn)
	if di.ImportStatus != ddb.ImportStatusFailed {
		t.Fatalf("import %+v", di)
	}
	if dt, err := e.client.DescribeTable(e.ctx, &dynamodb.DescribeTableInput{TableName: aws.String("down2")}); err != nil || dt.Table.TableStatus != ddb.TableStatusActive {
		t.Fatalf("table %v %v", dt, err)
	}
	t.Logf("export: %s", aws.ToString(d.FailureMessage))
}

// TestByteCuts makes FileBytes and ImportBytes, not the item and row
// counts, end the data files and the import steps.
func TestByteCuts(t *testing.T) {
	e := newEnv(t, export.Config{Segments: 2, FileItems: 1000, FileBytes: 6000, ImportRows: 1000, ImportBytes: 5000})
	e.createTable("cut")
	m := model{}
	for i := range 60 {
		e.put(m, "cut", map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("c%d", i)), "sk": n("1"), "pad": s(strings.Repeat("x", 1000))})
	}
	e.enablePITR("cut")
	out, err := e.client.ExportTableToPointInTime(e.ctx, &dynamodb.ExportTableToPointInTimeInput{TableArn: aws.String(arnPrefix + "cut"), S3Bucket: aws.String("bkt"), S3Prefix: aws.String("cut")})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	d := e.describeExport(*out.ExportDescription.ExportArn)
	id := e.exportID(*d.ExportArn)
	_, files, lines := e.manifest("cut", id)
	if d.ExportStatus != ddb.ExportStatusCompleted || len(lines) != 60 || len(files) < 10 {
		t.Fatalf("%s: %d files, %d lines", d.ExportStatus, len(files), len(lines))
	}
	for _, f := range files {
		if f.ItemCount > 6 {
			t.Fatalf("file of %d items over 6000 bytes", f.ItemCount)
		}
	}
	imp, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson, InputCompressionType: ddb.InputCompressionTypeGzip,
		S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt"), S3KeyPrefix: aws.String("cut/AWSDynamoDB/" + id + "/data/")}, TableCreationParameters: tableParams("cut2")})
	if err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if di := e.describeImport(*imp.ImportTableDescription.ImportArn); di.ImportStatus != ddb.ImportStatusCompleted || di.ImportedItemCount != 60 {
		t.Fatalf("import %+v", di)
	}
	diff(t, "byte cuts", e.scanAll("cut2"), m.canon())
	t.Logf("%d data files for 2 segments", len(files))
}

// TestImportMeasuredMore: the key schema clause keeps a bare location, a
// name of 3 UTF-16 units and 2 characters gets the two model clauses, and
// the REFUSED rows get CreateTable's answer (ExtendDB, measured).
func TestImportMeasuredMore(t *testing.T) {
	e := newEnv(t, export.Config{})
	pk := ddb.AttributeDefinition{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}
	base := func(name string) *ddb.TableCreationParameters {
		return &ddb.TableCreationParameters{TableName: aws.String(name), BillingMode: ddb.BillingModePayPerRequest, AttributeDefinitions: []ddb.AttributeDefinition{pk},
			KeySchema: []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}}}
	}
	imp := func(p *ddb.TableCreationParameters) (string, string) {
		_, err := e.client.ImportTable(e.ctx, &dynamodb.ImportTableInput{InputFormat: ddb.InputFormatDynamodbJson, S3BucketSource: &ddb.S3BucketSource{S3Bucket: aws.String("bkt")}, TableCreationParameters: p})
		return apiErr(err)
	}
	p := base("three-keys")
	for _, n := range []string{"b", "c"} {
		p.AttributeDefinitions = append(p.AttributeDefinitions, ddb.AttributeDefinition{AttributeName: aws.String(n), AttributeType: ddb.ScalarAttributeTypeS})
		p.KeySchema = append(p.KeySchema, ddb.KeySchemaElement{AttributeName: aws.String(n), KeyType: ddb.KeyTypeRange})
	}
	code, msg := imp(p)
	if code != "ValidationException" || !strings.HasPrefix(msg, "1 validation error detected: Value '[") ||
		!strings.HasSuffix(msg, "]' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 2") {
		t.Errorf("key schema of 3: %s %q", code, msg)
	}
	name := "\U0001F600a"
	at := "Value '" + name + "' at 'tableCreationParameters.tableName' failed to satisfy constraint: "
	short, pattern := at+"Member must have length greater than or equal to 3", at+"Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
	if code, msg := imp(base(name)); code != "ValidationException" || msg != "2 validation errors detected: "+short+"; "+pattern && msg != "2 validation errors detected: "+pattern+"; "+short {
		t.Errorf("emoji name: %s %q", code, msg)
	}
	refused := map[string]func(*ddb.TableCreationParameters){
		"provisioned-without-throughput":     func(p *ddb.TableCreationParameters) { p.BillingMode = ddb.BillingModeProvisioned },
		"no-billing-mode-without-throughput": func(p *ddb.TableCreationParameters) { p.BillingMode = "" },
		"unused-attribute-definition": func(p *ddb.TableCreationParameters) {
			p.AttributeDefinitions = append(p.AttributeDefinitions, ddb.AttributeDefinition{AttributeName: aws.String("g"), AttributeType: ddb.ScalarAttributeTypeS})
		},
		"two-hash-keys": func(p *ddb.TableCreationParameters) {
			p.AttributeDefinitions = append(p.AttributeDefinitions, ddb.AttributeDefinition{AttributeName: aws.String("g"), AttributeType: ddb.ScalarAttributeTypeS})
			p.KeySchema = append(p.KeySchema, ddb.KeySchemaElement{AttributeName: aws.String("g"), KeyType: ddb.KeyTypeHash})
		},
		"range-key-only": func(p *ddb.TableCreationParameters) { p.KeySchema[0].KeyType = ddb.KeyTypeRange },
	}
	for id, mod := range refused {
		p := base("refused-" + id)
		mod(p)
		ic, im := imp(p)
		_, err := e.client.CreateTable(e.ctx, &dynamodb.CreateTableInput{TableName: p.TableName, BillingMode: p.BillingMode, AttributeDefinitions: p.AttributeDefinitions, KeySchema: p.KeySchema})
		cc, cm := apiErr(err)
		if ic != "ValidationException" || ic != cc || im != cm {
			t.Errorf("%s: ImportTable %s %q, CreateTable %s %q", id, ic, im, cc, cm)
		}
	}
}
