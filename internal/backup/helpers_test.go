package backup_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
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

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
)

// clock is a settable clock shared by the catalog, the engine (journal
// record times) and the backup service.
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
	cat    *catalog.Catalog
	eng    *engine.Engine
	srv    *server.Server
	q      *jobs.Queue
	reg    *jobs.Registry
	clock  *clock
	client *dynamodb.Client
	url    string
}

func newEnv(t *testing.T, cfg backup.Config) *env {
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
	if cfg.Now == nil {
		cfg.Now = clk.Now
	}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(stressLog, &slog.HandlerOptions{Level: slog.LevelWarn})), Jobs: reg, Backup: cfg}, cat, eng)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	client := dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(hs.URL),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "x", SecretAccessKey: "x", Source: "test"}, nil
		}),
		RetryMaxAttempts: 1,
	})
	return &env{t: t, db: db, cat: cat, eng: eng, srv: srv, q: q, reg: reg, clock: clk, client: client, url: hs.URL}
}

// runJobs runs every pending job to its end.
func (e *env) runJobs() {
	e.t.Helper()
	r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "test"}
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

// runner starts a background worker; stop waits for it.
func (e *env) runner(concurrency int) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: "bg", Concurrency: concurrency, Poll: 20 * time.Millisecond}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()
	return func() { cancel(); <-done }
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

// canon renders an item canonically (sorted keys, JSON) for comparisons.
func canon(it map[string]ddb.AttributeValue) string {
	b, err := json.Marshal(avMap(it))
	if err != nil {
		panic(err)
	}
	return string(b)
}

func avMap(it map[string]ddb.AttributeValue) map[string]any {
	out := map[string]any{}
	for k, v := range it {
		out[k] = av(v)
	}
	return out
}

func av(v ddb.AttributeValue) any {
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
	case *ddb.AttributeValueMemberL:
		var l []any
		for _, e := range x.Value {
			l = append(l, av(e))
		}
		return map[string]any{"L": l}
	case *ddb.AttributeValueMemberM:
		return map[string]any{"M": avMap(x.Value)}
	}
	return fmt.Sprintf("%T", v)
}

// scanAll returns the canonical items of a table by key (pk|sk).
func (e *env) scanAll(table string) map[string]string {
	e.t.Helper()
	out := map[string]string{}
	var start map[string]ddb.AttributeValue
	for {
		r, err := e.client.Scan(context.Background(), &dynamodb.ScanInput{TableName: aws.String(table), ExclusiveStartKey: start, ConsistentRead: aws.Bool(true)})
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

func keyOf(it map[string]ddb.AttributeValue) string {
	k := canon(map[string]ddb.AttributeValue{"pk": it["pk"]})
	if sk, ok := it["sk"]; ok {
		k += "|" + canon(map[string]ddb.AttributeValue{"sk": sk})
	}
	return k
}

// diff compares two item maps and reports the first differences.
func diff(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	bad := 0
	for k, w := range want {
		if g, ok := got[k]; !ok {
			t.Errorf("%s: missing %s (want %s)", what, k, w)
			bad++
		} else if g != w {
			t.Errorf("%s: %s = %s, want %s", what, k, g, w)
			bad++
		}
		if bad > 10 {
			t.FailNow()
		}
	}
	for k, g := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("%s: unexpected %s = %s", what, k, g)
			bad++
			if bad > 10 {
				t.FailNow()
			}
		}
	}
	if bad > 0 {
		t.FailNow()
	}
}

func (e *env) status(table string) (string, *ddb.RestoreSummary) {
	e.t.Helper()
	d, err := e.client.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String(table)})
	if err != nil {
		e.t.Fatal(err)
	}
	return string(d.Table.TableStatus), d.Table.RestoreSummary
}

// raw posts a JSON body to the server and returns the status and the
// error type (after '#') and message, or the body.
func (e *env) raw(op, body string) (int, string, string) {
	e.t.Helper()
	req, err := http.NewRequest("POST", e.url, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+op)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	typ, _ := m["__type"].(string)
	if i := strings.LastIndex(typ, "#"); i >= 0 {
		typ = typ[i+1:]
	}
	msg, _ := m["message"].(string)
	if msg == "" {
		msg, _ = m["Message"].(string)
	}
	if resp.StatusCode == 200 {
		return 200, "", string(b)
	}
	return resp.StatusCode, typ, msg
}
