package server_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// seen is what a test interceptor recorded of one call.
type seen struct {
	op, rid     string
	tables      []string
	index       string
	status      int
	errType     string
	reqB, respB int
	read, write float64
	usage       []capacity.Usage
	panicked    bool
	cause       error
	dur         time.Duration
}

type recorder struct {
	mu    sync.Mutex
	calls []seen
	order []string
	// refuse, when set, is returned by the admission Before hook.
	refuse func(c *server.Call) error
}

func (r *recorder) interceptors() []server.Interceptor {
	type key struct{}
	return []server.Interceptor{
		{Name: "admit", Order: server.InterceptAdmit,
			Before: func(ctx context.Context, c *server.Call) (context.Context, error) {
				r.mu.Lock()
				r.order = append(r.order, "admit.before")
				r.mu.Unlock()
				if ctx.Value(key{}) == nil {
					return nil, errors.New("observe's context did not reach admit")
				}
				if r.refuse != nil {
					return nil, r.refuse(c)
				}
				return nil, nil
			},
			After: func(ctx context.Context, c *server.Call) {
				r.mu.Lock()
				r.order = append(r.order, "admit.after")
				r.mu.Unlock()
			}},
		{Name: "observe", Order: server.InterceptObserve,
			Before: func(ctx context.Context, c *server.Call) (context.Context, error) {
				r.mu.Lock()
				r.order = append(r.order, "observe.before")
				r.mu.Unlock()
				return context.WithValue(ctx, key{}, true), nil
			},
			After: func(ctx context.Context, c *server.Call) {
				s := seen{op: c.Operation, rid: c.RequestID, tables: c.Tables(), index: c.Index(), status: c.Status,
					reqB: c.RequestBytes, respB: c.ResponseBytes, read: c.Capacity.Total(capacity.Read),
					write: c.Capacity.Total(capacity.Write), usage: c.Capacity.Usage(), panicked: c.Panic != nil,
					cause: c.Cause, dur: c.Duration()}
				if c.Err != nil {
					s.errType = c.Err.Name()
				}
				r.mu.Lock()
				r.order = append(r.order, "observe.after")
				r.calls = append(r.calls, s)
				r.mu.Unlock()
			}},
	}
}

func (r *recorder) last(t *testing.T) seen {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.calls) == 0 {
		t.Fatal("no call intercepted")
	}
	return r.calls[len(r.calls)-1]
}

type seamEnv struct {
	url string
	db  *fdbx.DB
	srv *server.Server
	rec *recorder
}

func newSeamEnv(t *testing.T) *seamEnv {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Interceptors: rec.interceptors()}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	return &seamEnv{url: hs.URL, db: db, srv: srv, rec: rec}
}

func rawPost(t *testing.T, url, target, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", target)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func ddbPost(t *testing.T, url, op, body string) (int, string) {
	t.Helper()
	return rawPost(t, url, "DynamoDB_20120810."+op, body)
}

func TestInterceptorSeesEveryCall(t *testing.T) {
	e := newSeamEnv(t)
	for _, name := range []string{"seam_a", "seam_b"} {
		if st, b := ddbPost(t, e.url, "CreateTable", `{"TableName":"`+name+`","BillingMode":"PAY_PER_REQUEST",
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
 "GlobalSecondaryIndexes":[{"IndexName":"gix","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}],
 "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_IMAGE"}}`); st != 200 {
			t.Fatalf("create %s: %d %s", name, st, b)
		}
	}
	c := e.rec.last(t)
	if c.op != "CreateTable" || len(c.tables) != 1 || c.tables[0] != "seam_b" || c.status != 200 || c.respB == 0 || c.reqB == 0 || c.rid == "" {
		t.Fatalf("CreateTable %+v", c)
	}

	// PutItem without ReturnConsumedCapacity: the recorder still sees the
	// table and index units; the response does not carry them.
	st, b := ddbPost(t, e.url, "PutItem", `{"TableName":"seam_a","Item":{"pk":{"S":"k"},"g":{"S":"G"}}}`)
	if st != 200 || b != "{}" {
		t.Fatalf("put %d %s", st, b)
	}
	c = e.rec.last(t)
	if c.op != "PutItem" || c.write != 2 || c.read != 0 || len(c.usage) != 1 || c.usage[0].Consumed.GSI["gix"] != 1 || c.respB != 2 || c.dur <= 0 {
		t.Fatalf("PutItem %+v", c)
	}

	// A failed condition: the error and its (recorder only) write unit.
	st, _ = ddbPost(t, e.url, "PutItem", `{"TableName":"seam_a","Item":{"pk":{"S":"k"}},"ConditionExpression":"attribute_not_exists(pk)"}`)
	c = e.rec.last(t)
	if st != 400 || c.errType != "ConditionalCheckFailedException" || c.status != 400 || c.write != 1 || c.respB == 0 {
		t.Fatalf("failed put %d %+v", st, c)
	}

	// Reads.
	ddbPost(t, e.url, "GetItem", `{"TableName":"seam_a","Key":{"pk":{"S":"k"}}}`)
	if c = e.rec.last(t); c.read != 0.5 || c.write != 0 {
		t.Fatalf("GetItem %+v", c)
	}
	ddbPost(t, e.url, "Query", `{"TableName":"seam_a","IndexName":"gix","KeyConditionExpression":"g = :g","ExpressionAttributeValues":{":g":{"S":"G"}}}`)
	if c = e.rec.last(t); c.index != "gix" || c.read != 0.5 || c.tables[0] != "seam_a" {
		t.Fatalf("Query %+v", c)
	}

	// Several tables: batches and transactions.
	ddbPost(t, e.url, "BatchWriteItem", `{"RequestItems":{"seam_b":[{"PutRequest":{"Item":{"pk":{"S":"x"}}}}],"seam_a":[{"PutRequest":{"Item":{"pk":{"S":"y"}}}}]}}`)
	if c = e.rec.last(t); strings.Join(c.tables, ",") != "seam_a,seam_b" || c.write != 2 || len(c.usage) != 2 {
		t.Fatalf("BatchWriteItem %+v", c)
	}
	ddbPost(t, e.url, "BatchGetItem", `{"RequestItems":{"seam_b":{"Keys":[{"pk":{"S":"x"}}]},"seam_a":{"Keys":[{"pk":{"S":"y"}}],"ConsistentRead":true}}}`)
	if c = e.rec.last(t); strings.Join(c.tables, ",") != "seam_a,seam_b" || c.read != 1.5 {
		t.Fatalf("BatchGetItem %+v", c)
	}
	ddbPost(t, e.url, "TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"seam_b","Item":{"pk":{"S":"t"}}}},{"ConditionCheck":{"TableName":"seam_a","Key":{"pk":{"S":"y"}},"ConditionExpression":"attribute_exists(pk)"}}]}`)
	if c = e.rec.last(t); strings.Join(c.tables, ",") != "seam_a,seam_b" || c.write != 4 || c.status != 200 {
		t.Fatalf("TransactWriteItems %+v", c)
	}
	ddbPost(t, e.url, "TransactGetItems", `{"TransactItems":[{"Get":{"TableName":"seam_b","Key":{"pk":{"S":"t"}}}}]}`)
	if c = e.rec.last(t); c.read != 2 || c.tables[0] != "seam_b" {
		t.Fatalf("TransactGetItems %+v", c)
	}

	// Tags (ResourceArn) and DynamoDB Streams (StreamArn).
	ddbPost(t, e.url, "ListTagsOfResource", `{"ResourceArn":"arn:aws:dynamodb:us-east-1:000000000000:table/seam_a"}`)
	if c = e.rec.last(t); len(c.tables) != 1 || c.tables[0] != "seam_a" {
		t.Fatalf("ListTagsOfResource %+v", c)
	}
	_, b = rawPost(t, e.url, "DynamoDBStreams_20120810.ListStreams", `{"TableName":"seam_a"}`)
	arn := b[strings.Index(b, "arn:"):]
	arn = arn[:strings.IndexByte(arn, '"')]
	st, b = rawPost(t, e.url, "DynamoDBStreams_20120810.DescribeStream", `{"StreamArn":"`+arn+`"}`)
	if c = e.rec.last(t); st != 200 || c.op != "DescribeStream" || len(c.tables) != 1 || c.tables[0] != "seam_a" {
		t.Fatalf("DescribeStream %d %s %+v", st, b, c)
	}

	// An operation without a handler goes through the interceptors too.
	st, _ = ddbPost(t, e.url, "DescribeContributorInsights", `{"TableName":"seam_a"}`)
	if c = e.rec.last(t); st != 400 || c.op != "DescribeContributorInsights" || c.errType != "UnknownOperationException" {
		t.Fatalf("DescribeContributorInsights %d %+v", st, c)
	}

	// Order: Before by Order, After reversed.
	e.rec.mu.Lock()
	got := strings.Join(e.rec.order[len(e.rec.order)-4:], ",")
	e.rec.mu.Unlock()
	if got != "observe.before,admit.before,admit.after,observe.after" {
		t.Fatalf("order %s", got)
	}
}

// A Before hook refuses: the handler does not run and every After hook
// sees the error.
func TestInterceptorRefuses(t *testing.T) {
	e := newSeamEnv(t)
	ddbPost(t, e.url, "CreateTable", `{"TableName":"seam_r","BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)
	e.rec.refuse = func(c *server.Call) error {
		if c.Operation == "PutItem" && len(c.Tables()) == 1 && c.Tables()[0] == "seam_r" {
			return protocol.NewProvisionedThroughputExceededException("")
		}
		return nil
	}
	st, b := ddbPost(t, e.url, "PutItem", `{"TableName":"seam_r","Item":{"pk":{"S":"k"}}}`)
	c := e.rec.last(t)
	if st != 400 || !strings.Contains(b, "ProvisionedThroughputExceededException") || c.errType != "ProvisionedThroughputExceededException" || c.write != 0 {
		t.Fatalf("refused put %d %s %+v", st, b, c)
	}
	e.rec.refuse = nil
	if _, b := ddbPost(t, e.url, "GetItem", `{"TableName":"seam_r","Key":{"pk":{"S":"k"}}}`); b != "{}" {
		t.Fatalf("the refused put was applied: %s", b)
	}
}

// The AWS SDK retries the 503 sent for a spent retry budget.
func TestRetryExhaustedIsRetriedBySDK(t *testing.T) {
	e := newSeamEnv(t)
	ddbPost(t, e.url, "CreateTable", `{"TableName":"seam_s","BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)

	// Every commit conflicts and the budget is short: 503.
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	e.db.SetRetryBudget(200 * time.Millisecond)
	f.ConflictNext(1 << 20)
	st, b := ddbPost(t, e.url, "PutItem", `{"TableName":"seam_s","Item":{"pk":{"S":"k"}}}`)
	c := e.rec.last(t)
	var re *fdbx.RetryError
	if st != 503 || !strings.Contains(b, "ServiceUnavailable") || c.errType != "ServiceUnavailable" || !errors.As(c.cause, &re) {
		t.Fatalf("spent budget: %d %s %+v", st, b, c)
	}
	f.ConflictNext(-(1 << 20))

	// The SDK sends the request again after a 503 and succeeds.
	n := 0
	e.rec.refuse = func(c *server.Call) error {
		if c.Operation == "PutItem" {
			if n++; n == 1 {
				return server.RetryExhausted()
			}
		}
		return nil
	}
	client := dynamodb.New(dynamodb.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(e.url), RetryMaxAttempts: 3,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "x", SecretAccessKey: "x"}, nil
		}),
	})
	if _, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String("seam_s"),
		Item: map[string]ddb.AttributeValue{"pk": s("k")}}); err != nil || n != 2 {
		t.Fatalf("SDK: %v after %d sends", err, n)
	}
}

// A handler panic reaches the After hooks, then the protocol layer (500).
func TestInterceptorPanic(t *testing.T) {
	e := newSeamEnv(t)
	e.srv.Handle("PanicTest", func(context.Context, *protocol.Request) (any, error) { panic("boom") })
	st, _ := ddbPost(t, e.url, "PanicTest", `{}`)
	c := e.rec.last(t)
	if st != 500 || !c.panicked || c.errType != "InternalServerError" {
		t.Fatalf("panic %d %+v", st, c)
	}
}
