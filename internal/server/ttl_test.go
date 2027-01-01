package server_test

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
)

// TTL through the SDK: UpdateTimeToLive, DescribeTimeToLive, then the
// scheduled sweep run by a worker deletes the expired item only.
func TestE2ETTL(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	q, err := jobs.NewQueue(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Jobs = q
	reg := jobs.NewRegistry()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := server.New(server.Config{Logger: logger, Jobs: reg, TTLSweepEvery: time.Hour}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	c := newClient(hs.URL, "x", "x")

	tn := aws.String("e2e-ttl")
	if _, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            tn,
		AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
		KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		BillingMode:          ddb.BillingModePayPerRequest,
	}); err != nil {
		t.Fatal(err)
	}
	d, err := c.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: tn})
	if err != nil || d.TimeToLiveDescription.TimeToLiveStatus != ddb.TimeToLiveStatusDisabled || d.TimeToLiveDescription.AttributeName != nil {
		t.Fatalf("describe: %+v %v", d, err)
	}
	now := time.Now().Unix()
	for pk, exp := range map[string]int64{"old": now - 60, "new": now + 3600} {
		if _, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: tn,
			Item: map[string]ddb.AttributeValue{"pk": s(pk), "expires": n(strconv.FormatInt(exp, 10))}}); err != nil {
			t.Fatal(err)
		}
	}
	u, err := c.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{TableName: tn,
		TimeToLiveSpecification: &ddb.TimeToLiveSpecification{AttributeName: aws.String("expires"), Enabled: aws.Bool(true)}})
	if err != nil || !*u.TimeToLiveSpecification.Enabled || *u.TimeToLiveSpecification.AttributeName != "expires" {
		t.Fatalf("update: %+v %v", u, err)
	}
	d, err = c.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: tn})
	if err != nil || d.TimeToLiveDescription.TimeToLiveStatus != ddb.TimeToLiveStatusEnabled || *d.TimeToLiveDescription.AttributeName != "expires" {
		t.Fatalf("describe: %+v %v", d, err)
	}
	_, err = c.UpdateTimeToLive(ctx, &dynamodb.UpdateTimeToLiveInput{TableName: tn,
		TimeToLiveSpecification: &ddb.TimeToLiveSpecification{AttributeName: aws.String("other"), Enabled: aws.Bool(true)}})
	if ae := apiErr(err); ae == nil || ae.ErrorCode() != "ValidationException" || ae.ErrorMessage() != "TimeToLive is active on a different AttributeName: current AttributeName is expires" {
		t.Fatalf("different attribute: %v", err)
	}
	// The expired item is still readable until the sweep runs.
	g, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: tn, Key: map[string]ddb.AttributeValue{"pk": s("old")}})
	if err != nil || g.Item == nil {
		t.Fatalf("get before sweep: %+v %v", g, err)
	}
	// One worker pass: the schedule enqueues the sweep (first run is due at
	// once), then the runner takes its tasks.
	r := &jobs.Runner{Queue: q, Registry: reg, Logger: logger}
	for range 3 {
		if _, err := r.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	g, err = c.GetItem(ctx, &dynamodb.GetItemInput{TableName: tn, Key: map[string]ddb.AttributeValue{"pk": s("old")}})
	if err != nil || g.Item != nil {
		t.Fatalf("expired item after sweep: %+v %v", g.Item, err)
	}
	g, err = c.GetItem(ctx, &dynamodb.GetItemInput{TableName: tn, Key: map[string]ddb.AttributeValue{"pk": s("new")}})
	if err != nil || g.Item == nil {
		t.Fatalf("live item after sweep: %+v %v", g, err)
	}
}
