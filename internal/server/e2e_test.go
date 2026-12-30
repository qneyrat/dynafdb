package server_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/server"
)

type env struct {
	client *dynamodb.Client
	cat    *catalog.Catalog
	url    string
}

func newEnv(t *testing.T, auth string) *env {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(cat)
	srv, err := server.New(server.Config{Auth: auth, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, cat, eng)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	ak, secret := "x", "x"
	if auth == server.AuthSigV4 {
		cr, err := cat.CreateCredential(ctx, "e2e")
		if err != nil {
			t.Fatal(err)
		}
		ak, secret = cr.AccessKeyID, cr.Secret
	}
	return &env{client: newClient(hs.URL, ak, secret), cat: cat, url: hs.URL}
}

func newClient(url, ak, secret string) *dynamodb.Client {
	return dynamodb.New(dynamodb.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(url),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: ak, SecretAccessKey: secret, Source: "test"}, nil
		}),
		RetryMaxAttempts: 1,
	})
}

func s(v string) ddb.AttributeValue { return &ddb.AttributeValueMemberS{Value: v} }
func n(v string) ddb.AttributeValue { return &ddb.AttributeValueMemberN{Value: v} }
func apiErr(err error) smithy.APIError {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae
	}
	return nil
}

func TestE2ECrud(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, server.AuthSigV4)
	c := e.client

	ct, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String("e2e-items"),
		AttributeDefinitions: []ddb.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddb.ScalarAttributeTypeN},
		},
		KeySchema: []ddb.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddb.KeyTypeRange},
		},
		BillingMode: ddb.BillingModePayPerRequest,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ct.TableDescription.TableStatus != ddb.TableStatusActive || *ct.TableDescription.TableArn != "arn:aws:dynamodb:us-east-1:123456789012:table/e2e-items" {
		t.Fatalf("create: %+v", ct.TableDescription)
	}
	// Waiters work (DescribeTable).
	if err := dynamodb.NewTableExistsWaiter(c).Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("e2e-items")}, 5e9); err != nil {
		t.Fatal(err)
	}
	_, err = c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("e2e-items"),
		AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
		KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		BillingMode:          ddb.BillingModePayPerRequest,
	})
	var inUse *ddb.ResourceInUseException
	if !errors.As(err, &inUse) {
		t.Fatalf("duplicate create: %v", err)
	}

	key := map[string]ddb.AttributeValue{"pk": s("a"), "sk": n("1")}
	item := map[string]ddb.AttributeValue{"pk": s("a"), "sk": n("1"), "v": n("10"), "name": s("first")}
	if _, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("e2e-items"), Item: item,
		ConditionExpression: aws.String("attribute_not_exists(pk)")}); err != nil {
		t.Fatal(err)
	}
	// The same conditional put fails, with the old item.
	_, err = c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("e2e-items"), Item: item,
		ConditionExpression:                 aws.String("attribute_not_exists(pk)"),
		ReturnValuesOnConditionCheckFailure: ddb.ReturnValuesOnConditionCheckFailureAllOld})
	var ccf *ddb.ConditionalCheckFailedException
	if !errors.As(err, &ccf) || ccf.Item["name"].(*ddb.AttributeValueMemberS).Value != "first" {
		t.Fatalf("conditional put: %v", err)
	}

	got, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("e2e-items"), Key: key, ConsistentRead: aws.Bool(true),
		ReturnConsumedCapacity: ddb.ReturnConsumedCapacityTotal})
	if err != nil {
		t.Fatal(err)
	}
	if got.Item["v"].(*ddb.AttributeValueMemberN).Value != "10" || *got.ConsumedCapacity.CapacityUnits != 1 {
		t.Fatalf("get: %+v", got)
	}

	up, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String("e2e-items"), Key: key,
		UpdateExpression:          aws.String("SET v = v + :d, #n = :n"),
		ConditionExpression:       aws.String("v = :ten"),
		ExpressionAttributeNames:  map[string]string{"#n": "name"},
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":d": n("5"), ":n": s("second"), ":ten": n("10")},
		ReturnValues:              ddb.ReturnValueUpdatedOld})
	if err != nil {
		t.Fatal(err)
	}
	if up.Attributes["v"].(*ddb.AttributeValueMemberN).Value != "10" || up.Attributes["name"].(*ddb.AttributeValueMemberS).Value != "first" {
		t.Fatalf("UPDATED_OLD %+v", up.Attributes)
	}
	up, err = c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String("e2e-items"), Key: key,
		UpdateExpression: aws.String("REMOVE #n"), ExpressionAttributeNames: map[string]string{"#n": "name"},
		ReturnValues: ddb.ReturnValueAllNew})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := up.Attributes["name"]; ok || up.Attributes["v"].(*ddb.AttributeValueMemberN).Value != "15" {
		t.Fatalf("ALL_NEW %+v", up.Attributes)
	}
	// Failing condition on update.
	_, err = c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String("e2e-items"), Key: key,
		UpdateExpression: aws.String("SET v = :z"), ConditionExpression: aws.String("v = :z"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":z": n("0")}})
	if !errors.As(err, &ccf) {
		t.Fatalf("update condition: %v", err)
	}
	// Validation error, exact message.
	_, err = c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("e2e-items"), Item: item, ReturnValues: ddb.ReturnValueAllNew})
	if ae := apiErr(err); ae == nil || ae.ErrorCode() != "ValidationException" || ae.ErrorMessage() != "ReturnValues can only be ALL_OLD or NONE" {
		t.Fatalf("validation: %v", err)
	}

	// 400 KB item.
	bigKey := map[string]ddb.AttributeValue{"pk": s("big"), "sk": n("1")}
	big := map[string]ddb.AttributeValue{"pk": s("big"), "sk": n("1"), "data": s(strings.Repeat("x", 409600-13))}
	if _, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("e2e-items"), Item: big}); err != nil {
		t.Fatal(err)
	}
	gb, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("e2e-items"), Key: bigKey})
	if err != nil || len(gb.Item["data"].(*ddb.AttributeValueMemberS).Value) != 409600-13 {
		t.Fatalf("big get: %v", err)
	}
	big["data"] = s(strings.Repeat("x", 409600-12))
	_, err = c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("e2e-items"), Item: big})
	if ae := apiErr(err); ae == nil || ae.ErrorMessage() != "Item size has exceeded the maximum allowed size" {
		t.Fatalf("too big: %v", err)
	}

	del, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("e2e-items"), Key: key,
		ConditionExpression: aws.String("attribute_exists(v)"), ReturnValues: ddb.ReturnValueAllOld})
	if err != nil || del.Attributes["v"].(*ddb.AttributeValueMemberN).Value != "15" {
		t.Fatalf("delete: %v %+v", err, del)
	}
	gone, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("e2e-items"), Key: key})
	if err != nil || gone.Item != nil {
		t.Fatalf("after delete: %v %+v", err, gone.Item)
	}

	d, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("e2e-items")})
	if err != nil || *d.Table.ItemCount != 1 {
		t.Fatalf("describe: %v %v", err, d)
	}
	lt, err := c.ListTables(ctx, &dynamodb.ListTablesInput{})
	if err != nil || len(lt.TableNames) != 1 {
		t.Fatalf("list: %v %v", err, lt)
	}

	dt, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("e2e-items")})
	if err != nil || dt.TableDescription.TableStatus != ddb.TableStatusDeleting {
		t.Fatalf("delete table: %v", err)
	}
	if err := dynamodb.NewTableNotExistsWaiter(c).Wait(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("e2e-items")}, 5e9); err != nil {
		t.Fatal(err)
	}
	_, err = c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("e2e-items"), Key: bigKey})
	var rnf *ddb.ResourceNotFoundException
	if !errors.As(err, &rnf) {
		t.Fatalf("get after delete table: %v", err)
	}
}

func TestE2ETagsAndUnimplemented(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, server.AuthNone)
	c := e.client
	_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("e2e-tags"),
		AttributeDefinitions: []ddb.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS}},
		KeySchema:            []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		BillingMode:          ddb.BillingModePayPerRequest,
		Tags:                 []ddb.Tag{{Key: aws.String("env"), Value: aws.String("test")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	arn := aws.String("arn:aws:dynamodb:us-east-1:123456789012:table/e2e-tags")
	if _, err := c.TagResource(ctx, &dynamodb.TagResourceInput{ResourceArn: arn, Tags: []ddb.Tag{{Key: aws.String("team"), Value: aws.String("db")}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.UntagResource(ctx, &dynamodb.UntagResourceInput{ResourceArn: arn, TagKeys: []string{"env"}}); err != nil {
		t.Fatal(err)
	}
	tags, err := c.ListTagsOfResource(ctx, &dynamodb.ListTagsOfResourceInput{ResourceArn: arn})
	if err != nil || len(tags.Tags) != 1 || *tags.Tags[0].Key != "team" {
		t.Fatalf("tags %v %v", err, tags)
	}
	lim, err := c.DescribeLimits(ctx, &dynamodb.DescribeLimitsInput{})
	if err != nil || *lim.TableMaxReadCapacityUnits != 40000 {
		t.Fatalf("limits %v", err)
	}
	// A client that discovers its endpoint stays on this server.
	ep, err := c.DescribeEndpoints(ctx, &dynamodb.DescribeEndpointsInput{})
	if err != nil || len(ep.Endpoints) != 1 || "http://"+*ep.Endpoints[0].Address != e.url || ep.Endpoints[0].CachePeriodInMinutes != 1440 {
		t.Fatalf("endpoints %+v %v, server %s", ep, err, e.url)
	}
	_, err = c.DescribeContributorInsights(ctx, &dynamodb.DescribeContributorInsightsInput{TableName: aws.String("e2e-tags")})
	if ae := apiErr(err); ae == nil || ae.ErrorCode() != "UnknownOperationException" {
		t.Fatalf("unimplemented: %v", err)
	}
}

func TestE2ESigV4Rejects(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, server.AuthSigV4)
	bad := newClient(e.url, "DYNANOPE", "nope")
	_, err := bad.ListTables(ctx, &dynamodb.ListTablesInput{})
	if ae := apiErr(err); ae == nil || ae.ErrorCode() != "UnrecognizedClientException" {
		t.Fatalf("unknown key: %v", err)
	}
	// Unsigned request.
	req, _ := http.NewRequest("POST", e.url, strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 400 || !strings.Contains(string(body), "MissingAuthenticationTokenException") {
		t.Fatalf("unsigned: %d %s", resp.StatusCode, body)
	}
}
