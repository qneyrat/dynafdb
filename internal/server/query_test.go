package server_test

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/server"
)

// Query, Scan, BatchGetItem and BatchWriteItem through the AWS SDK for Go
// v2 and its paginators.
func TestE2EQueryScanBatch(t *testing.T) {
	ctx := context.Background()
	c := newEnv(t, server.AuthNone).client
	_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String("qsb_e2e"),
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
	var reqs []ddb.WriteRequest
	for i := 0; i < 40; i++ {
		reqs = append(reqs, ddb.WriteRequest{PutRequest: &ddb.PutRequest{Item: map[string]ddb.AttributeValue{
			"pk": s(fmt.Sprintf("p%d", i%2)), "sk": n(fmt.Sprint(i)), "odd": &ddb.AttributeValueMemberBOOL{Value: i%4 == 1},
		}}})
		if len(reqs) == 25 || i == 39 {
			out, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddb.WriteRequest{"qsb_e2e": reqs},
				ReturnConsumedCapacity: ddb.ReturnConsumedCapacityTotal})
			if err != nil {
				t.Fatal(err)
			}
			if len(out.UnprocessedItems) != 0 || *out.ConsumedCapacity[0].CapacityUnits != float64(len(reqs)) {
				t.Fatalf("%+v", out)
			}
			reqs = nil
		}
	}

	// Query p1 backward, 3 per page, with a filter: pages are cut before
	// filtering.
	p := dynamodb.NewQueryPaginator(c, &dynamodb.QueryInput{
		TableName:                 aws.String("qsb_e2e"),
		KeyConditionExpression:    aws.String("pk = :p AND sk >= :s"),
		FilterExpression:          aws.String("odd = :t"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":p": s("p1"), ":s": n("5"), ":t": &ddb.AttributeValueMemberBOOL{Value: true}},
		ScanIndexForward:          aws.Bool(false),
		Limit:                     aws.Int32(3),
	})
	var got []string
	scanned := int32(0)
	for p.HasMorePages() {
		out, err := p.NextPage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		scanned += out.ScannedCount
		for _, it := range out.Items {
			got = append(got, it["sk"].(*ddb.AttributeValueMemberN).Value)
		}
	}
	// p1 holds the odd sk; sk >= 5 gives 5..39 (18 items); odd = true for
	// sk % 4 == 1.
	want := []string{"37", "33", "29", "25", "21", "17", "13", "9", "5"}
	if fmt.Sprint(got) != fmt.Sprint(want) || scanned != 18 {
		t.Fatalf("got %v scanned %d", got, scanned)
	}

	// Parallel scan: three segments return every item once.
	seen := map[string]bool{}
	for seg := int32(0); seg < 3; seg++ {
		sp := dynamodb.NewScanPaginator(c, &dynamodb.ScanInput{TableName: aws.String("qsb_e2e"), Segment: aws.Int32(seg), TotalSegments: aws.Int32(3),
			Limit: aws.Int32(4), ProjectionExpression: aws.String("pk, sk")})
		for sp.HasMorePages() {
			out, err := sp.NextPage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, it := range out.Items {
				k := it["pk"].(*ddb.AttributeValueMemberS).Value + "/" + it["sk"].(*ddb.AttributeValueMemberN).Value
				if seen[k] || len(it) != 2 {
					t.Fatalf("item %s twice or %d attributes", k, len(it))
				}
				seen[k] = true
			}
		}
	}
	if len(seen) != 40 {
		t.Fatalf("%d items scanned", len(seen))
	}

	// BatchGetItem: missing keys are absent, every table is listed.
	bg, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddb.KeysAndAttributes{
		"qsb_e2e": {Keys: []map[string]ddb.AttributeValue{{"pk": s("p0"), "sk": n("0")}, {"pk": s("p0"), "sk": n("1")}, {"pk": s("p1"), "sk": n("39")}},
			ProjectionExpression: aws.String("sk")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var sks []string
	for _, it := range bg.Responses["qsb_e2e"] {
		sks = append(sks, it["sk"].(*ddb.AttributeValueMemberN).Value)
	}
	sort.Strings(sks)
	if fmt.Sprint(sks) != "[0 39]" || len(bg.UnprocessedKeys) != 0 {
		t.Fatalf("%v %v", sks, bg.UnprocessedKeys)
	}

	// Errors reach the SDK with DynamoDB's type and message.
	_, err = c.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("qsb_e2e")})
	if ae := apiErr(err); ae == nil || ae.ErrorCode() != "ValidationException" ||
		ae.ErrorMessage() != "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request." {
		t.Fatalf("err %v", err)
	}
	_, err = c.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("qsb_e2e"), Segment: aws.Int32(3), TotalSegments: aws.Int32(3)})
	if ae := apiErr(err); ae == nil || ae.ErrorMessage() != "1 validation error detected: Value '3' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 2" {
		t.Fatalf("err %v", err)
	}
	_, err = c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddb.WriteRequest{"qsb_e2e": {
		{DeleteRequest: &ddb.DeleteRequest{Key: map[string]ddb.AttributeValue{"pk": s("p0"), "sk": n("0")}}},
		{DeleteRequest: &ddb.DeleteRequest{Key: map[string]ddb.AttributeValue{"pk": s("p0"), "sk": n("0.0")}}},
	}}})
	if ae := apiErr(err); ae == nil || ae.ErrorMessage() != "Provided list of item keys contains duplicates" {
		t.Fatalf("err %v", err)
	}
	_, err = c.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("nope_e2e"), KeyConditionExpression: aws.String("pk = :p"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":p": s("x")}})
	if ae := apiErr(err); ae == nil || ae.ErrorCode() != "ResourceNotFoundException" {
		t.Fatalf("err %v", err)
	}
}
