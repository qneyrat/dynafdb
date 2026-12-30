package catalog_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

const onDemandTable = `{"TableName":"t01","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`

func must(t *testing.T, c *catalog.Catalog, op, body string) *api.TableDescription {
	t.Helper()
	out, err := call(context.Background(), c, op, []byte(body))
	if err != nil {
		t.Fatalf("%s %s: %v", op, body, err)
	}
	switch o := out.(type) {
	case *api.CreateTableOutput:
		return o.TableDescription
	case *api.UpdateTableOutput:
		return o.TableDescription
	case *api.DescribeTableOutput:
		return o.Table
	}
	return nil
}

func warm(d *api.TableDescription) string {
	if d.WarmThroughput == nil {
		return "none"
	}
	return fmt.Sprintf("%d/%d %s", *d.WarmThroughput.ReadUnitsPerSecond, *d.WarmThroughput.WriteUnitsPerSecond, *d.WarmThroughput.Status)
}

// TestWarmThroughput follows the warm throughput of a table through changes
// of capacity: the highest value reached, never lowered; an UpdateTable
// answers with the value from before it.
func TestWarmThroughput(t *testing.T) {
	c := newOracleCatalog(t)
	must(t, c, "CreateTable", `{"TableName":"t01","ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":7},"WarmThroughput":{"ReadUnitsPerSecond":30},"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`)
	for _, s := range []struct{ members, answer, after string }{
		{``, "", "30/7 ACTIVE"},
		{`"ProvisionedThroughput":{"ReadCapacityUnits":40,"WriteCapacityUnits":6}`, "30/7 ACTIVE", "40/7 ACTIVE"},
		{`"ProvisionedThroughput":{"ReadCapacityUnits":4,"WriteCapacityUnits":6}`, "40/7 ACTIVE", "40/7 ACTIVE"},
		{`"WarmThroughput":{"WriteUnitsPerSecond":9}`, "40/7 UPDATING", "40/9 ACTIVE"},
		{`"BillingMode":"PAY_PER_REQUEST"`, "40/9 ACTIVE", "12000/4000 ACTIVE"},
		{`"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}`, "12000/4000 ACTIVE", "12000/4000 ACTIVE"},
	} {
		if s.members != "" {
			if got := warm(must(t, c, "UpdateTable", `{"TableName":"t01",`+s.members+`}`)); got != s.answer {
				t.Errorf("%s: answer %s, want %s", s.members, got, s.answer)
			}
		}
		if got := warm(must(t, c, "DescribeTable", `{"TableName":"t01"}`)); got != s.after {
			t.Errorf("%s: then %s, want %s", s.members, got, s.after)
		}
	}
	_, err := call(context.Background(), c, "UpdateTable", []byte(`{"TableName":"t01","WarmThroughput":{"ReadUnitsPerSecond":11999}}`))
	if want := "One or more parameter values were invalid: Requested ReadUnitsPerSecond for WarmThroughput for table is lower than current WarmThroughput, decreasing WarmThroughput is not supported"; !hasMessage(err, "ValidationException", want) {
		t.Errorf("lowered: %v", err)
	}
}

func hasMessage(err error, name, msg string) bool {
	e, ok := protocol.AsError(err)
	return ok && e.Name() == name && e.Message == msg
}

// TestDescriptionMembers checks the members DynamoDB Local lacks.
func TestDescriptionMembers(t *testing.T) {
	c := newOracleCatalog(t)
	must(t, c, "CreateTable", onDemandTable)
	d := must(t, c, "UpdateTable", `{"TableName":"t01","SSESpecification":{"Enabled":true,"SSEType":"KMS"}}`)
	if d.SSEDescription == nil || *d.SSEDescription.Status != "ENABLED" || *d.SSEDescription.SSEType != "KMS" || d.SSEDescription.KMSMasterKeyArn != nil {
		t.Errorf("SSEDescription %+v", d.SSEDescription)
	}
	if s := d.TableThroughputModeSummary; s == nil || *s.TableThroughputMode != api.BillingModePayPerRequest {
		t.Errorf("TableThroughputModeSummary %+v", s)
	}
	if d = must(t, c, "UpdateTable", `{"TableName":"t01","SSESpecification":{"Enabled":false}}`); d.SSEDescription != nil {
		t.Errorf("disabled: SSEDescription %+v", d.SSEDescription)
	}
	// UPDATING is in the answer of a change the service applies in the
	// background, and nowhere after.
	for _, s := range []struct{ members, status string }{
		{`"DeletionProtectionEnabled":false`, "ACTIVE"},
		{`"OnDemandThroughput":{"MaxReadRequestUnits":5}`, "ACTIVE"},
		{`"TableClass":"STANDARD_INFREQUENT_ACCESS"`, "UPDATING"},
		{`"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}`, "UPDATING"},
		{`"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}`, "UPDATING"},
	} {
		if d := must(t, c, "UpdateTable", `{"TableName":"t01",`+s.members+`}`); string(*d.TableStatus) != s.status {
			t.Errorf("%s: %s, want %s", s.members, *d.TableStatus, s.status)
		}
		if d := must(t, c, "DescribeTable", `{"TableName":"t01"}`); *d.TableStatus != "ACTIVE" {
			t.Errorf("%s: then %s", s.members, *d.TableStatus)
		}
	}
	out, err := c.DeleteTable(context.Background(), &api.DeleteTableInput{TableName: api.Ptr("t01")})
	if err != nil {
		t.Fatal(err)
	}
	d = out.TableDescription
	if *d.TableStatus != "DELETING" || d.KeySchema != nil || d.AttributeDefinitions != nil || d.CreationDateTime != nil || d.WarmThroughput != nil ||
		d.TableArn == nil || d.ProvisionedThroughput == nil || d.StreamSpecification == nil {
		t.Errorf("deleted: %+v", d)
	}
}

// TestTableClassLimit: two changes in 30 days, not counting the class of
// CreateTable nor a class already in force.
func TestTableClassLimit(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	c, err := catalog.New(ctx, fdbtest.Open(t), catalog.Config{Region: "ddblocal", Account: "000000000000", Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	must(t, c, "CreateTable", onDemandTable)
	set := func(class string) error {
		_, err := call(ctx, c, "UpdateTable", []byte(`{"TableName":"t01","TableClass":"`+class+`"}`))
		return err
	}
	for _, class := range []string{"STANDARD", "STANDARD_INFREQUENT_ACCESS", "STANDARD_INFREQUENT_ACCESS", "STANDARD"} {
		if err := set(class); err != nil {
			t.Fatalf("%s: %v", class, err)
		}
	}
	for _, class := range []string{"STANDARD", "STANDARD_INFREQUENT_ACCESS"} {
		if err := set(class); !hasMessage(err, "LimitExceededException", "Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s).") {
			t.Errorf("%s: %v", class, err)
		}
	}
	now = now.Add(30 * 24 * time.Hour)
	if err := set("STANDARD_INFREQUENT_ACCESS"); err != nil {
		t.Errorf("after 30 days: %v", err)
	}
}

// TestUpdateTableOrder: the checks that need no table come before the
// lookup, in the service's order.
func TestUpdateTableOrder(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	const invalid = "One or more parameter values were invalid: "
	const missing = "Requested resource not found: Table: t01 not found"
	for _, tc := range []struct{ members, name, want string }{
		{`"TableClass":"X","BillingMode":"Y"`, "ValidationException", catalog.MsgTableClass},
		{`"BillingMode":"Y","SSESpecification":{"Enabled":false,"SSEType":"KMS"}`, "ValidationException", "1 validation error detected: Value 'Y' at 'billingMode' failed to satisfy constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]"},
		{`"BillingMode":"PROVISIONED"`, "ValidationException", invalid + "ProvisionedThroughput must be specified when BillingMode is PROVISIONED"},
		{`"TableClass":"STANDARD","DeletionProtectionEnabled":true`, "ValidationException", invalid + "TableClass modification must be the only operation in the request"},
		{`"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"ix1"}},{"Delete":{"IndexName":"ix1"}}]`, "ValidationException", invalid + "Only one global secondary index update per index is allowed simultaneously. Index: ix1"},
		{`"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"ix1"},"Update":{"IndexName":"ix2"}}]`, "ValidationException", invalid + "Only one global secondary index action is allowed per GlobalSecondaryIndexUpdate object"},
		{`"StreamSpecification":{"StreamEnabled":false},"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"ix1","WarmThroughput":{"ReadUnitsPerSecond":1}}}]`, "ValidationException", invalid + "WarmThroughput must be the only operation in the request"},
		{`"WarmThroughput":{"ReadUnitsPerSecond":1}`, "ResourceNotFoundException", missing},
		{`"DeletionProtectionEnabled":true`, "ResourceNotFoundException", missing},
	} {
		_, err := call(ctx, c, "UpdateTable", []byte(`{"TableName":"t01",`+tc.members+`}`))
		if !hasMessage(err, tc.name, tc.want) {
			t.Errorf("%s: %v\nwant %s", tc.members, err, tc.want)
		}
	}
}

// TestControlTableNameARN: the control plane takes the ARN of a table of
// this deployment only.
func TestControlTableNameARN(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	must(t, c, "CreateTable", onDemandTable)
	arn := "arn:aws:dynamodb:ddblocal:000000000000:table/t01"
	if d := must(t, c, "DescribeTable", `{"TableName":"`+arn+`"}`); *d.TableName != "t01" {
		t.Errorf("described %s", *d.TableName)
	}
	for _, tc := range []struct{ arn, name, want string }{
		{"arn:aws:dynamodb:ddblocal:111111111111:table/t01", "AccessDeniedException", catalog.MsgAccessDenied},
		{"arn:aws:dynamodb:us-west-2:000000000000:table/t01", "ValidationException", "1 validation error detected: Invalid AWS region in 'arn:aws:dynamodb:us-west-2:000000000000:table/t01'"},
	} {
		if _, err := call(ctx, c, "DescribeTable", []byte(`{"TableName":"`+tc.arn+`"}`)); !hasMessage(err, tc.name, tc.want) {
			t.Errorf("%s: %v", tc.arn, err)
		}
	}
}
