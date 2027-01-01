package catalog_test

import (
	"context"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// UpdateTable messages found by the external suites (test/conformance),
// checked on DynamoDB Local.
func TestConfUpdateTableIndexMessages(t *testing.T) {
	ctx := context.Background()
	c, err := catalog.New(ctx, fdbtest.Open(t), catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	gsi := func(name, attr string) string {
		return `{"IndexName":"` + name + `","KeySchema":[{"AttributeName":"` + attr + `","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}`
	}
	var create api.CreateTableInput
	if err := protocol.Unmarshal([]byte(`{"TableName":"conf","BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"p","AttributeType":"S"},{"AttributeName":"xyz","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"p","KeyType":"HASH"}],"GlobalSecondaryIndexes":[`+gsi("index1", "xyz")+`]}`), &create); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateTable(ctx, &create); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, body, code, msg string }{
		{"existing index", `{"TableName":"conf","AttributeDefinitions":[{"AttributeName":"xyz","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":` + gsi("index1", "xyz") + `}]}`,
			"ValidationException", "Attempting to create an index which already exists"},
		{"attribute redefined", `{"TableName":"conf","AttributeDefinitions":[{"AttributeName":"xyz","AttributeType":"N"}],"GlobalSecondaryIndexUpdates":[{"Create":` + gsi("index2", "xyz") + `}]}`,
			"ValidationException",
			// The service's sentence; DynamoDB Local's is "invalid attribute,
			// SchemaElement redefined should be of same type as previously defined".
			"One or more parameter values were invalid: Attributes cannot be redefined. Please check that your attribute has the same type as previously defined. " +
				"Existing schema: Schema:[SchemaElement: key{xyz:S:HASH}] New schema: Schema:[SchemaElement: key{xyz:N:HASH}]"},
	} {
		var in api.UpdateTableInput
		if err := protocol.Unmarshal([]byte(tc.body), &in); err != nil {
			t.Fatal(err)
		}
		_, err := c.UpdateTable(ctx, &in)
		pe, ok := protocol.AsError(err)
		if !ok || pe.Name() != tc.code || pe.Message != tc.msg {
			t.Errorf("%s: %v, want %s %q", tc.name, err, tc.code, tc.msg)
		}
	}
}
