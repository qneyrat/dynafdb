package catalog_test

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// What becomes of a member of a request.
type fate int

const (
	handled fate = iota // it changes the answer
	refused             // dynafdb says it does not support it
	ignored             // dropped, and doc.go says so
)

type memberCase struct {
	fate  fate
	probe string // JSON members added to the request
}

// TestNoMemberIsDroppedSilently walks the members of CreateTable and
// UpdateTable: each must change the answer, be refused by name, or be listed
// in doc.go as ignored. A member new in the API model fails here until it
// has one of the three.
func TestNoMemberIsDroppedSilently(t *testing.T) {
	vector := `"IndexName":"vec","Dimensions":4,"DistanceFunction":"COSINE","VectorAttribute":{"AttributeName":"v"},"Projection":{"ProjectionType":"ALL"}`
	defs := `"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}]`
	gsi := `{"IndexName":"gsi1","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}`
	create := map[string]memberCase{
		"TableName":                 {handled, `"TableName":"other"`},
		"AttributeDefinitions":      {handled, defs},
		"KeySchema":                 {handled, `"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]`},
		"BillingMode":               {handled, `"BillingMode":"PROVISIONED"`},
		"TableThroughputMode":       {handled, `"BillingMode":null,"TableThroughputMode":"PROVISIONED"`},
		"ProvisionedThroughput":     {handled, `"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":3,"WriteCapacityUnits":3}`},
		"OnDemandThroughput":        {handled, `"OnDemandThroughput":{"MaxReadRequestUnits":7}`},
		"WarmThroughput":            {handled, `"WarmThroughput":{"ReadUnitsPerSecond":15000,"WriteUnitsPerSecond":5000}`},
		"DeletionProtectionEnabled": {handled, `"DeletionProtectionEnabled":true`},
		"GlobalSecondaryIndexes":    {handled, defs + `,"GlobalSecondaryIndexes":[` + gsi + `]`},
		"LocalSecondaryIndexes":     {handled, defs + `,"LocalSecondaryIndexes":[{"IndexName":"lsi1","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]`},
		"StreamSpecification":       {handled, `"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_IMAGE"}`},
		"SSESpecification":          {handled, `"SSESpecification":{"Enabled":true}`},
		"TableClass":                {handled, `"TableClass":"STANDARD_INFREQUENT_ACCESS"`},
		"Tags":                      {handled, `"Tags":[{"Key":"team","Value":"a"}]`},
		"ResourcePolicy":            {refused, `"ResourcePolicy":"{\"Version\":\"2012-10-17\",\"Statement\":[]}"`},
		"VectorIndexes":             {refused, `"VectorIndexes":[{` + vector + `}]`},

		"GlobalTableSourceArn":               {ignored, `"GlobalTableSourceArn":"arn:aws:dynamodb:eu-west-1:000000000000:table/src"`},
		"GlobalTableSettingsReplicationMode": {ignored, `"GlobalTableSettingsReplicationMode":"ENABLED"`},
	}
	update := map[string]memberCase{
		"TableName":                   {handled, `"TableName":"other"`},
		"AttributeDefinitions":        {handled, defs + `,"GlobalSecondaryIndexUpdates":[{"Create":` + gsi + `}]`},
		"GlobalSecondaryIndexUpdates": {handled, `"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"missing"}}]`},
		"BillingMode":                 {handled, `"BillingMode":"PROVISIONED"`},
		"TableThroughputMode":         {handled, `"TableThroughputMode":"PROVISIONED"`},
		"ProvisionedThroughput":       {handled, `"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":3,"WriteCapacityUnits":3}`},
		"OnDemandThroughput":          {handled, `"OnDemandThroughput":{"MaxReadRequestUnits":7}`},
		"WarmThroughput":              {handled, `"WarmThroughput":{"ReadUnitsPerSecond":15000,"WriteUnitsPerSecond":5000}`},
		"DeletionProtectionEnabled":   {handled, `"DeletionProtectionEnabled":true`},
		"StreamSpecification":         {handled, `"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_IMAGE"}`},
		"SSESpecification":            {handled, `"SSESpecification":{"Enabled":true}`},
		"TableClass":                  {handled, `"TableClass":"STANDARD_INFREQUENT_ACCESS"`},
		"VectorIndexUpdates":          {refused, `"VectorIndexUpdates":[{"Create":{` + vector + `}}]`},

		// Global tables, without a region group (package globaltables, D15).
		"ReplicaUpdates":                     {ignored, `"ReplicaUpdates":[{"Create":{"RegionName":"eu-west-1"}}]`},
		"MultiRegionConsistency":             {ignored, `"MultiRegionConsistency":"STRONG"`},
		"GlobalTableWitnessUpdates":          {ignored, `"GlobalTableWitnessUpdates":[{"Create":{"RegionName":"eu-west-1"}}]`},
		"DisassociationProtectionEnabled":    {ignored, `"DisassociationProtectionEnabled":true`},
		"GlobalTableSettingsReplicationMode": {ignored, `"GlobalTableSettingsReplicationMode":"ENABLED"`},
	}
	base := `{"TableName":"probe","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}`

	ctx := context.Background()
	c := newOracleCatalog(t)
	doc, err := os.ReadFile("doc.go")
	if err != nil {
		t.Fatal(err)
	}
	// answer runs a request on an empty cell; UpdateTable on the base table.
	answer := func(op, body string) any {
		defer dropAll(t, ctx, c)
		if op == "UpdateTable" {
			if _, err := call(ctx, c, "CreateTable", []byte(base)); err != nil {
				t.Fatal(err)
			}
		}
		out, err := call(ctx, c, op, []byte(body))
		if err != nil {
			pe, ok := protocol.AsError(err)
			if !ok {
				t.Fatalf("%s: %v", body, err)
			}
			return pe.Name() + ": " + pe.Message
		}
		v := jsonValue(t, out)
		tags := []api.Tag{}
		if arn, ok := v.(map[string]any)["TableDescription"].(map[string]any)["TableArn"].(string); ok {
			l, err := c.ListTagsOfResource(ctx, &api.ListTagsOfResourceInput{ResourceArn: &arn})
			if err != nil {
				t.Fatal(err)
			}
			tags = l.Tags
		}
		return []any{v, tags}
	}
	for _, op := range []struct {
		name  string
		in    reflect.Type
		base  string
		cases map[string]memberCase
	}{
		{"CreateTable", reflect.TypeFor[api.CreateTableInput](), base, create},
		{"UpdateTable", reflect.TypeFor[api.UpdateTableInput](), `{"TableName":"probe"}`, update},
	} {
		without := answer(op.name, op.base)
		for i := range op.in.NumField() {
			name := op.in.Field(i).Name
			mc, ok := op.cases[name]
			if !ok {
				t.Errorf("%s: member %s is neither handled, refused nor documented as ignored", op.name, name)
				continue
			}
			with := answer(op.name, addMembers(t, op.base, mc.probe))
			msg, _ := with.(string)
			unsupported := strings.Contains(msg, "not supported by dynafdb")
			switch same := reflect.DeepEqual(with, without); mc.fate {
			case handled:
				if same || unsupported {
					t.Errorf("%s: %s has no effect: %v", op.name, mc.probe, with)
				}
			case refused:
				if !unsupported {
					t.Errorf("%s: %s is not refused: %v", op.name, mc.probe, with)
				}
			case ignored:
				if !same {
					t.Errorf("%s: %s is not ignored: %v\nwithout: %v", op.name, mc.probe, with, without)
				}
				if !strings.Contains(string(doc), name) {
					t.Errorf("%s: doc.go does not say that %s is ignored", op.name, name)
				}
			}
		}
	}
}

// addMembers returns the JSON object base with members set.
func addMembers(t *testing.T, base, members string) string {
	t.Helper()
	var b, m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(base), &b); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte("{"+members+"}"), &m); err != nil {
		t.Fatal(err)
	}
	maps.Copy(b, m)
	out, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

// TestUnsupportedAfterTheChecks: a malformed request gets the service's
// answer even with a member dynafdb refuses.
func TestUnsupportedAfterTheChecks(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	base := `{"TableName":"uns","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`
	const invalid = "One or more parameter values were invalid: "
	for _, tc := range []struct{ members, want string }{
		{`"SSESpecification":{"Enabled":true,"SSEType":"KMS","KMSMasterKeyId":"alias/k"}`, catalog.MsgNoKMSKey},
		{`"SSESpecification":{"Enabled":true,"KMSMasterKeyId":"alias/k"}`, invalid + "SSEType KMS is required if KMSMasterKeyId is specified"},
		{`"SSESpecification":{"Enabled":true,"SSEType":"KMS","KMSMasterKeyId":""}`, "1 validation error detected: Value '' at 'sSESpecification.kMSMasterKeyId' failed to satisfy constraint: Member must have length greater than or equal to 1"},
		{`"ResourcePolicy":"{}","StreamSpecification":{"StreamEnabled":true}`, invalid + "Table is being created with a stream enabled, UpdateViewType is required"},
		{`"ResourcePolicy":"{}"`, catalog.MsgNoResourcePolicy},
		{`"VectorIndexes":[{"IndexName":"v"}]`, "5 validation errors detected: Value 'v' at 'vectorIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"},
	} {
		_, err := call(ctx, c, "CreateTable", []byte(addMembers(t, base, tc.members)))
		pe, ok := protocol.AsError(err)
		if !ok || pe.Name() != "ValidationException" || !strings.HasPrefix(pe.Message, tc.want) {
			t.Errorf("%s: %v\nwant %s", tc.members, err, tc.want)
		}
	}
	// Nothing was created.
	if out, err := c.ListTables(ctx, &api.ListTablesInput{}); err != nil || len(out.TableNames) != 0 {
		t.Errorf("tables %v, %v", out, err)
	}
}
