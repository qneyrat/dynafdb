package catalog_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/servicetest"
)

// oracleCase is one request recorded on DynamoDB Local by
// testdata/gen_oracle.py.
type oracleCase struct {
	Name     string          `json:"name"`
	Op       string          `json:"op"`
	Request  json.RawMessage `json:"request"`
	Status   int             `json:"status"`
	Type     string          `json:"type"`
	Message  string          `json:"message"`
	Response json.RawMessage `json:"response"`
	Setup    json.RawMessage `json:"setup"`

	service *servicetest.Overrides
}

func loadCases(t *testing.T, file string) []oracleCase {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var cs []oracleCase
	if err := json.Unmarshal(b, &cs); err != nil {
		t.Fatal(err)
	}
	service := servicetest.Load(t, strings.TrimSuffix(filepath.Base(file), ".json"))
	for i := range cs {
		cs[i].service = service
	}
	return cs
}

// newOracleCatalog uses DynamoDB Local's region and account so that ARNs
// compare equal.
func newOracleCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	db := fdbtest.Open(t)
	c, err := catalog.New(context.Background(), db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// call runs one operation through protocol.Unmarshal like the server does.
func call(ctx context.Context, c *catalog.Catalog, op string, body []byte) (any, error) {
	dec := func(v any) error { return protocol.Unmarshal(body, v) }
	switch op {
	case "CreateTable":
		var in api.CreateTableInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.CreateTable(ctx, &in)
	case "UpdateTable":
		var in api.UpdateTableInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.UpdateTable(ctx, &in)
	case "DeleteTable":
		var in api.DeleteTableInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.DeleteTable(ctx, &in)
	case "DescribeTable":
		var in api.DescribeTableInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.DescribeTable(ctx, &in)
	case "ListTables":
		var in api.ListTablesInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.ListTables(ctx, &in)
	}
	panic("unknown op " + op)
}

// volatile members of a TableDescription, removed before comparing.
var volatile = []string{"CreationDateTime", "TableId", "LatestStreamLabel", "LatestStreamArn", "LastUpdateToPayPerRequestDateTime"}

func normalize(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for _, k := range volatile {
			delete(x, k)
		}
		// DynamoDB Local lists AttributeDefinitions in hash order after an
		// UpdateTable; compare them as a set.
		if ad, ok := x["AttributeDefinitions"].([]any); ok {
			sort.Slice(ad, func(i, j int) bool {
				return ad[i].(map[string]any)["AttributeName"].(string) < ad[j].(map[string]any)["AttributeName"].(string)
			})
		}
		for k, e := range x {
			x[k] = normalize(e)
		}
	case []any:
		for i, e := range x {
			x[i] = normalize(e)
		}
	}
	return v
}

func jsonValue(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return normalize(out)
}

func check(t *testing.T, c oracleCase, got any, err error, compareBody bool) {
	t.Helper()
	if c.Status != 200 {
		if c.Status == 500 {
			// DynamoDB Local fails; we answer a ValidationException.
			if err == nil {
				t.Errorf("%s: want an error (Local: 500), got success", c.Name)
			}
			return
		}
	}
	var ours servicetest.Answer
	if err != nil {
		ours = servicetest.Answer{Type: "InternalServerError", Message: err.Error()}
		if e, ok := protocol.AsError(err); ok {
			ours = servicetest.Answer{Type: e.Name(), Message: e.Message}
		}
	}
	if diff, done := c.service.Check(c.Name, servicetest.Answer{Type: c.Type, Message: c.Message}, ours); done || c.Status != 200 {
		if diff != "" {
			t.Errorf("%s:\n%s", c.Name, diff)
		}
		return
	}
	if !compareBody {
		return
	}
	var want any
	if err := json.Unmarshal(c.Response, &want); err != nil {
		t.Fatal(err)
	}
	want = normalize(want)
	g := jsonValue(t, got)
	if !reflect.DeepEqual(g, want) {
		gb, _ := json.Marshal(g)
		wb, _ := json.Marshal(want)
		t.Errorf("%s:\n got %s\nwant %s", c.Name, gb, wb)
	}
}

func dropAll(t *testing.T, ctx context.Context, c *catalog.Catalog) {
	t.Helper()
	out, err := c.ListTables(ctx, &api.ListTablesInput{})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range out.TableNames {
		_, _ = c.UpdateTable(ctx, &api.UpdateTableInput{TableName: api.Ptr(n), DeletionProtectionEnabled: api.Ptr(false)})
		if _, err := c.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr(n)}); err != nil {
			t.Fatalf("delete %s: %v", n, err)
		}
	}
}

// Differences with DynamoDB Local we keep on purpose (see doc.go).
var createBodyDiffers = map[string]bool{
	// Local returns Tags nowhere and accepts tags without key; we keep tags.
	"tags_nokey": true, "tags_empty_key": true,
}

func TestOracleCreateTable(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	for _, oc := range loadCases(t, "testdata/oracle_create.json") {
		if oc.Setup != nil {
			if _, err := call(ctx, c, "CreateTable", oc.Setup); err != nil {
				t.Fatalf("%s setup: %v", oc.Name, err)
			}
		}
		got, err := call(ctx, c, oc.Op, oc.Request)
		if createBodyDiffers[oc.Name] {
			// Real DynamoDB rejects an empty or missing tag key.
			if err == nil {
				t.Errorf("%s: want a tag validation error", oc.Name)
			}
		} else {
			check(t, oc, got, err, true)
		}
		dropAll(t, ctx, c)
	}
}

func TestOracleUpdateSequence(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	for _, oc := range loadCases(t, "testdata/oracle_update.json") {
		got, err := call(ctx, c, oc.Op, oc.Request)
		switch oc.Name {
		case "delete":
			// Local answers ACTIVE; DynamoDB (and we) answer DELETING.
			out := got.(*api.DeleteTableOutput)
			if err != nil || *out.TableDescription.TableStatus != "DELETING" {
				t.Errorf("delete: %v", err)
			}
			continue
		}
		check(t, oc, got, err, true)
	}
	// The table is gone, and its name can be reused at once.
	if _, err := c.DescribeTable(ctx, &api.DescribeTableInput{TableName: api.Ptr("probe_ut")}); !protocol.IsError(err, "ResourceNotFoundException") {
		t.Fatalf("describe after delete: %v", err)
	}
}

func TestListTablesPaging(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	names := []string{"tab-c", "tab-a", "tab-e", "tab-b", "tab-d"}
	for _, n := range names {
		_, err := c.CreateTable(ctx, &api.CreateTableInput{
			TableName:            api.Ptr(n),
			AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
			KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
			BillingMode:          api.Ptr(api.BillingModePayPerRequest),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	var start *string
	for pages := 0; ; pages++ {
		out, err := c.ListTables(ctx, &api.ListTablesInput{Limit: api.Ptr(int32(2)), ExclusiveStartTableName: start})
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, out.TableNames...)
		if out.LastEvaluatedTableName == nil {
			break
		}
		start = out.LastEvaluatedTableName
		if pages > 5 {
			t.Fatal("too many pages")
		}
	}
	if !reflect.DeepEqual(got, []string{"tab-a", "tab-b", "tab-c", "tab-d", "tab-e"}) {
		t.Fatalf("got %v", got)
	}
	// Exactly a multiple of the limit: the last page has no LastEvaluatedTableName
	// only when nothing follows.
	out, _ := c.ListTables(ctx, &api.ListTablesInput{Limit: api.Ptr(int32(5))})
	if out.LastEvaluatedTableName != nil {
		t.Fatalf("LastEvaluatedTableName %v", *out.LastEvaluatedTableName)
	}
	_ = time.Now
}

// TestOracleMultiKeyCreateTable replays testdata/oracle_mgsi_create.json
// (gen_mgsi_oracle.py): GSIs with multi-attribute keys.
func TestOracleMultiKeyCreateTable(t *testing.T) {
	ctx := context.Background()
	c := newOracleCatalog(t)
	for _, oc := range loadCases(t, "testdata/oracle_mgsi_create.json") {
		got, err := call(ctx, c, oc.Op, oc.Request)
		check(t, oc, got, err, true)
		dropAll(t, ctx, c)
	}
}
