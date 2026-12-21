package engine_test

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

type itemCase struct {
	N        int             `json:"n"`
	Op       string          `json:"op"`
	Request  json.RawMessage `json:"request"`
	Status   int             `json:"status"`
	Type     string          `json:"type"`
	Message  string          `json:"message"`
	Item     json.RawMessage `json:"item"`
	Response json.RawMessage `json:"response"`
}

// expand turns {"__repeat__": [c, n]} back into the long string.
func expand(v any) any {
	switch x := v.(type) {
	case map[string]any:
		if r, ok := x["__repeat__"].([]any); ok && len(x) == 1 {
			return strings.Repeat(r[0].(string), int(r[1].(float64)))
		}
		for k, e := range x {
			x[k] = expand(e)
		}
	case []any:
		for i, e := range x {
			x[i] = expand(e)
		}
	}
	return v
}

func newEngine(t *testing.T) (*engine.Engine, *catalog.Catalog) {
	t.Helper()
	db := fdbtest.Open(t)
	cat, err := catalog.New(context.Background(), db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	return engine.New(cat), cat
}

func callItem(ctx context.Context, e *engine.Engine, op string, body []byte) (any, error) {
	dec := func(v any) error { return protocol.Unmarshal(body, v) }
	switch op {
	case "PutItem":
		var in api.PutItemInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.PutItem(ctx, &in)
	case "GetItem":
		var in api.GetItemInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.GetItem(ctx, &in)
	case "UpdateItem":
		var in api.UpdateItemInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.UpdateItem(ctx, &in)
	case "DeleteItem":
		var in api.DeleteItemInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return e.DeleteItem(ctx, &in)
	}
	panic(op)
}

func asJSON(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Known divergences (see doc.go): DynamoDB Local ignores an
// AttributeUpdates entry without Action; the real service defaults to PUT,
// as we do.
var itemBodyDiffers = map[string]bool{
	`{"v":{"Value":{"N":"7"}}}`: true,
}

func TestOracleItems(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	_, err := cat.CreateTable(ctx, &api.CreateTableInput{
		TableName: api.Ptr("probe_item"),
		AttributeDefinitions: []api.AttributeDefinition{
			{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))},
			{AttributeName: api.Ptr("sk"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))},
		},
		KeySchema: []api.KeySchemaElement{
			{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))},
			{AttributeName: api.Ptr("sk"), KeyType: api.Ptr(api.KeyType("RANGE"))},
		},
		BillingMode: api.Ptr(api.BillingModePayPerRequest),
	})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("testdata/oracle_items.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []itemCase
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		var req any
		if err := json.Unmarshal(c.Request, &req); err != nil {
			t.Fatal(err)
		}
		body, _ := json.Marshal(expand(req))
		got, err := callItem(ctx, e, c.Op, body)
		label := c.Op + " " + truncate(string(c.Request), 160)
		switch {
		case c.Status == 500:
			if err == nil {
				t.Errorf("#%d %s: want an error (Local: 500)", c.N, label)
			}
		case c.Status != 200:
			pe, ok := protocol.AsError(err)
			if !ok {
				t.Errorf("#%d %s: want %s %q, got %v", c.N, label, c.Type, c.Message, err)
				continue
			}
			if pe.Name() != c.Type || pe.Message != c.Message {
				t.Errorf("#%d %s:\n got %s %q\nwant %s %q", c.N, label, pe.Name(), pe.Message, c.Type, c.Message)
				continue
			}
			var wantItem, gotItem any
			if c.Item != nil {
				_ = json.Unmarshal(c.Item, &wantItem)
			}
			if pe.Extra != nil {
				gotItem = asJSON(t, pe.Extra["Item"])
			}
			if !reflect.DeepEqual(wantItem, gotItem) {
				t.Errorf("#%d %s: Item %v, want %v", c.N, label, gotItem, wantItem)
			}
		default:
			if err != nil {
				t.Errorf("#%d %s: want success, got %v", c.N, label, err)
				continue
			}
			var want any
			_ = json.Unmarshal(c.Response, &want)
			g := asJSON(t, got)
			if reflect.DeepEqual(g, want) {
				continue
			}
			skip := false
			compact, _ := json.Marshal(req)
			for k := range itemBodyDiffers {
				if strings.Contains(string(compact), k) {
					skip = true
				}
			}
			if !skip {
				gb, _ := json.Marshal(g)
				t.Errorf("#%d %s:\n got %s\nwant %s", c.N, label, gb, c.Response)
			}
		}
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
