package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/servicetest"
)

// readCase is one request of testdata/oracle_read.json (gen_read_oracle.py
// documents the comparison modes).
type readCase struct {
	N        int               `json:"n"`
	Op       string            `json:"op"`
	Cmp      string            `json:"cmp"`
	Note     string            `json:"note"`
	Diff     string            `json:"diff"`
	Request  json.RawMessage   `json:"request"`
	Status   int               `json:"status"`
	Type     string            `json:"type"`
	Message  string            `json:"message"`
	Response json.RawMessage   `json:"response"`
	Pages    []json.RawMessage `json:"pages"`
}

type readOracle struct {
	Setup []struct {
		Op      string          `json:"op"`
		Request json.RawMessage `json:"request"`
	} `json:"setup"`
	Cases []readCase `json:"cases"`
}

// expandJSON decodes raw JSON and expands {"__repeat__": [c, n]}.
func expandJSON(t *testing.T, raw json.RawMessage) any {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return expand(v)
}

func body(t *testing.T, raw json.RawMessage) []byte {
	t.Helper()
	b, err := json.Marshal(expandJSON(t, raw))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// callRead decodes a request body as the protocol layer does and runs it.
func callRead(ctx context.Context, e *engine.Engine, op string, b []byte) (any, error) {
	switch op {
	case "Query":
		// As protocol.TypedPrecheck does for the server.
		var in api.QueryInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			if protocol.IsError(err, "ValidationException") {
				return nil, engine.PrecheckQuery(&in, err)
			}
			return nil, err
		}
		return e.Query(ctx, &in)
	case "Scan":
		var in api.ScanInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			if protocol.IsError(err, "ValidationException") {
				return nil, engine.PrecheckScan(&in, err)
			}
			return nil, err
		}
		return e.Scan(ctx, &in)
	case "BatchGetItem":
		var in api.BatchGetItemInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			return nil, err
		}
		return e.BatchGetItem(ctx, &in)
	case "BatchWriteItem":
		var in api.BatchWriteItemInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			return nil, err
		}
		return e.BatchWriteItem(ctx, &in)
	case "PutItem":
		var in api.PutItemInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			return nil, err
		}
		return e.PutItem(ctx, &in)
	case "UpdateItem":
		var in api.UpdateItemInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			return nil, err
		}
		return e.UpdateItem(ctx, &in)
	case "DeleteItem":
		var in api.DeleteItemInput
		if err := protocol.Unmarshal(b, &in); err != nil {
			return nil, err
		}
		return e.DeleteItem(ctx, &in)
	}
	panic(op)
}

func TestReadOracle(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	e.AddHook(index.Hook{})
	raw, err := os.ReadFile("testdata/oracle_read.json")
	if err != nil {
		t.Fatal(err)
	}
	var o readOracle
	if err := json.Unmarshal(raw, &o); err != nil {
		t.Fatal(err)
	}
	for _, s := range o.Setup {
		b := body(t, s.Request)
		switch s.Op {
		case "CreateTable":
			var in api.CreateTableInput
			if err := protocol.Unmarshal(b, &in); err != nil {
				t.Fatal(err)
			}
			if _, err := cat.CreateTable(ctx, &in); err != nil {
				t.Fatal(err)
			}
		default:
			if _, err := callRead(ctx, e, s.Op, b); err != nil {
				t.Fatalf("setup %s: %v", s.Op, err)
			}
		}
	}
	service := servicetest.Load(t, "oracle_read")
	failures := 0
	for _, c := range o.Cases {
		b := body(t, c.Request)
		label := fmt.Sprintf("#%d %s %s %s", c.N, c.Op, c.Note, truncate(string(b), 300))
		if c.Diff != "" {
			// A known difference with DynamoDB Local (engine doc.go): the
			// request must still be answered.
			if _, err := callRead(ctx, e, c.Op, b); err != nil && !protocol.IsError(err, "ValidationException") {
				t.Errorf("%s: %v", label, err)
			}
			continue
		}
		if msg := checkReadCase(t, ctx, e, service, c, b); msg != "" {
			failures++
			if failures <= 60 {
				t.Errorf("%s:\n%s", label, msg)
			}
		}
		if c.Op == "BatchWriteItem" && c.Status == 200 {
			// Local ignores an unknown value of these two and writes; the
			// service refuses it. Write, for the cases that read after.
			var in api.BatchWriteItemInput
			if err := protocol.Unmarshal(b, &in); err != nil {
				t.Fatal(err)
			}
			if in.ReturnConsumedCapacity != nil || in.ReturnItemCollectionMetrics != nil {
				in.ReturnConsumedCapacity, in.ReturnItemCollectionMetrics = nil, nil
				if _, err := e.BatchWriteItem(ctx, &in); err != nil {
					t.Errorf("%s: %v", label, err)
				}
			}
		}
	}
	if failures > 0 {
		t.Errorf("%d of %d cases differ", failures, len(o.Cases))
	}
}

// serviceMembers are the members that the service answers otherwise in a
// response recorded on DynamoDB Local, by case.
var serviceMembers = map[int]map[string]string{
	// BatchGetItem charges an absent key the minimum read
	// (tests/test_legacy_condition_parity.py).
	1283: {"ConsumedCapacity": `[{"CapacityUnits":0.5,"Table":{"CapacityUnits":0.5},"TableName":"qsb_hash"},{"CapacityUnits":3,"Table":{"CapacityUnits":3},"TableName":"qsb_comp"}]`},
	1285: {"ConsumedCapacity": `[{"CapacityUnits":0.5,"TableName":"qsb_comp"}]`},
	// BatchWriteItem lists no collection without a local index, and says so
	// (tests/test_expression_semantics.py).
	1322: {"ItemCollectionMetrics": `{}`},
}

func checkReadCase(t *testing.T, ctx context.Context, e *engine.Engine, service *servicetest.Overrides, c readCase, b []byte) string {
	switch c.Cmp {
	case "qdrain", "sdrain", "segdrain":
		return checkDrain(t, ctx, e, c, b)
	}
	got, err := callRead(ctx, e, c.Op, b)
	diff, done := service.Check(fmt.Sprintf("#%d %s", c.N, c.Op), servicetest.Answer{Type: c.Type, Message: c.Message}, answerOf(err))
	if done || c.Status != 200 {
		return diff
	}
	if c.Cmp == "error" {
		return ""
	}
	want := expandJSON(t, c.Response).(map[string]any)
	for m, v := range serviceMembers[c.N] {
		var member any
		if err := json.Unmarshal([]byte(v), &member); err != nil {
			t.Fatal(err)
		}
		want[m] = member
	}
	g := asJSON(t, got).(map[string]any)
	if c.Op == "Query" {
		chargeEmptyQuery(want, asMap(asJSON(t, c.Request))["ConsistentRead"] == true)
	}
	switch c.Cmp {
	case "exact", "set", "counts":
		if msg := relaxLEK(t, ctx, e, c, b, g, want); msg != "" {
			return msg
		}
	}
	switch c.Cmp {
	case "set":
		sortItems(g["Items"])
		sortItems(want["Items"])
	case "counts":
		for _, m := range []map[string]any{g, want} {
			delete(m, "Items")
			delete(m, "ConsumedCapacity")
			if lek, ok := m["LastEvaluatedKey"].(map[string]any); ok {
				names := []string{}
				for k := range lek {
					names = append(names, k)
				}
				sort.Strings(names)
				m["LastEvaluatedKey"] = names
			}
		}
	case "bget", "bget_big":
		for _, m := range []map[string]any{g, want} {
			if r, ok := m["Responses"].(map[string]any); ok {
				for k, v := range r {
					sortItems(v)
					if c.Cmp == "bget_big" || len(asMap(m["UnprocessedKeys"])) > 0 {
						r[k] = len(v.([]any))
					}
				}
			}
			if u, ok := m["UnprocessedKeys"].(map[string]any); ok {
				for k, v := range u {
					ka := v.(map[string]any)
					ka["Keys"] = len(ka["Keys"].([]any))
					u[k] = ka
				}
			}
			sortCapacity(m)
		}
	case "bwrite":
		sortCapacity(g)
		sortCapacity(want)
	}
	if !reflect.DeepEqual(g, want) {
		return fmt.Sprintf(" got %s\nwant %s", truncate(jsonString(g), 1500), truncate(jsonString(want), 1500))
	}
	return ""
}

// chargeEmptyQuery gives the recorded answer of a Query that read nothing the
// capacity Amazon DynamoDB charges, one minimum read (ExtendDB suite,
// tests/test_query_emptied_partition.py; DynamoDB Local: nothing). It goes
// on the arm that is read.
func chargeEmptyQuery(want map[string]any, consistent bool) {
	c := asMap(want["ConsumedCapacity"])
	if c == nil || want["ScannedCount"] != float64(0) || c["CapacityUnits"] != float64(0) {
		return
	}
	units := 0.5
	if consistent {
		units = 1
	}
	c["CapacityUnits"] = units
	read := asMap(c["Table"])
	for _, arm := range []string{"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} {
		for _, ix := range asMap(c[arm]) {
			read = asMap(ix)
		}
	}
	if read != nil {
		read["CapacityUnits"] = units
	}
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// relaxLEK accepts a LastEvaluatedKey that DynamoDB Local leaves out when a
// page stops on Limit at the very end of the range (Local looks ahead in
// its storage; we, like the real service, do not): only on a page that read
// Limit items, and the next page from it must be empty and final.
func relaxLEK(t *testing.T, ctx context.Context, e *engine.Engine, c readCase, b []byte, g, want map[string]any) string {
	if _, ok := want["LastEvaluatedKey"]; ok {
		return ""
	}
	lek, ok := g["LastEvaluatedKey"]
	if !ok {
		return ""
	}
	var req map[string]any
	if err := json.Unmarshal(b, &req); err != nil {
		t.Fatal(err)
	}
	if lim, ok := req["Limit"].(float64); !ok || g["ScannedCount"] != lim {
		return fmt.Sprintf(" extra LastEvaluatedKey %s on a page not stopped by Limit", jsonString(lek))
	}
	req["ExclusiveStartKey"] = lek
	nb, _ := json.Marshal(req)
	next, err := callRead(ctx, e, c.Op, nb)
	if err != nil {
		return fmt.Sprintf(" extra LastEvaluatedKey %s: next page fails: %v", jsonString(lek), err)
	}
	n := asJSON(t, next).(map[string]any)
	if n["Count"] != float64(0) || n["ScannedCount"] != float64(0) || n["LastEvaluatedKey"] != nil {
		return fmt.Sprintf(" extra LastEvaluatedKey %s: next page not empty: %s", jsonString(lek), jsonString(n))
	}
	delete(g, "LastEvaluatedKey")
	return ""
}

func checkDrain(t *testing.T, ctx context.Context, e *engine.Engine, c readCase, b []byte) string {
	var req map[string]any
	if err := json.Unmarshal(b, &req); err != nil {
		t.Fatal(err)
	}
	var pages []map[string]any
	segments := 1
	if c.Cmp == "segdrain" {
		segments = int(req["TotalSegments"].(float64))
	}
	for seg := 0; seg < segments; seg++ {
		if c.Cmp == "segdrain" {
			req["Segment"] = seg
		}
		delete(req, "ExclusiveStartKey")
		for i := 0; ; i++ {
			nb, _ := json.Marshal(req)
			got, err := callRead(ctx, e, c.Op, nb)
			if err != nil {
				return fmt.Sprintf(" segment %d page %d: %v", seg, i, err)
			}
			g := asJSON(t, got).(map[string]any)
			pages = append(pages, g)
			lek, ok := g["LastEvaluatedKey"]
			if !ok || i > 300 {
				break
			}
			req["ExclusiveStartKey"] = lek
		}
	}
	want := make([]map[string]any, len(c.Pages))
	for i, p := range c.Pages {
		want[i] = expandJSON(t, p).(map[string]any)
	}
	if c.Cmp == "qdrain" {
		// The last page may be an extra empty one (see relaxLEK).
		if len(pages) == len(want)+1 {
			last := pages[len(pages)-1]
			if lim, ok := req["Limit"].(float64); !ok || pages[len(pages)-2]["ScannedCount"] != lim {
				return " extra page after a page not stopped by Limit"
			}
			if last["Count"] != float64(0) || last["ScannedCount"] != float64(0) {
				return fmt.Sprintf(" extra page not empty: %s", jsonString(last))
			}
			pages = pages[:len(want)]
			delete(pages[len(pages)-1], "LastEvaluatedKey")
		}
		if len(pages) != len(want) {
			return fmt.Sprintf(" %d pages, want %d\n got %s\nwant %s", len(pages), len(want), truncate(jsonString(pages), 1500), truncate(jsonString(want), 1500))
		}
		for i := range pages {
			if !reflect.DeepEqual(pages[i], want[i]) {
				return fmt.Sprintf(" page %d:\n got %s\nwant %s", i, truncate(jsonString(pages[i]), 1500), truncate(jsonString(want[i]), 1500))
			}
		}
		return ""
	}
	sum := func(ps []map[string]any) (items []any, count, scanned float64) {
		items = []any{}
		for _, p := range ps {
			if it, ok := p["Items"].([]any); ok {
				items = append(items, it...)
			}
			count += p["Count"].(float64)
			scanned += p["ScannedCount"].(float64)
		}
		sortItems(items)
		return
	}
	gi, gc, gs := sum(pages)
	wi, wc, ws := sum(want)
	if gc != wc || gs != ws || !reflect.DeepEqual(gi, wi) {
		return fmt.Sprintf(" drained Count %v ScannedCount %v, want %v %v\n got %s\nwant %s", gc, gs, wc, ws, truncate(jsonString(gi), 1500), truncate(jsonString(wi), 1500))
	}
	return ""
}

func sortItems(v any) {
	l, ok := v.([]any)
	if !ok {
		return
	}
	sort.Slice(l, func(i, j int) bool { return jsonString(l[i]) < jsonString(l[j]) })
}

func sortCapacity(m map[string]any) {
	if l, ok := m["ConsumedCapacity"].([]any); ok {
		sortItems(l)
	}
}

func jsonString(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
