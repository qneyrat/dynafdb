package index_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/servicetest"
	"github.com/qneyrat/dynafdb/internal/types"
)

type oracleCase struct {
	Table   string          `json:"table"`
	Name    string          `json:"name"`
	Op      string          `json:"op"`
	Request json.RawMessage `json:"request"`
	Status  int             `json:"status"`
	Type    string          `json:"type"`
	Message string          `json:"message"`
}

type oracle struct {
	Tables   map[string]json.RawMessage `json:"tables"`
	Validate []oracleCase               `json:"validate"`
	Reads    []oracleCase               `json:"reads"`
	Writes   []struct {
		Op       string          `json:"op"`
		Request  json.RawMessage `json:"request"`
		Consumed json.RawMessage `json:"consumed"`
	} `json:"writes"`
	Scans []struct {
		Index string            `json:"index"`
		Items []json.RawMessage `json:"items"`
	} `json:"scans"`
}

func loadOracle(t *testing.T) *oracle {
	t.Helper()
	b, err := os.ReadFile("testdata/oracle.json")
	if err != nil {
		t.Fatal(err)
	}
	var o oracle
	if err := json.Unmarshal(b, &o); err != nil {
		t.Fatal(err)
	}
	return &o
}

// localAccepts lists the updates DynamoDB Local stores although they give
// an LSI sort key a value of the wrong type or over 1024 bytes; we reject
// them with the PutItem messages (doc.go).
var localAccepts = map[string]string{
	"ixv1/l 1025":           types.MsgIndexKeyTooLarge,
	"ixv2/l2 big, l1 wrong": types.IndexKeyTypeError("l1", types.KindS, types.KindN, "lone").Message,
}

func errInfo(err error) (string, string) {
	var pe *protocol.Error
	if errors.As(err, &pe) {
		return pe.Name(), pe.Message
	}
	return "?", err.Error()
}

// TestOracleValidate replays the index key checks of PutItem and
// UpdateItem recorded on DynamoDB Local.
func TestOracleValidate(t *testing.T) {
	ctx := context.Background()
	o := loadOracle(t)
	e := newEnv(t)
	for _, name := range []string{"ixv1", "ixv2", "ixv3"} {
		e.createTable(t, o.Tables[name])
	}
	service := servicetest.Load(t, "validate")
	for _, c := range o.Validate {
		_, err := e.call(ctx, c.Op, c.Request)
		label := c.Table + "/" + c.Name
		if msg, ok := localAccepts[label]; ok && c.Op == "UpdateItem" {
			if _, got := errInfo(err); err == nil || got != msg {
				t.Errorf("%s %s: got %v, want our rejection %q", c.Op, label, err, msg)
			}
			continue
		}
		var local, ours servicetest.Answer
		if c.Status != 200 {
			local = servicetest.Answer{Type: c.Type, Message: c.Message}
		}
		if err != nil {
			ours.Type, ours.Message = errInfo(err)
		}
		if diff, _ := service.Check(c.Op+" "+label, local, ours); diff != "" {
			t.Errorf("%s %s:\n%s", c.Op, label, diff)
		}
		if err == nil {
			// Leave the next case an empty key, as the generator did.
			body, _ := json.Marshal(map[string]any{"TableName": c.Table, "Key": map[string]any{"pk": map[string]string{"S": "k"}, "sk": map[string]string{"S": "s"}}})
			if _, err := e.call(ctx, "DeleteItem", body); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestOracleReads replays the validation of Query and Scan on indexes
// recorded on DynamoDB Local, through the engine (which serves index reads:
// package engine, query.go and scan.go).
func TestOracleReads(t *testing.T) {
	o := loadOracle(t)
	e := newEnv(t)
	e.createTable(t, o.Tables["ixr"])
	for _, c := range o.Reads {
		_, err := e.call(context.Background(), c.Op, c.Request)
		if c.Status == 200 {
			if err != nil {
				t.Errorf("%s %s: got %v, DynamoDB Local accepts", c.Op, c.Name, err)
			}
		} else if code, msg := errInfo(err); err == nil || code != c.Type || msg != c.Message {
			t.Errorf("%s %s:\n got  %v\n want %s: %s", c.Op, c.Name, err, c.Type, c.Message)
		}
	}
}

// TestOracleWrites replays a random sequence of writes recorded on
// DynamoDB Local: the ConsumedCapacity (table and per index) of each write,
// then the content of every index (a Scan of each, projections included),
// and the raw entries against a full table scan.
//
// DynamoDB Local charges a GSI with a sort key for items that carry the
// index sort key but not its partition key (no entry, the item is not in
// the index): localUnits models that, and the test checks that every
// difference with our charges is one of those and that the model gives
// Local's figure.
func TestOracleWrites(t *testing.T) {
	ctx := context.Background()
	o := loadOracle(t)
	e := newEnv(t)
	e.createTable(t, o.Tables["ixw"])
	tb := e.table(t, "ixw")
	quirks := 0
	for i, w := range o.Writes {
		key := writeKey(t, w.Op, w.Request)
		old := readItem(t, e.db, tb, key)
		out, err := e.call(ctx, w.Op, w.Request)
		if err != nil {
			t.Fatalf("#%d %s %s: %v", i, w.Op, w.Request, err)
		}
		cur := readItem(t, e.db, tb, key)
		got := consumedUnits(t, mustJSON(t, out))
		want := consumedUnits(t, w.Consumed)
		sum := 0.0
		for name, u := range got {
			if name != "total" {
				sum += u
			}
		}
		if sum != got["total"] {
			t.Errorf("#%d: CapacityUnits %v, table and indexes %v", i, got["total"], sum)
		}
		for name := range union(got, want) {
			if got[name] == want[name] || name == "total" {
				continue
			}
			ix := tb.Index(name)
			if ix == nil || !ix.Global || !ix.KeySchema.HasSortKey() || (!partial(ix, old) && !partial(ix, cur)) {
				t.Errorf("#%d %s %s: %s got %v, DynamoDB Local %v", i, w.Op, w.Request, name, got[name], want[name])
				continue
			}
			if m := localUnits(tb, ix, old, cur); m != want[name] {
				t.Errorf("#%d %s: %s: DynamoDB Local %v, its model %v", i, w.Op, name, want[name], m)
			}
			quirks++
		}
	}
	t.Logf("%d index charges differ from DynamoDB Local on partial index keys", quirks)
	checkIndexes(t, e.db, tb)
	for _, s := range o.Scans {
		ix := tb.Index(s.Index)
		if ix == nil {
			t.Fatalf("no index %s", s.Index)
		}
		got := scanIndex(t, e, tb, ix)
		var want []types.Item
		for _, raw := range s.Items {
			it, err := types.ParseItem(raw)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, it)
		}
		if !sameItems(got, want) {
			t.Errorf("index %s: %d entries, DynamoDB Local %d, or different projections", s.Index, len(got), len(want))
		}
	}
}

// scanIndex reads every entry of ix with Scan (IndexName), page by page:
// the projected entries.
func scanIndex(t *testing.T, e *env, tb *catalog.Table, ix *catalog.Index) []types.Item {
	t.Helper()
	var out []types.Item
	req := map[string]any{"TableName": tb.Name, "IndexName": ix.Name}
	for {
		res, err := e.call(context.Background(), "Scan", mustJSON(t, req))
		if err != nil {
			t.Fatal(err)
		}
		page := res.(*api.ScanOutput)
		out = append(out, page.Items...)
		if page.LastEvaluatedKey == nil {
			return out
		}
		req["ExclusiveStartKey"] = page.LastEvaluatedKey
	}
}

// sameItems compares two lists of items regardless of order.
func sameItems(got, want []types.Item) bool {
	if len(got) != len(want) {
		return false
	}
	used := make([]bool, len(got))
	for _, w := range want {
		found := false
		for i, g := range got {
			if !used[i] && types.EqualItems(g, w) {
				used[i], found = true, true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func writeKey(t *testing.T, op string, body []byte) types.Item {
	var in struct {
		Item, Key types.Item
	}
	decode(t, body, &in)
	if op == "PutItem" {
		return types.KeyOf(in.Item, types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindS})
	}
	return in.Key
}

func readItem(t *testing.T, db *fdbx.DB, tb *catalog.Table, key types.Item) types.Item {
	t.Helper()
	s, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) (engine.Stored, error) {
		return engine.ReadItem(tr, tb, key)
	})
	if err != nil {
		t.Fatal(err)
	}
	return s.Item
}

// consumedUnits returns "table" and per index units of a response.
func consumedUnits(t *testing.T, body []byte) map[string]float64 {
	t.Helper()
	var r struct {
		ConsumedCapacity *api.ConsumedCapacity
	}
	if err := json.Unmarshal(body, &r); err != nil {
		t.Fatal(err)
	}
	c := r.ConsumedCapacity
	if c == nil {
		if err := json.Unmarshal(body, &c); err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]float64{"table": float64(*c.Table.CapacityUnits), "total": float64(*c.CapacityUnits)}
	for k, v := range c.GlobalSecondaryIndexes {
		out[k] = float64(*v.CapacityUnits)
	}
	for k, v := range c.LocalSecondaryIndexes {
		out[k] = float64(*v.CapacityUnits)
	}
	return out
}

func union(a, b map[string]float64) map[string]bool {
	out := map[string]bool{}
	for k := range a {
		out[k] = true
	}
	for k := range b {
		out[k] = true
	}
	return out
}

// partial reports whether item has exactly one of the two key attributes
// of ix.
func partial(ix *catalog.Index, item types.Item) bool {
	if item == nil {
		return false
	}
	_, h := item[ix.KeySchema.PartitionKey]
	_, s := item[ix.KeySchema.SortKey]
	return h != s
}

// localUnits is DynamoDB Local's charge on a GSI with a sort key: an item
// counts as indexed as soon as it has the index sort key.
func localUnits(tb *catalog.Table, ix *catalog.Index, old, cur types.Item) float64 {
	in := func(it types.Item) bool {
		if it == nil {
			return false
		}
		_, ok := it[ix.KeySchema.SortKey]
		return ok
	}
	if !in(old) && !in(cur) {
		return 0
	}
	var oe, ne types.Item
	if in(old) {
		oe = index.Project(tb, ix, old)
	}
	if in(cur) {
		ne = index.Project(tb, ix, cur)
	}
	same := oe != nil && ne != nil && types.Equal(oe[ix.KeySchema.SortKey], ne[ix.KeySchema.SortKey])
	if oh, ok := oe[ix.KeySchema.PartitionKey]; same {
		nh, ok2 := ne[ix.KeySchema.PartitionKey]
		same = ok == ok2 && (!ok || types.Equal(oh, nh))
	}
	if same && types.EqualItems(oe, ne) {
		return 0
	}
	return capacity.IndexWriteUnits(types.ItemSize(oe)*b2i(oe != nil), types.ItemSize(ne)*b2i(ne != nil), same)
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
