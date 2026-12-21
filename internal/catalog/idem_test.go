package catalog_test

import (
	"context"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Every control plane change, replayed after commit_unknown_result (the
// first commit really happened) or after a timeout while committing
// (then in a fresh transaction), answers like the first attempt and is
// applied once: one descriptor version, an answer read from the marker.
func TestControlPlaneIdempotent(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	c, err := catalog.New(ctx, db, catalog.Config{Region: "ddblocal", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call(ctx, c, "CreateTable", []byte(`{"TableName":"idem","BillingMode":"PROVISIONED",
 "ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5},
 "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
 "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
 "GlobalSecondaryIndexes":[{"IndexName":"gi0","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"},
   "ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5}}]}`)); err != nil {
		t.Fatal(err)
	}
	f := &fdbx.Faults{}
	db.SetFaults(f)
	arn := c.TableARN("idem")
	steps := []struct {
		name, op, body string
		check          func(t *testing.T, out any)
	}{
		{"GSI throughput", "UpdateTable", `{"TableName":"idem","GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"gi0","ProvisionedThroughput":{"ReadCapacityUnits":7,"WriteCapacityUnits":8}}}]}`, nil},
		{"GSI delete", "UpdateTable", `{"TableName":"idem","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"gi0"}}]}`, nil},
		{"throughput", "UpdateTable", `{"TableName":"idem","ProvisionedThroughput":{"ReadCapacityUnits":6,"WriteCapacityUnits":6}}`, func(t *testing.T, out any) {
			if pt := out.(*api.UpdateTableOutput).TableDescription.ProvisionedThroughput; *pt.ReadCapacityUnits != 6 {
				t.Errorf("throughput %+v", pt)
			}
		}},
		{"billing", "UpdateTable", `{"TableName":"idem","BillingMode":"PAY_PER_REQUEST"}`, nil},
		{"stream on", "UpdateTable", `{"TableName":"idem","StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}}`, func(t *testing.T, out any) {
			if d := out.(*api.UpdateTableOutput).TableDescription; d.LatestStreamArn == nil {
				t.Errorf("no stream in %+v", d)
			}
		}},
		{"stream off", "UpdateTable", `{"TableName":"idem","StreamSpecification":{"StreamEnabled":false}}`, nil},
		{"deletion protection", "UpdateTable", `{"TableName":"idem","DeletionProtectionEnabled":true}`, nil},
		{"deletion protection off", "UpdateTable", `{"TableName":"idem","DeletionProtectionEnabled":false}`, nil},
		{"table class", "UpdateTable", `{"TableName":"idem","TableClass":"STANDARD_INFREQUENT_ACCESS"}`, nil},
		{"GSI create", "UpdateTable", `{"TableName":"idem","AttributeDefinitions":[{"AttributeName":"g","AttributeType":"S"}],
 "GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"gi1","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}}]}`, func(t *testing.T, out any) {
			d := out.(*api.UpdateTableOutput).TableDescription
			if len(d.GlobalSecondaryIndexes) != 1 || *d.GlobalSecondaryIndexes[0].IndexStatus != "CREATING" {
				t.Errorf("GSIs %+v", d.GlobalSecondaryIndexes)
			}
		}},
		{"tag", "TagResource", `{"ResourceArn":"` + arn + `","Tags":[{"Key":"k","Value":"v"}]}`, nil},
		{"untag", "UntagResource", `{"ResourceArn":"` + arn + `","TagKeys":["k"]}`, nil},
	}
	for i, st := range steps {
		for _, mode := range []string{"unknown", "timeout"} {
			if mode == "timeout" && (i%3 != 0 || st.name == "GSI create") {
				continue // a sample is enough: the loop is the same
			}
			before := version(t, c, "idem")
			hits := f.MarkerHits.Load()
			switch mode {
			case "unknown":
				f.UnknownNext(1)
			case "timeout":
				f.TimeoutAfterCommitNext(1)
			}
			out, err := callControl(ctx, c, st.op, st.body)
			if err != nil {
				t.Fatalf("%s (%s): %v", st.name, mode, err)
			}
			if f.MarkerHits.Load() != hits+1 {
				t.Errorf("%s (%s): answer not read from the marker", st.name, mode)
			}
			if v := version(t, c, "idem"); v != before+1 {
				t.Errorf("%s (%s): version %d -> %d", st.name, mode, before, v)
			}
			if st.check != nil {
				st.check(t, out)
			}
			if mode == "unknown" && i%3 == 0 {
				// Undo what can be undone, for the timeout variant.
				switch st.name {
				case "throughput":
					mustCall(t, c, "UpdateTable", `{"TableName":"idem","ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5}}`)
				case "stream on":
					mustCall(t, c, "UpdateTable", `{"TableName":"idem","StreamSpecification":{"StreamEnabled":false}}`)
				case "GSI throughput":
					mustCall(t, c, "UpdateTable", `{"TableName":"idem","GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"gi0","ProvisionedThroughput":{"ReadCapacityUnits":5,"WriteCapacityUnits":5}}}]}`)
				}
			}
		}
	}

	// Mutate (used by the streams split and other packages) is marked too.
	before := version(t, c, "idem")
	f.UnknownNext(1)
	calls := 0
	if _, err := c.Mutate(ctx, "idem", func(_ fdb.Transaction, tb *catalog.Table) error {
		calls++
		return tb.SetExt("test", calls)
	}); err != nil {
		t.Fatal(err)
	}
	tb, _ := c.Get(ctx, "idem")
	var n int
	if _, err := tb.GetExt("test", &n); err != nil || n != 1 || calls != 1 || tb.Version != before+1 {
		t.Fatalf("Mutate applied %d times (ext %d, version %d -> %d, %v)", calls, n, before, tb.Version, err)
	}
	// A table dropped and recreated meanwhile is not the one changed.
	if _, err := c.Mutate(ctx, "nope", func(fdb.Transaction, *catalog.Table) error { return nil }); !isNotFound(err) {
		t.Fatalf("Mutate of a missing table: %v", err)
	}
}

func version(t *testing.T, c *catalog.Catalog, name string) int64 {
	t.Helper()
	tb, err := c.Get(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return tb.Version
}

func isNotFound(err error) bool {
	pe, ok := protocol.AsError(err)
	return ok && pe.Name() == "ResourceNotFoundException"
}

func mustCall(t *testing.T, c *catalog.Catalog, op, body string) {
	t.Helper()
	if _, err := callControl(context.Background(), c, op, body); err != nil {
		t.Fatalf("%s %s: %v", op, body, err)
	}
}

func callControl(ctx context.Context, c *catalog.Catalog, op, body string) (any, error) {
	dec := func(v any) error { return protocol.Unmarshal([]byte(body), v) }
	switch op {
	case "TagResource":
		var in api.TagResourceInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.TagResource(ctx, &in)
	case "UntagResource":
		var in api.UntagResourceInput
		if err := dec(&in); err != nil {
			return nil, err
		}
		return c.UntagResource(ctx, &in)
	}
	return call(ctx, c, op, []byte(body))
}
