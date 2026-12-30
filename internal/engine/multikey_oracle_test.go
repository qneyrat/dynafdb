package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/servicetest"
)

// TestMultiKeyOracle replays testdata/oracle_mgsi.json
// (gen_mgsi_oracle.py): GSIs with multi-attribute keys, recorded on
// DynamoDB Local. A case with "diff" is a known difference and must only be
// answered without a server error.
func TestMultiKeyOracle(t *testing.T) {
	ctx := context.Background()
	e, cat := newEngine(t)
	e.AddHook(index.Hook{})
	raw, err := os.ReadFile("testdata/oracle_mgsi.json")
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
	service := servicetest.Load(t, "oracle_mgsi")
	failures, diffs := 0, 0
	for _, c := range o.Cases {
		b := body(t, c.Request)
		label := fmt.Sprintf("#%d %s %s %s", c.N, c.Op, c.Note, truncate(string(b), 300))
		if c.Diff != "" {
			diffs++
			got, err := callRead(ctx, e, c.Op, b)
			if err != nil && !protocol.IsError(err, "ValidationException") {
				t.Errorf("%s: %v", label, err)
			}
			t.Logf("known difference (%s) %s: Local %d %s, dynafdb %v %v", c.Diff, label, c.Status, c.Message, jsonString(got), err)
			continue
		}
		if msg := checkReadCase(t, ctx, e, service, c, b); msg != "" {
			failures++
			if failures <= 60 {
				t.Errorf("%s:\n%s", label, msg)
			}
		}
	}
	if failures > 0 {
		t.Errorf("%d of %d cases differ", failures, len(o.Cases))
	}
	t.Logf("%d cases, %d known differences", len(o.Cases), diffs)
}
