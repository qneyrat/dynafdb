package ttl

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

type oracleCase struct {
	N        int             `json:"n"`
	Op       string          `json:"op"`
	Request  json.RawMessage `json:"request"`
	Status   int             `json:"status"`
	Type     string          `json:"type"`
	Message  string          `json:"message"`
	Response json.RawMessage `json:"response"`
}

// TestOracleTTL replays testdata/oracle_ttl.json (gen_oracle.py, DynamoDB
// Local) in order: validation order and messages, statuses, responses.
func TestOracleTTL(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, Config{})
	e.createTable(t, "probe_ttl", false)
	b, err := os.ReadFile("testdata/oracle_ttl.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []oracleCase
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		var got any
		switch c.Op {
		case "UpdateTimeToLive":
			var in api.UpdateTimeToLiveInput
			if err = protocol.Unmarshal(c.Request, &in); err == nil {
				got, err = e.svc.UpdateTimeToLive(ctx, &in)
			}
		case "DescribeTimeToLive":
			var in api.DescribeTimeToLiveInput
			if err = protocol.Unmarshal(c.Request, &in); err == nil {
				got, err = e.svc.DescribeTimeToLive(ctx, &in)
			}
		default:
			t.Fatalf("op %s", c.Op)
		}
		label := c.Op + " " + string(c.Request)
		if len(label) > 160 {
			label = label[:160] + "..."
		}
		if c.Status != 200 {
			pe, ok := protocol.AsError(err)
			if !ok || pe.Name() != c.Type || pe.Message != c.Message {
				t.Errorf("#%d %s:\n got %v\nwant %s %q", c.N, label, err, c.Type, c.Message)
			}
			continue
		}
		if err != nil {
			t.Errorf("#%d %s: %v", c.N, label, err)
			continue
		}
		gb, _ := json.Marshal(got)
		var g, w any
		_ = json.Unmarshal(gb, &g)
		_ = json.Unmarshal(c.Response, &w)
		if !reflect.DeepEqual(g, w) {
			t.Errorf("#%d %s:\n got %s\nwant %s", c.N, label, gb, c.Response)
		}
	}
}
