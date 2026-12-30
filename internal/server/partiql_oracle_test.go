package server_test

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"testing"

	"github.com/qneyrat/dynafdb/internal/server"
)

// TestPartiQLOracle replays internal/partiql/testdata/oracle.json (DynamoDB
// Local's answers, recorded by gen_oracle.py) in order against a server. A
// case with "ours" is compared with that response instead: where we answer
// as the real service (ExtendDB suite's measurements), not as Local.
func TestPartiQLOracle(t *testing.T) {
	replayPartiQLOracle(t, newEnv(t, server.AuthNone).url)
}

// replayPartiQLOracle replays the goldens against the server at url.
func replayPartiQLOracle(t *testing.T, url string) {
	t.Helper()
	raw, err := os.ReadFile("../partiql/testdata/oracle.json")
	if err != nil {
		t.Fatal(err)
	}
	var o struct {
		Setup []struct {
			Op   string          `json:"op"`
			Body json.RawMessage `json:"body"`
		} `json:"setup"`
		Cases []struct {
			Op       string          `json:"op"`
			Body     json.RawMessage `json:"body"`
			Cmp      string          `json:"cmp"`
			Quirk    *string         `json:"quirk"`
			Status   int             `json:"status"`
			Response map[string]any  `json:"response"`
			Ours     map[string]any  `json:"ours"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &o); err != nil {
		t.Fatal(err)
	}
	for _, s := range o.Setup {
		if st, out := post(t, url, s.Op, s.Body); st != 200 {
			t.Fatalf("%s: %d %v", s.Op, st, out)
		}
	}
	compared := 0
	for i, c := range o.Cases {
		st, out := post(t, url, c.Op, c.Body)
		if c.Quirk != nil {
			continue
		}
		compared++
		delete(out, "NextToken")
		delete(out, "ConsumedCapacity")
		expected, status := c.Response, c.Status
		if c.Ours != nil {
			// An answer of the service may be an error where Local's is
			// not, or the other way round.
			expected, status = c.Ours, 200
			if _, refused := c.Ours["__type"]; refused {
				status = 400
			}
		}
		got, want := normalize(out), normalize(expected)
		name := fmt.Sprintf("case %d %s %s", i, c.Op, c.Body)
		if st != status {
			t.Errorf("%s: status %d, want %d (%v, want %v)", name, st, status, got, want)
			continue
		}
		switch c.Cmp {
		case "error":
			if got["__type"] != want["__type"] || got["message"] != want["message"] {
				t.Errorf("%s:\n got %v\nwant %v", name, got, want)
			}
		case "items":
			if !reflect.DeepEqual(sortedItems(got["Items"]), sortedItems(want["Items"])) {
				t.Errorf("%s:\n got %v\nwant %v", name, got, want)
			}
		default:
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s:\n got %v\nwant %v", name, got, want)
			}
		}
	}
	if compared < 150 {
		t.Fatalf("only %d cases compared", compared)
	}
}

func sortedItems(v any) []string {
	l, _ := v.([]any)
	out := make([]string, len(l))
	for i, it := range l {
		b, _ := json.Marshal(it)
		out[i] = string(b)
	}
	sort.Strings(out)
	return out
}
