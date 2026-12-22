package mrec_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/globaltables"
)

// dumpAs sends a signed mrec-dump of table to region to, as region from.
func dumpAs(t *testing.T, g *group, from, to, table string, audit bool) (int, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"table": table, "audit": audit})
	hr, _ := http.NewRequest(http.MethodPost, g.regions[to].url+globaltables.PathPrefix+"mrec-dump", bytes.NewReader(body))
	hr.Header.Set("Content-Type", "application/json")
	if err := globaltables.SignHeaders(hr.Header, secret, from, to, "mrec-dump", body, time.Now()); err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// TestDumpCallerReplica: mrec-dump serves a peer only the global tables
// replicated to it: not a regional table, not a global table of which the
// caller is no replica, not a missing table.
func TestDumpCallerReplica(t *testing.T) {
	g := newGroup(t, opts{}, regionNames...)
	a, b, c := regionNames[0], regionNames[1], regionNames[2]
	g.createTable(a, "solo", nil)
	g.ok(a, "PutItem", map[string]any{"TableName": "solo", "Item": map[string]any{"pk": s("secret-item")}})
	g.createTable(a, "pair", nil)
	g.addReplicas(a, "pair", b)
	g.ok(a, "PutItem", map[string]any{"TableName": "pair", "Item": map[string]any{"pk": s("shared")}})

	for _, audit := range []bool{false, true} {
		// A replica of the group: served.
		st, raw := dumpAs(t, g, b, a, "pair", audit)
		if st != http.StatusOK || !strings.Contains(raw, `"entries":[`) {
			t.Fatalf("audit=%v: dump of pair for %s: %d %s", audit, b, st, raw)
		}
		for _, x := range []struct{ from, table, what string }{
			{b, "solo", "regional table"},
			{c, "solo", "regional table"},
			{c, "pair", "global table without the caller"},
			{b, "nothing", "missing table"},
		} {
			st, raw := dumpAs(t, g, x.from, a, x.table, audit)
			if st != http.StatusConflict || !strings.Contains(raw, "NotMember") {
				t.Fatalf("audit=%v: dump of %s (%s) for %s: %d %s, want 409 NotMember", audit, x.table, x.what, x.from, st, raw)
			}
		}
	}
}
