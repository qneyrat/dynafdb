package globaltables_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// peerMsg is one signed inter-region request (globaltables.SignHeaders),
// kept to be sent again byte for byte.
type peerMsg struct {
	op   string
	h    http.Header
	body []byte
}

func signed(t *testing.T, op, caller, target string, body any) peerMsg {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	if err := globaltables.SignHeaders(h, secret, caller, target, op, b, time.Now()); err != nil {
		t.Fatal(err)
	}
	return peerMsg{op: op, h: h, body: b}
}

// send posts m to baseURL, at the path of op (m.op by default).
func (m peerMsg) send(t *testing.T, baseURL string, op ...string) (int, string) {
	t.Helper()
	o := m.op
	if len(op) > 0 {
		o = op[0]
	}
	hr, _ := http.NewRequest(http.MethodPost, baseURL+globaltables.PathPrefix+o, bytes.NewReader(m.body))
	hr.Header.Set("Content-Type", "application/json")
	for k, v := range m.h {
		hr.Header[k] = v
	}
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func want(t *testing.T, what string, st int, raw string, status int, sub string) {
	t.Helper()
	if st != status || !strings.Contains(raw, sub) {
		t.Fatalf("%s: got %d %s, want %d containing %q", what, st, raw, status, sub)
	}
}

// TestPeerRequestBinding: a signed request is accepted once, by its
// destination region, at its path, with the v2 signature; extension
// operations (mrec-dump, ...) are bound the same way; a second pod of the
// region (another Service on the same cell) refuses what the first ran.
func TestPeerRequestBinding(t *testing.T) {
	g := newGroup(t, false, east, west, eu)
	uw, ueu := g.regions[west].url, g.regions[eu].url
	describeX := map[string]string{"table": "x"}

	t.Run("once", func(t *testing.T) {
		m := signed(t, "describe", east, west, describeX)
		st, raw := m.send(t, uw)
		want(t, "first", st, raw, http.StatusOK, "")
		st, raw = m.send(t, uw)
		want(t, "replay", st, raw, http.StatusForbidden, "replayed")
	})
	t.Run("destination", func(t *testing.T) {
		m := signed(t, "describe", east, west, describeX)
		st, raw := m.send(t, ueu)
		want(t, "for us-west-2, sent to eu-west-1", st, raw, http.StatusForbidden, "request addressed to region")
		// The same headers with the target rewritten: the MAC covers it.
		m.h.Set("X-Dynafdb-To", eu)
		st, raw = m.send(t, ueu)
		want(t, "target rewritten", st, raw, http.StatusForbidden, "bad signature")
	})
	t.Run("path", func(t *testing.T) {
		m := signed(t, "describe", east, west, describeX)
		st, raw := m.send(t, uw, "refresh")
		want(t, "describe signature on refresh", st, raw, http.StatusForbidden, "bad signature")
	})
	t.Run("v1", func(t *testing.T) {
		body := []byte(`{"table":"x"}`)
		date := strconv.FormatInt(time.Now().Unix(), 10)
		h := sha256.Sum256(body)
		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte("dynafdb-region-v1\n" + "describe" + "\n" + east + "\n" + date + "\n" + hex.EncodeToString(h[:])))
		m := peerMsg{op: "describe", body: body, h: http.Header{}}
		m.h.Set("X-Dynafdb-Region", east)
		m.h.Set("X-Dynafdb-Date", date)
		m.h.Set("X-Dynafdb-Signature", hex.EncodeToString(mac.Sum(nil)))
		st, raw := m.send(t, uw)
		want(t, "v1 signature", st, raw, http.StatusForbidden, "older inter-region API")
	})
	t.Run("extension", func(t *testing.T) {
		var mu sync.Mutex
		calls := map[string]int{}
		for _, r := range []string{west, eu} {
			r := r
			if err := g.regions[r].svc.HandleInternal("review-echo", func(ctx context.Context, caller string, body []byte) (any, error) {
				mu.Lock()
				defer mu.Unlock()
				calls[r]++
				return map[string]string{"caller": caller}, nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		m := signed(t, "review-echo", east, west, describeX)
		st, raw := m.send(t, ueu)
		want(t, "extension op replayed to eu-west-1", st, raw, http.StatusForbidden, "request addressed to region")
		st, raw = m.send(t, uw)
		want(t, "extension op to us-west-2", st, raw, http.StatusOK, east)
		st, raw = m.send(t, uw)
		want(t, "extension op replayed", st, raw, http.StatusForbidden, "replayed")
		mu.Lock()
		defer mu.Unlock()
		if calls[west] != 1 || calls[eu] != 0 {
			t.Fatalf("handler calls %v, want us-west-2 once", calls)
		}
	})
	t.Run("second-pod", func(t *testing.T) {
		r := g.regions[west]
		ctx := context.Background()
		cat, err := catalog.New(ctx, r.cat.DB(), catalog.Config{Region: west, Account: account})
		if err != nil {
			t.Fatal(err)
		}
		q, err := jobs.NewQueue(ctx, r.cat.DB())
		if err != nil {
			t.Fatal(err)
		}
		cat.Jobs = q
		cfg := r.svc.Config()
		svc2, err := globaltables.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc2.Attach(globaltables.Regional, cat, jobs.NewRegistry()); err != nil {
			t.Fatal(err)
		}
		pod2 := httptest.NewServer(http.HandlerFunc(svc2.ServeInternal))
		t.Cleanup(pod2.Close)
		m := signed(t, "describe", east, west, describeX)
		st, raw := m.send(t, uw)
		want(t, "pod 1", st, raw, http.StatusOK, "")
		st, raw = m.send(t, pod2.URL)
		want(t, "same request on pod 2", st, raw, http.StatusForbidden, "replayed")
	})
}

// replicated3 builds east, west, eu with the MREC table "rpl" in the
// three; it returns the group and the ID of us-west-2's replica table.
func replicated3(t *testing.T) (*group, string, string) {
	t.Helper()
	g := newGroup(t, false, east, west, eu)
	ue := g.regions[east].url
	createTable(t, ue, "rpl", nil)
	for _, r := range []string{west, eu} {
		ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Create":{"RegionName":"`+r+`"}}]}`))
		eventually(t, "replica "+r+" ACTIVE", func() bool {
			d := describe(t, ue, "rpl")
			return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[r] == "ACTIVE"
		})
	}
	eventually(t, "every region sees 3 replicas", func() bool {
		return len(replicaStatuses(describe(t, g.regions[eu].url, "rpl"))) == 3 && len(replicaStatuses(describe(t, g.regions[west].url, "rpl"))) == 3
	})
	gr, id := westTable(t, g)
	return g, gr, id
}

// westTable reads the group and table ID of us-west-2's "rpl".
func westTable(t *testing.T, g *group) (string, string) {
	t.Helper()
	st, raw := signed(t, "describe", east, west, map[string]string{"table": "rpl"}).send(t, g.regions[west].url)
	var d struct {
		ID    string `json:"id"`
		State struct {
			Group    string `json:"group"`
			Replicas []struct {
				Region  string `json:"region"`
				TableID string `json:"tableId"`
			} `json:"replicas"`
		} `json:"state"`
	}
	if st != http.StatusOK || json.Unmarshal([]byte(raw), &d) != nil || d.ID == "" || d.State.Group == "" {
		t.Fatalf("describe us-west-2: %d %s", st, raw)
	}
	return d.State.Group, d.ID
}

// TestPeerStaleIncarnation: requests freshly signed (so not stopped by the
// nonce record) but naming us-west-2's replica table of before a removal
// and re-creation change nothing on the new one.
func TestPeerStaleIncarnation(t *testing.T) {
	g, group, oldID := replicated3(t)
	ue, uw := g.regions[east].url, g.regions[west].url

	// The group records each replica's table (Replica.TableID).
	{
		st, raw := signed(t, "describe", west, east, map[string]string{"table": "rpl"}).send(t, ue)
		if st != http.StatusOK || !strings.Contains(raw, `"tableId":"`+oldID+`"`) {
			t.Fatalf("us-east-1 state does not name us-west-2's table %s: %d %s", oldID, st, raw)
		}
	}

	ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "us-west-2 removed", func() bool { _, in := replicaStatuses(describe(t, ue, "rpl"))[west]; return !in })
	ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "us-west-2 ACTIVE again", func() bool {
		d := describe(t, ue, "rpl")
		return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[west] == "ACTIVE"
	})
	eventually(t, "us-west-2 sees 3 replicas", func() bool { return len(replicaStatuses(describe(t, uw, "rpl"))) == 3 })
	if _, newID := westTable(t, g); newID == oldID {
		t.Fatalf("setup: same table %s after re-creation", newID)
	}
	ok(t, g.call(west, "PutItem", `{"TableName":"rpl","Item":{"pk":{"S":"after"}}}`))

	alive := func(what string) {
		t.Helper()
		if r := g.call(west, "DescribeTable", `{"TableName":"rpl"}`); r.Status != http.StatusOK || len(replicaStatuses(r.Body["Table"].(map[string]any))) != 3 {
			t.Fatalf("%s changed the new us-west-2 replica: %d %s", what, r.Status, r.Raw)
		}
		if _, in := replicaStatuses(describe(t, ue, "rpl"))[west]; !in {
			t.Fatalf("%s removed us-west-2 from us-east-1's view", what)
		}
	}

	st, raw := signed(t, "delete-replica", east, west, map[string]string{"table": "rpl", "group": group, "id": oldID}).send(t, uw)
	want(t, "delete-replica of the old table", st, raw, http.StatusConflict, "NotMember")
	alive("delete-replica of the old table")

	st, raw = signed(t, "delete-replica", east, west, map[string]string{"table": "rpl", "group": group}).send(t, uw)
	want(t, "delete-replica without id", st, raw, http.StatusBadRequest, "missing table id")
	alive("delete-replica without id")

	// A state without us-west-2 (it would make the table regional).
	regional := map[string]any{"table": "rpl", "group": group, "id": oldID, "state": map[string]any{
		"group": group, "version": "2019.11.21", "mode": "EVENTUAL",
		"replicas": []any{map[string]any{"region": east, "status": "ACTIVE"}, map[string]any{"region": eu, "status": "ACTIVE"}}}}
	st, raw = signed(t, "put-state", east, west, regional).send(t, uw)
	want(t, "put-state for the old table", st, raw, http.StatusConflict, "NotMember")
	alive("put-state for the old table")

	// us-west-2 leaving with its old table: us-east-1 keeps the new one.
	st, raw = signed(t, "remove-region", west, east, map[string]string{"table": "rpl", "group": group, "region": west, "regionId": oldID}).send(t, ue)
	want(t, "remove-region of the old table", st, raw, http.StatusOK, "")
	alive("remove-region of the old table")
}

// TestPeerStateWithoutTableIDs: a state saved before Replica.TableID
// existed (no ID anywhere): the delete-replica finds the table by a
// describe and drops it, the put-states (unbound) still land.
func TestPeerStateWithoutTableIDs(t *testing.T) {
	g, _, _ := replicated3(t)
	ue := g.regions[east].url
	if _, err := g.regions[east].cat.Mutate(context.Background(), "rpl", func(tr fdb.Transaction, x *catalog.Table) error {
		st := globaltables.Get(x)
		for i := range st.Replicas {
			st.Replicas[i].TableID = ""
		}
		return globaltables.Put(x, st)
	}); err != nil {
		t.Fatal(err)
	}
	if st, raw := signed(t, "describe", west, east, map[string]string{"table": "rpl"}).send(t, ue); st != http.StatusOK || strings.Contains(raw, "tableId") {
		t.Fatalf("setup: IDs left in us-east-1's state: %d %s", st, raw)
	}
	ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "us-west-2's table dropped", func() bool {
		r := g.call(west, "DescribeTable", `{"TableName":"rpl"}`)
		return r.Status == http.StatusBadRequest && r.errType() == "ResourceNotFoundException"
	})
	eventually(t, "eu-west-1 told (put-state)", func() bool {
		rs := replicaStatuses(describe(t, g.regions[eu].url, "rpl"))
		_, in := rs[west]
		return len(rs) == 2 && !in
	})
}

// staleRecord makes in's state record bogus as region's replica table (a
// push that recorded its re-creation missed in).
func staleRecord(t *testing.T, g *group, in, region string) {
	t.Helper()
	if _, err := g.regions[in].cat.Mutate(context.Background(), "rpl", func(tr fdb.Transaction, x *catalog.Table) error {
		st := globaltables.Get(x)
		for i := range st.Replicas {
			if st.Replicas[i].Region == region {
				st.Replicas[i].TableID = "0123456789abcdef0123456789abcdef"
			}
		}
		return globaltables.Put(x, st)
	}); err != nil {
		t.Fatal(err)
	}
}

// recordOf reads the table that region's state records for replica r.
func recordOf(t *testing.T, g *group, region, r string) string {
	t.Helper()
	x, err := g.regions[region].cat.Mutate(context.Background(), "rpl", func(tr fdb.Transaction, x *catalog.Table) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return globaltables.Get(x).Replica(r).TableID
}

// TestPeerStaleRecord: a region whose state records an old table for
// us-west-2's replica (it missed the push of a re-creation) still updates,
// deletes and leaves that replica: the region's NotMember is checked by a
// describe and the request sent again for the current table.
func TestPeerStaleRecord(t *testing.T) {
	t.Run("update", func(t *testing.T) {
		g, _, westID := replicated3(t)
		ue := g.regions[east].url
		staleRecord(t, g, east, west)
		ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Update":{"RegionName":"us-west-2","TableClassOverride":"STANDARD_INFREQUENT_ACCESS"}}]}`))
		eventually(t, "update settled", func() bool {
			d := describe(t, ue, "rpl")
			return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[west] == "ACTIVE"
		})
		if got := recordOf(t, g, east, west); got != westID {
			t.Fatalf("us-east-1 records %s for us-west-2, want %s", got, westID)
		}
	})
	t.Run("update-gone", func(t *testing.T) {
		// us-west-2's table left the group without telling us-east-1:
		// the update cannot reach it and ends instead of retrying forever.
		g, _, _ := replicated3(t)
		ue := g.regions[east].url
		if _, err := g.regions[west].cat.Mutate(context.Background(), "rpl", func(tr fdb.Transaction, x *catalog.Table) error {
			return globaltables.Put(x, nil)
		}); err != nil {
			t.Fatal(err)
		}
		ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Update":{"RegionName":"us-west-2","TableClassOverride":"STANDARD_INFREQUENT_ACCESS"}}]}`))
		eventually(t, "update ended", func() bool { return describe(t, ue, "rpl")["TableStatus"] == "ACTIVE" })
	})
	t.Run("delete", func(t *testing.T) {
		g, _, _ := replicated3(t)
		ue := g.regions[east].url
		staleRecord(t, g, east, west)
		ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
		eventually(t, "us-west-2's table dropped", func() bool {
			r := g.call(west, "DescribeTable", `{"TableName":"rpl"}`)
			return r.Status == http.StatusBadRequest && r.errType() == "ResourceNotFoundException"
		})
		eventually(t, "us-east-1 settled", func() bool {
			d := describe(t, ue, "rpl")
			_, in := replicaStatuses(d)[west]
			return d["TableStatus"] == "ACTIVE" && !in
		})
	})
	t.Run("drop", func(t *testing.T) {
		// eu-west-1 records an old table for us-west-2, whose current
		// replica is then dropped (DeleteTable: it leaves the group):
		// us-west-2 has no table of the group left, eu-west-1 forgets it.
		g, _, _ := replicated3(t)
		staleRecord(t, g, eu, west)
		ok(t, g.call(west, "DeleteTable", `{"TableName":"rpl"}`))
		eventually(t, "eu-west-1 forgets us-west-2", func() bool {
			_, in := replicaStatuses(describe(t, g.regions[eu].url, "rpl"))[west]
			return !in
		})
	})
	t.Run("leave", func(t *testing.T) {
		// eu-west-1 records an old table for us-west-2, which leaves with
		// its current one: eu-west-1 asks us-west-2 and forgets it.
		g, group, westID := replicated3(t)
		staleRecord(t, g, eu, west)
		st, raw := signed(t, "remove-region", west, eu, map[string]string{"table": "rpl", "group": group, "region": west, "regionId": westID}).send(t, g.regions[eu].url)
		want(t, "remove-region of the current table", st, raw, http.StatusOK, "")
		if _, in := replicaStatuses(describe(t, g.regions[eu].url, "rpl"))[west]; in {
			t.Fatal("eu-west-1 still lists us-west-2")
		}
	})
}
