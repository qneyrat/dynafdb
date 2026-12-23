package globaltables_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/globaltables"
)

// signedReq is one inter-region request exactly as peerClient.callWithin
// builds it (peer.go: same headers, same MAC formula, v2: destination
// region and nonce signed too).
type signedReq struct {
	op, caller, target, date, nonce, sig string
	body                                 []byte
}

func reviewSign(op, caller, target string, body []byte) signedReq {
	date := strconv.FormatInt(time.Now().Unix(), 10)
	var n [16]byte
	_, _ = rand.Read(n[:])
	nonce := hex.EncodeToString(n[:])
	h := sha256.Sum256(body)
	m := hmac.New(sha256.New, secret)
	m.Write([]byte("dynafdb-region-v2\n" + op + "\n" + caller + "\n" + target + "\n" + date + "\n" + nonce + "\n" + hex.EncodeToString(h[:])))
	return signedReq{op: op, caller: caller, target: target, date: date, nonce: nonce, sig: hex.EncodeToString(m.Sum(nil)), body: body}
}

// send posts the recorded request, byte for byte, to baseURL.
func (s signedReq) send(t *testing.T, baseURL string) (int, string) {
	t.Helper()
	hr, _ := http.NewRequest(http.MethodPost, baseURL+globaltables.PathPrefix+s.op, bytes.NewReader(s.body))
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set("X-Dynafdb-Region", s.caller)
	hr.Header.Set("X-Dynafdb-To", s.target)
	hr.Header.Set("X-Dynafdb-Date", s.date)
	hr.Header.Set("X-Dynafdb-Nonce", s.nonce)
	hr.Header.Set("X-Dynafdb-Signature", s.sig)
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// threeReplicas builds east, west, eu with an MREC table "rpl" replicated in
// the three, and returns its group ID and the ID of us-west-2's replica
// table (read through a signed describe).
func threeReplicas(t *testing.T) (*group, string, string) {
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
	eventually(t, "eu sees 3 replicas", func() bool { return len(replicaStatuses(describe(t, g.regions[eu].url, "rpl"))) == 3 })
	body, _ := json.Marshal(map[string]string{"table": "rpl"})
	st, raw := reviewSign("describe", east, west, body).send(t, g.regions[west].url)
	if st != http.StatusOK {
		t.Fatalf("setup: describe %d %s", st, raw)
	}
	var d struct {
		ID    string `json:"id"`
		State struct {
			Group string `json:"group"`
		} `json:"state"`
	}
	if err := json.Unmarshal([]byte(raw), &d); err != nil || d.State.Group == "" || d.ID == "" {
		t.Fatalf("setup: no group or id in %s", raw)
	}
	return g, d.State.Group, d.ID
}

// TestReviewCrossRegionReplay: the MAC binds op, caller region, date and
// body, not the destination region. A delete-replica that us-east-1 sends
// to us-west-2 (stepDelete) is accepted, unchanged, by eu-west-1, which
// then drops its own replica table and its items.
func TestReviewCrossRegionReplay(t *testing.T) {
	g, group, westID := threeReplicas(t)
	body, _ := json.Marshal(map[string]string{"table": "rpl", "group": group, "id": westID})
	msg := reviewSign("delete-replica", east, west, body) // destined to us-west-2
	if st, raw := msg.send(t, g.regions[west].url); st != http.StatusOK {
		t.Fatalf("setup: delete-replica to us-west-2: %d %s", st, raw)
	}
	// The same bytes replayed to eu-west-1.
	st, raw := msg.send(t, g.regions[eu].url)
	r := g.call(eu, "DescribeTable", `{"TableName":"rpl"}`)
	if r.Status != http.StatusOK {
		t.Fatalf("replay of a us-west-2 delete-replica to eu-west-1 accepted (%d %s): eu-west-1's replica is gone: %d %s", st, raw, r.Status, r.Raw)
	}
}

// TestReviewSameRegionReplay: "every operation is idempotent, so a replayed
// request (within the 5 min window) changes nothing" (peer.go, doc.go).
// A delete-replica replayed after the replica was added again deletes the
// new replica.
func TestReviewSameRegionReplay(t *testing.T) {
	g, group, westID := threeReplicas(t)
	ue := g.regions[east].url
	body, _ := json.Marshal(map[string]string{"table": "rpl", "group": group, "id": westID})
	msg := reviewSign("delete-replica", east, west, body)
	// The legitimate removal of us-west-2 (as stepDelete sends it), then
	// the UpdateTable that records it.
	if st, raw := msg.send(t, g.regions[west].url); st != http.StatusOK {
		t.Fatalf("setup: delete-replica: %d %s", st, raw)
	}
	ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Delete":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "us-west-2 removed", func() bool { _, in := replicaStatuses(describe(t, ue, "rpl"))[west]; return !in })
	// us-west-2 is added back (same group).
	ok(t, g.call(east, "UpdateTable", `{"TableName":"rpl","ReplicaUpdates":[{"Create":{"RegionName":"us-west-2"}}]}`))
	eventually(t, "us-west-2 ACTIVE again", func() bool {
		d := describe(t, ue, "rpl")
		return d["TableStatus"] == "ACTIVE" && replicaStatuses(d)[west] == "ACTIVE"
	})
	ok(t, g.call(west, "PutItem", `{"TableName":"rpl","Item":{"pk":{"S":"after"}}}`))
	// Replay of the first message, still within the window.
	st, raw := msg.send(t, g.regions[west].url)
	r := g.call(west, "DescribeTable", `{"TableName":"rpl"}`)
	if r.Status != http.StatusOK {
		t.Fatalf("replayed delete-replica (%d %s) dropped the re-added us-west-2 replica: %d %s", st, raw, r.Status, r.Raw)
	}
}
