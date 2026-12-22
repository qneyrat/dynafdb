package globaltables_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/globaltables"
)

// peerRequest is one signed inter-region request, kept to be sent again.
type peerRequest struct {
	op, from, to, date, nonce, sig string
	body                           []byte
}

func signPeer(op, from, to, nonce string, body []byte) peerRequest {
	date := strconv.FormatInt(time.Now().Unix(), 10)
	h := sha256.Sum256(body)
	m := hmac.New(sha256.New, secret)
	m.Write([]byte("dynafdb-region-v2\n" + op + "\n" + from + "\n" + to + "\n" + date + "\n" + nonce + "\n" + hex.EncodeToString(h[:])))
	return peerRequest{op: op, from: from, to: to, date: date, nonce: nonce, sig: hex.EncodeToString(m.Sum(nil)), body: body}
}

// send posts the request, byte for byte, to baseURL and returns the status.
func (p peerRequest) send(t *testing.T, baseURL string) int {
	t.Helper()
	hr, _ := http.NewRequest(http.MethodPost, baseURL+globaltables.PathPrefix+p.op, bytes.NewReader(p.body))
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set("X-Dynafdb-Region", p.from)
	hr.Header.Set("X-Dynafdb-To", p.to)
	hr.Header.Set("X-Dynafdb-Date", p.date)
	hr.Header.Set("X-Dynafdb-Nonce", p.nonce)
	hr.Header.Set("X-Dynafdb-Signature", p.sig)
	resp, err := http.DefaultClient.Do(hr)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// TestInterRegionReplay: a captured inter-region request is refused when
// sent to another region of the group (the signature binds the receiver)
// and when sent twice to its own receiver (single-use nonce).
func TestInterRegionReplay(t *testing.T) {
	g := newGroup(t, false, east, west, eu)
	msg := signPeer("describe", east, west, "00112233445566778899aabbccddeeff", []byte(`{"table":"x"}`))
	if st := msg.send(t, g.regions[west].url); st != http.StatusOK {
		t.Fatalf("first request to its receiver: %d, want 200", st)
	}
	if st := msg.send(t, g.regions[west].url); st != http.StatusForbidden {
		t.Fatalf("same request again to its receiver: %d, want 403", st)
	}
	fresh := signPeer("describe", east, west, "ffeeddccbbaa99887766554433221100", []byte(`{"table":"x"}`))
	if st := fresh.send(t, g.regions[eu].url); st != http.StatusForbidden {
		t.Fatalf("request addressed to %s sent to %s: %d, want 403", west, eu, st)
	}
	// Rewriting the receiver header breaks the signature.
	forged := fresh
	forged.to = eu
	if st := forged.send(t, g.regions[eu].url); st != http.StatusForbidden {
		t.Fatalf("receiver header rewritten: %d, want 403", st)
	}
	// The untouched request still reaches its receiver once.
	if st := fresh.send(t, g.regions[west].url); st != http.StatusOK {
		t.Fatalf("fresh request to its receiver: %d, want 200", st)
	}
	if st := signPeer("describe", east, west, "short", []byte(`{}`)).send(t, g.regions[west].url); st != http.StatusForbidden {
		t.Fatalf("short nonce: %d, want 403", st)
	}
}
