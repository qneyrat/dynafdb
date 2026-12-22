package globaltables

import (
	"testing"
	"time"
)

// TestNonceCache: a nonce is refused while its request could still be
// accepted (2*maxSkew), then forgotten.
func TestNonceCache(t *testing.T) {
	var c nonceCache
	t0 := time.Unix(1_000_000, 0)
	if !c.use("a", t0) {
		t.Fatal("first use refused")
	}
	if c.use("a", t0.Add(2*maxSkew)) {
		t.Fatal("reuse within 2*maxSkew accepted")
	}
	if !c.use("b", t0.Add(time.Second)) {
		t.Fatal("other nonce refused")
	}
	later := t0.Add(2*maxSkew + 2*time.Minute)
	if !c.use("a", later) {
		t.Fatal("nonce not forgotten after 2*maxSkew")
	}
	if _, ok := c.seen["b"]; ok {
		t.Fatal("expired nonce b not pruned")
	}
}
