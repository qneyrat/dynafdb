package globaltables

import (
	"net/http"
	"testing"
	"time"
)

// Golden vector of the inter-region signature (peer.go). test/mrec signs
// its mrec-dump calls itself (stdlib only, no FoundationDB binding) and
// checks the same constant (test/mrec/main_test.go): a change of the
// format here must change both.
const (
	goldenSecret = "golden-region-secret"
	goldenCaller = "us-east-1"
	goldenTarget = "eu-west-1"
	goldenOp     = "mrec-dump"
	goldenDate   = "1766361600"
	goldenNonce  = "00112233445566778899aabbccddeeff"
	goldenBody   = `{"table":"golden","limit":1000}`
	goldenSig    = "8fb3e99bddcf02bc6094c2973d793f85fa5c35f075bb38c0b5a58e94f29ebf18"
)

func TestSignGolden(t *testing.T) {
	// The path and header names test/mrec writes literally.
	if PathPrefix != "/dynafdb-internal/v1/" || hdrRegion != "X-Dynafdb-Region" || hdrTo != "X-Dynafdb-To" ||
		hdrDate != "X-Dynafdb-Date" || hdrNonce != "X-Dynafdb-Nonce" || hdrSig != "X-Dynafdb-Signature" {
		t.Fatal("path or header names changed: update test/mrec too")
	}
	if got := sign([]byte(goldenSecret), goldenOp, goldenCaller, goldenTarget, goldenDate, goldenNonce, []byte(goldenBody)); got != goldenSig {
		t.Fatalf("signature %s, want %s (update test/mrec too)", got, goldenSig)
	}
	// SignHeaders signs the same string, with its own nonce and date.
	h := http.Header{}
	if err := SignHeaders(h, []byte(goldenSecret), goldenCaller, goldenTarget, goldenOp, []byte(goldenBody), time.Unix(1766361600, 0)); err != nil {
		t.Fatal(err)
	}
	if h.Get(hdrRegion) != goldenCaller || h.Get(hdrTo) != goldenTarget || h.Get(hdrDate) != goldenDate || !validNonce(h.Get(hdrNonce)) {
		t.Fatalf("headers %v", h)
	}
	if want := sign([]byte(goldenSecret), goldenOp, goldenCaller, goldenTarget, goldenDate, h.Get(hdrNonce), []byte(goldenBody)); h.Get(hdrSig) != want {
		t.Fatalf("SignHeaders signature %s, want %s", h.Get(hdrSig), want)
	}
}
