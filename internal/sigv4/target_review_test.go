package sigv4

import (
	"bytes"
	"context"
	"encoding/hex"
	"net/http"
	"testing"
	"time"
)

// TestReviewUnsignedTargetSwap: a request signed with SignedHeaders=host;x-amz-date
// (X-Amz-Target not signed) was still valid once its X-Amz-Target was changed
// from GetItem to DeleteItem: the operation was not covered by the signature
// unless the client chose to sign it. (Whether the real service enforces it
// is not verified: testdata has no such case.) Now a present X-Amz-Target
// must be signed.
func TestReviewUnsignedTargetSwap(t *testing.T) {
	at := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	body := []byte(`{"TableName":"t1","Key":{"pk":{"S":"a"}}}`)
	req, _ := http.NewRequest(http.MethodPost, "http://localhost:8000/", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
	amz := at.Format(amzDateLayout)
	req.Header.Set("X-Amz-Date", amz)
	signed := []string{"host", "x-amz-date"}
	scope := at.Format("20060102") + "/us-east-1/dynamodb/" + Terminator
	sig := hex.EncodeToString(hmacSHA256(SigningKey(testSecret, at.Format("20060102"), "us-east-1", "dynamodb"),
		StringToSign(amz, scope, CanonicalRequest(req, signed, hexSHA256(body)))))
	req.Header.Set("Authorization", Algorithm+" Credential="+testAK+"/"+scope+", SignedHeaders=host;x-amz-date, Signature="+sig)
	v := &Verifier{Store: testStore(), Now: func() time.Time { return at }}
	// Fixed: an unsigned X-Amz-Target is refused outright (the original
	// GetItem too: a verifier cannot tell it from a swapped one).
	if _, err := v.Verify(context.Background(), req, body); !isCode(err, CodeInvalidSignature) {
		t.Fatalf("GetItem with an unsigned X-Amz-Target: %v, want InvalidSignatureException", err)
	}
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.DeleteItem")
	if _, err := v.Verify(context.Background(), req, body); err == nil {
		t.Fatalf("X-Amz-Target swapped GetItem -> DeleteItem, same signature: accepted")
	}

	// Signed target: the original verifies, the swap breaks the signature.
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
	signed = []string{"host", "x-amz-date", "x-amz-target"}
	sig = hex.EncodeToString(hmacSHA256(SigningKey(testSecret, at.Format("20060102"), "us-east-1", "dynamodb"),
		StringToSign(amz, scope, CanonicalRequest(req, signed, hexSHA256(body)))))
	req.Header.Set("Authorization", Algorithm+" Credential="+testAK+"/"+scope+", SignedHeaders=host;x-amz-date;x-amz-target, Signature="+sig)
	if _, err := v.Verify(context.Background(), req, body); err != nil {
		t.Fatalf("GetItem with a signed X-Amz-Target does not verify: %v", err)
	}
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.DeleteItem")
	if _, err := v.Verify(context.Background(), req, body); !isCode(err, CodeInvalidSignature) {
		t.Fatalf("signed X-Amz-Target swapped GetItem -> DeleteItem: %v, want InvalidSignatureException", err)
	}
	// A request without X-Amz-Target needs no signed target (the check
	// is on the header's presence).
	req.Header.Del("X-Amz-Target")
	signed = []string{"host", "x-amz-date"}
	sig = hex.EncodeToString(hmacSHA256(SigningKey(testSecret, at.Format("20060102"), "us-east-1", "dynamodb"),
		StringToSign(amz, scope, CanonicalRequest(req, signed, hexSHA256(body)))))
	req.Header.Set("Authorization", Algorithm+" Credential="+testAK+"/"+scope+", SignedHeaders=host;x-amz-date, Signature="+sig)
	if _, err := v.Verify(context.Background(), req, body); err != nil {
		t.Fatalf("no X-Amz-Target: %v", err)
	}
}
