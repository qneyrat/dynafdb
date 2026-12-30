// Package sigv4 tests: real DynamoDB messages (golden), aws-sdk-go-v2 and
// botocore signatures, and mutations that must fail.
package sigv4

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

type realCase struct {
	Name           string            `json:"name"`
	RequestHeaders map[string]string `json:"request_headers"`
	ServerDate     string            `json:"server_date"`
	Status         int               `json:"status"`
	Type           string            `json:"type"`
	Message        string            `json:"message"`
}

var nowInMessage = regexp.MustCompile(`\((\d{8}T\d{6}Z) [-+] `)

// TestRealDynamoDBMessages replays the Authorization edge cases probed on the
// real endpoint and expects the same error name and message.
func TestRealDynamoDBMessages(t *testing.T) {
	raw, err := os.ReadFile("testdata/real_auth_errors.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []realCase `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	if len(golden.Cases) < 30 {
		t.Fatalf("golden has %d cases", len(golden.Cases))
	}
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			now, err := http.ParseTime(c.ServerDate)
			if err != nil {
				t.Fatal(err)
			}
			if m := nowInMessage.FindStringSubmatch(c.Message); m != nil {
				now, _ = time.Parse(amzDateLayout, m[1])
			}
			v := &Verifier{Store: StaticStore{}, Region: "us-east-1", Now: func() time.Time { return now }}
			r := httptest.NewRequest(http.MethodPost, "https://dynamodb.us-east-1.amazonaws.com/", strings.NewReader("{}"))
			r.Header.Set("Content-Type", "application/x-amz-json-1.0")
			r.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
			for k, val := range c.RequestHeaders {
				r.Header.Set(k, val)
			}
			_, err = v.Verify(context.Background(), r, []byte("{}"))
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("Verify() = %v, want *Error", err)
			}
			wantCode := c.Type[strings.IndexByte(c.Type, '#')+1:]
			if e.Code != wantCode || e.Message != c.Message {
				t.Errorf("got  %s %q\nwant %s %q", e.Code, e.Message, wantCode, c.Message)
			}
		})
	}
}

// realAdvDivergences are adversarial real-endpoint cases we deliberately do
// not follow.
var realAdvDivergences = map[string]string{
	// The real front end answers a repeated Authorization header with an
	// HTML 400 of its own; net/http keeps the first value.
	"dup_authorization_same":      "front-end proxy answer",
	"dup_authorization_bad_first": "front-end proxy answer",
	// Presigned URLs (signature in the query) are not supported.
	"presigned_query_only": "query-string authentication not supported",
}

// TestRealDynamoDBMessagesAdv replays testdata/real_auth_errors_adv.json:
// header shapes, check order, lenient dates. Headers are sent in order,
// duplicates included.
func TestRealDynamoDBMessagesAdv(t *testing.T) {
	raw, err := os.ReadFile("testdata/real_auth_errors_adv.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []struct {
			Name           string      `json:"name"`
			Path           string      `json:"path"`
			RequestHeaders [][2]string `json:"request_headers"`
			ServerDate     string      `json:"server_date"`
			Type           *string     `json:"type"`
			Message        *string     `json:"message"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	if len(golden.Cases) < 100 {
		t.Fatalf("golden has %d cases", len(golden.Cases))
	}
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if why, ok := realAdvDivergences[c.Name]; ok {
				t.Skip("deliberate divergence: " + why)
			}
			now, err := http.ParseTime(c.ServerDate)
			if err != nil {
				t.Fatal(err)
			}
			if m := nowInMessage.FindStringSubmatch(*c.Message); m != nil {
				now, _ = time.Parse(amzDateLayout, m[1])
			}
			v := &Verifier{Store: StaticStore{}, Region: "us-east-1", Now: func() time.Time { return now }}
			r := httptest.NewRequest(http.MethodPost, "https://dynamodb.us-east-1.amazonaws.com"+c.Path, strings.NewReader("{}"))
			r.Header.Set("Content-Type", "application/x-amz-json-1.0")
			r.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
			for _, h := range c.RequestHeaders {
				// An HTTP server strips the value's surrounding whitespace.
				r.Header.Add(h[0], strings.Trim(h[1], " \t"))
			}
			_, err = v.Verify(context.Background(), r, []byte("{}"))
			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("Verify() = %v, want *Error", err)
			}
			wantCode := (*c.Type)[strings.IndexByte(*c.Type, '#')+1:]
			if e.Code != wantCode || e.Message != *c.Message {
				t.Errorf("got  %s %q\nwant %s %q", e.Code, e.Message, wantCode, *c.Message)
			}
		})
	}
}

const (
	testAK     = "AKIDEXAMPLE"
	testSecret = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
)

func testStore() StaticStore {
	return StaticStore{testAK: {Secret: testSecret, Principal: Principal{Name: "alice", AccountID: "000000000000"}}}
}

// TestBotocoreSigned checks requests signed by botocore (fixed time).
func TestBotocoreSigned(t *testing.T) {
	raw, err := os.ReadFile("testdata/botocore_signed.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		AccessKey string `json:"access_key"`
		SecretKey string `json:"secret_key"`
		Time      string `json:"time"`
		Cases     []struct {
			Name    string            `json:"name"`
			Method  string            `json:"method"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
			Body    string            `json:"body"`
			Region  string            `json:"region"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	now, _ := time.Parse(amzDateLayout, golden.Time)
	store := StaticStore{golden.AccessKey: {Secret: golden.SecretKey}}
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			v := &Verifier{Store: store, Region: c.Region, Now: func() time.Time { return now.Add(3 * time.Minute) }}
			r := httptest.NewRequest(c.Method, c.URL, strings.NewReader(c.Body))
			for k, val := range c.Headers {
				r.Header.Set(k, val)
			}
			p, err := v.Verify(context.Background(), r, []byte(c.Body))
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if p.AccessKeyID != golden.AccessKey {
				t.Errorf("principal = %+v", p)
			}
			// Same request, one byte of body changed.
			if _, err := v.Verify(context.Background(), r, append([]byte(c.Body), ' ')); !isCode(err, CodeInvalidSignature) {
				t.Errorf("mutated body: %v", err)
			}
		})
	}
}

func isCode(err error, code string) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == code
}

// capture is an httptest server that records what the server side sees, so
// the verifier runs on a genuine server *http.Request (Host and
// Content-Length moved out of the header map, etc).
type captured struct {
	r    *http.Request
	body []byte
}

func serve(t *testing.T) (*httptest.Server, chan captured) {
	ch := make(chan captured, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		ch <- captured{r.Clone(context.Background()), b}
	}))
	t.Cleanup(srv.Close)
	return srv, ch
}

type sdkReq struct {
	path, target, body string
	headers            map[string]string
	region             string
	at                 time.Time
	secret             string
	token              string // session token (X-Amz-Security-Token, signed)
}

func sendSigned(t *testing.T, srv *httptest.Server, ch chan captured, q sdkReq) captured {
	t.Helper()
	if q.path == "" {
		q.path = "/"
	}
	if q.region == "" {
		q.region = "us-east-1"
	}
	if q.secret == "" {
		q.secret = testSecret
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL+q.path, bytes.NewReader([]byte(q.body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", q.target)
	for k, v := range q.headers {
		req.Header.Set(k, v)
	}
	sum := sha256.Sum256([]byte(q.body))
	creds := aws.Credentials{AccessKeyID: testAK, SecretAccessKey: q.secret, SessionToken: q.token}
	if err := v4.NewSigner().SignHTTP(context.Background(), creds, req, hex.EncodeToString(sum[:]), "dynamodb", q.region, q.at); err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return <-ch
}

func TestSDKSignedAndMutations(t *testing.T) {
	srv, ch := serve(t)
	at := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	clock := at.Add(time.Minute)
	v := &Verifier{Store: testStore(), Region: "us-east-1", Now: func() time.Time { return clock }}
	ctx := context.Background()

	base := sdkReq{target: "DynamoDB_20120810.PutItem", body: `{"TableName":"t1","Item":{"pk":{"S":"a"}}}`, at: at,
		headers: map[string]string{"X-Odd": "  spaced   value  "}}
	c := sendSigned(t, srv, ch, base)
	p, err := v.Verify(ctx, c.r, c.body)
	if err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	if p.Name != "alice" || p.AccessKeyID != testAK || p.AccountID != "000000000000" {
		t.Errorf("principal = %+v", p)
	}
	// Twice, to go through the signing key cache.
	if _, err := v.Verify(ctx, c.r, c.body); err != nil {
		t.Fatalf("second verify: %v", err)
	}

	streams := sendSigned(t, srv, ch, sdkReq{target: "DynamoDBStreams_20120810.ListStreams", body: `{}`, at: at, path: "/a b/c", headers: map[string]string{}})
	if _, err := v.Verify(ctx, streams.r, streams.body); err != nil {
		t.Fatalf("streams request with odd path rejected: %v", err)
	}

	type mut struct {
		name string
		edit func(r *http.Request, body []byte) []byte
		now  time.Time
		code string
	}
	muts := []mut{
		{"body", func(r *http.Request, b []byte) []byte { return bytes.Replace(b, []byte(`"a"`), []byte(`"b"`), 1) }, clock, CodeInvalidSignature},
		{"target header", func(r *http.Request, b []byte) []byte {
			r.Header.Set("X-Amz-Target", "DynamoDB_20120810.DeleteItem")
			return b
		}, clock, CodeInvalidSignature},
		{"signed custom header", func(r *http.Request, b []byte) []byte { r.Header.Set("X-Odd", "other"); return b }, clock, CodeInvalidSignature},
		{"host", func(r *http.Request, b []byte) []byte { r.Host = "evil.example"; return b }, clock, CodeInvalidSignature},
		{"date same day", func(r *http.Request, b []byte) []byte { r.Header.Set("X-Amz-Date", "20261221T100001Z"); return b }, clock, CodeInvalidSignature},
		{"date other day", func(r *http.Request, b []byte) []byte { r.Header.Set("X-Amz-Date", "20261222T000000Z"); return b }, time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC), CodeInvalidSignature},
		{"signature", func(r *http.Request, b []byte) []byte {
			a := r.Header.Get("Authorization")
			last := a[len(a)-1]
			repl := byte('0')
			if last == '0' {
				repl = '1'
			}
			r.Header.Set("Authorization", a[:len(a)-1]+string(repl))
			return b
		}, clock, CodeInvalidSignature},
		{"query added", func(r *http.Request, b []byte) []byte { r.URL.RawQuery = "x=1"; return b }, clock, CodeInvalidSignature},
		{"method", func(r *http.Request, b []byte) []byte { r.Method = http.MethodPut; return b }, clock, CodeInvalidSignature},
		{"expired", func(r *http.Request, b []byte) []byte { return b }, at.Add(15*time.Minute + time.Second), CodeInvalidSignature},
		{"not yet current", func(r *http.Request, b []byte) []byte { return b }, at.Add(-15*time.Minute - time.Second), CodeInvalidSignature},
		{"unknown key", func(r *http.Request, b []byte) []byte {
			r.Header.Set("Authorization", strings.Replace(r.Header.Get("Authorization"), testAK, "AKIDOTHER", 1))
			return b
		}, clock, CodeUnrecognizedClient},
		{"no auth", func(r *http.Request, b []byte) []byte { r.Header.Del("Authorization"); return b }, clock, CodeMissingAuthenticationToken},
	}
	for _, m := range muts {
		t.Run(m.name, func(t *testing.T) {
			c := sendSigned(t, srv, ch, base)
			body := m.edit(c.r, c.body)
			now := m.now
			mv := &Verifier{Store: testStore(), Region: "us-east-1", Now: func() time.Time { return now }}
			_, err := mv.Verify(ctx, c.r, body)
			if !isCode(err, m.code) {
				t.Fatalf("Verify() = %v, want %s", err, m.code)
			}
			if m.name == "expired" && !strings.HasPrefix(err.Error(), CodeInvalidSignature+": Signature expired: 20261221T100000Z is now earlier than 20261221T100001Z (20261221T101501Z - 15 min.)") {
				t.Errorf("message: %v", err)
			}
		})
	}

	// Skew boundaries are inclusive.
	for _, d := range []time.Duration{15 * time.Minute, -15 * time.Minute} {
		c := sendSigned(t, srv, ch, base)
		now := at.Add(d)
		bv := &Verifier{Store: testStore(), Now: func() time.Time { return now }}
		if _, err := bv.Verify(ctx, c.r, c.body); err != nil {
			t.Errorf("skew %v rejected: %v", d, err)
		}
	}

	// Temporary credentials: the signed X-Amz-Security-Token is covered by
	// the signature; a path prefix and a query string are too.
	c = sendSigned(t, srv, ch, sdkReq{target: base.target, body: base.body, at: at, token: "FQoGZXIvYXdzE//token+/=", path: "/prefix/x%2By/?b=2&a=1&a=0"})
	if c.r.Header.Get("X-Amz-Security-Token") == "" || !strings.Contains(c.r.Header.Get("Authorization"), "x-amz-security-token") {
		t.Fatalf("no signed session token: %v", c.r.Header)
	}
	if _, err := v.Verify(ctx, c.r, c.body); err != nil {
		t.Errorf("session token, path prefix, query: %v", err)
	}
	c.r.Header.Set("X-Amz-Security-Token", "other")
	if _, err := v.Verify(ctx, c.r, c.body); !isCode(err, CodeInvalidSignature) {
		t.Errorf("altered session token: %v", err)
	}

	// A signer that signs :authority instead of host (HTTP/2 style).
	c = sendSigned(t, srv, ch, base)
	{
		r := c.r
		sh := []string{":authority", "content-type", "x-amz-date", "x-amz-target"}
		canonical := CanonicalRequest(r, sh, hexSHA256(c.body))
		date := r.Header.Get("X-Amz-Date")
		sig := hex.EncodeToString(hmacSHA256(SigningKey(testSecret, date[:8], "us-east-1", "dynamodb"), StringToSign(date, date[:8]+"/us-east-1/dynamodb/aws4_request", canonical)))
		r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testAK+"/"+date[:8]+"/us-east-1/dynamodb/aws4_request, SignedHeaders="+strings.Join(sh, ";")+", Signature="+sig)
		if !strings.Contains(canonical, ":authority:"+r.Host+"\n") {
			t.Errorf(":authority not mapped to Host: %q", canonical)
		}
		if _, err := v.Verify(ctx, r, c.body); err != nil {
			t.Errorf(":authority signed: %v", err)
		}
	}

	// Wrong secret.
	c = sendSigned(t, srv, ch, sdkReq{target: base.target, body: base.body, at: at, secret: "nope"})
	if _, err := v.Verify(ctx, c.r, c.body); !isCode(err, CodeInvalidSignature) || !strings.Contains(err.Error(), MsgSignatureMismatch) {
		t.Errorf("wrong secret: %v", err)
	}
	// Region is enforced only when configured.
	c = sendSigned(t, srv, ch, sdkReq{target: base.target, body: base.body, at: at, region: "eu-west-3"})
	if _, err := v.Verify(ctx, c.r, c.body); !isCode(err, CodeInvalidSignature) {
		t.Errorf("wrong region: %v", err)
	}
	anyRegion := &Verifier{Store: testStore(), Now: func() time.Time { return clock }}
	if _, err := anyRegion.Verify(ctx, c.r, c.body); err != nil {
		t.Errorf("any region: %v", err)
	}
}

type failingStore struct{ err error }

func (f failingStore) Lookup(context.Context, string) (string, Principal, error) {
	return "", Principal{}, f.err
}

func TestStoreErrors(t *testing.T) {
	srv, ch := serve(t)
	at := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	c := sendSigned(t, srv, ch, sdkReq{target: "DynamoDB_20120810.ListTables", body: "{}", at: at})
	boom := errors.New("fdb down")
	v := &Verifier{Store: failingStore{boom}, Now: func() time.Time { return at }}
	if _, err := v.Verify(context.Background(), c.r, c.body); !errors.Is(err, boom) {
		t.Errorf("store failure: %v", err)
	}
	v = &Verifier{Store: failingStore{errors.Join(errors.New("disabled"), ErrUnknownAccessKey)}, Now: func() time.Time { return at }}
	if _, err := v.Verify(context.Background(), c.r, c.body); !isCode(err, CodeUnrecognizedClient) {
		t.Errorf("wrapped unknown key: %v", err)
	}
}

// TestSigningKeyAWSExample checks the key derivation against the example of
// the AWS SigV4 documentation.
func TestSigningKeyAWSExample(t *testing.T) {
	k := SigningKey("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "20120215", "us-east-1", "iam")
	if got := hex.EncodeToString(k); got != "f4780e2d9f65fa895f9c67b32ce1baf0b0d8a43505a000a1a9e090d414db404d" {
		t.Errorf("SigningKey = %s", got)
	}
}

func TestCollapseAndEscape(t *testing.T) {
	if got := collapseSpaces("  a   b  c "); got != "a b c" {
		t.Errorf("collapseSpaces = %q", got)
	}
	if got := canonicalQuery("z=1&a=2&a=1&sp=x%20y&e"); got != "a=1&a=2&e=&sp=x%20y&z=1" {
		t.Errorf("canonicalQuery = %q", got)
	}
	if got := canonicalQuery("X-Amz-Signature=00&x-amz-signature=1"); got != "x-amz-signature=1" {
		t.Errorf("canonicalQuery with a signature = %q", got)
	}
	if got := escape("/a%20b/~c", false); got != "/a%2520b/~c" {
		t.Errorf("escape = %q", got)
	}
}

func BenchmarkVerify(b *testing.B) {
	at := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	body := []byte(`{"TableName":"t1","Key":{"pk":{"S":"a"}}}`)
	req, _ := http.NewRequest(http.MethodPost, "http://localhost:8000/", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
	sum := sha256.Sum256(body)
	_ = v4.NewSigner().SignHTTP(context.Background(), aws.Credentials{AccessKeyID: testAK, SecretAccessKey: testSecret}, req, hex.EncodeToString(sum[:]), "dynamodb", "us-east-1", at)
	v := &Verifier{Store: testStore(), Now: func() time.Time { return at }}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := v.Verify(context.Background(), req, body); err != nil {
			b.Fatal(err)
		}
	}
}

// TestUnsignedTarget: an X-Amz-Target left out of SignedHeaders is refused
// after the key lookup (the real service gets to the lookup with it, see the
// golden files), so that a captured request cannot be replayed as another
// operation. A request without X-Amz-Target needs nothing more than host.
func TestUnsignedTarget(t *testing.T) {
	at := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	body := []byte(`{"TableName":"t1","Key":{"pk":{"S":"a"}}}`)
	sign := func(target, akid string, signed []string) *http.Request {
		req, _ := http.NewRequest(http.MethodPost, "http://localhost:8000/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		if target != "" {
			req.Header.Set("X-Amz-Target", target)
		}
		amz := at.Format(amzDateLayout)
		req.Header.Set("X-Amz-Date", amz)
		scope := at.Format("20060102") + "/us-east-1/dynamodb/" + Terminator
		sig := hex.EncodeToString(hmacSHA256(SigningKey(testSecret, at.Format("20060102"), "us-east-1", "dynamodb"),
			StringToSign(amz, scope, CanonicalRequest(req, signed, hexSHA256(body)))))
		req.Header.Set("Authorization", Algorithm+" Credential="+akid+"/"+scope+", SignedHeaders="+strings.Join(signed, ";")+", Signature="+sig)
		return req
	}
	v := &Verifier{Store: testStore(), Now: func() time.Time { return at }}
	ctx := context.Background()

	_, err := v.Verify(ctx, sign("DynamoDB_20120810.GetItem", testAK, []string{"host", "x-amz-date"}), body)
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeInvalidSignature || e.Message != MsgTargetNotSigned {
		t.Errorf("unsigned target: %v, want %s %q", err, CodeInvalidSignature, MsgTargetNotSigned)
	}
	// Unknown key first, as on the real endpoint.
	if _, err := v.Verify(ctx, sign("DynamoDB_20120810.GetItem", "AKIDOTHER", []string{"host", "x-amz-date"}), body); !isCode(err, CodeUnrecognizedClient) {
		t.Errorf("unsigned target, unknown key: %v, want %s", err, CodeUnrecognizedClient)
	}
	if _, err := v.Verify(ctx, sign("DynamoDB_20120810.GetItem", testAK, []string{"host", "x-amz-date", "x-amz-target"}), body); err != nil {
		t.Errorf("signed target rejected: %v", err)
	}
	// Content-Type need not be signed, nor X-Amz-Target when absent.
	if _, err := v.Verify(ctx, sign("", testAK, []string{"host", "x-amz-date"}), body); err != nil {
		t.Errorf("no target, host and date signed: %v", err)
	}
	r := sign("DynamoDB_20120810.GetItem", testAK, []string{"host", "x-amz-date", "x-amz-target"})
	r.Header.Set("X-Amz-Target", "DynamoDB_20120810.DeleteItem")
	if _, err := v.Verify(ctx, r, body); !isCode(err, CodeInvalidSignature) || !strings.Contains(err.Error(), MsgSignatureMismatch) {
		t.Errorf("signed target swapped: %v, want signature mismatch", err)
	}
}
