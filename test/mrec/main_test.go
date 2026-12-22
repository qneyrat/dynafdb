package main

import (
	"errors"
	"net/http"
	"testing"
	"time"
)

// TestSignGolden: the harness signs its inter-region calls as
// internal/globaltables does (peer.go): the golden vector of
// internal/globaltables/sign_golden_test.go.
func TestSignGolden(t *testing.T) {
	const (
		secret = "golden-region-secret"
		caller = "us-east-1"
		target = "eu-west-1"
		op     = "mrec-dump"
		date   = "1766361600"
		nonce  = "00112233445566778899aabbccddeeff"
		body   = `{"table":"golden","limit":1000}`
		sig    = "8fb3e99bddcf02bc6094c2973d793f85fa5c35f075bb38c0b5a58e94f29ebf18"
	)
	h := http.Header{}
	signRequest(h, []byte(secret), caller, target, op, date, nonce, []byte(body))
	want := map[string]string{
		"X-Dynafdb-Region":    caller,
		"X-Dynafdb-To":        target,
		"X-Dynafdb-Date":      date,
		"X-Dynafdb-Nonce":     nonce,
		"X-Dynafdb-Signature": sig,
	}
	for k, v := range want {
		if got := h.Get(k); got != v {
			t.Errorf("%s: %q, want %q", k, got, v)
		}
	}
}

// TestClassify: only a transport error or a 5xx can be a region down; a
// 4xx other than the refusals and throttling is a failure.
func TestClassify(t *testing.T) {
	ans := func(status int, typ string) answer {
		return answer{status: status, body: map[string]any{"__type": "com.amazonaws.dynamodb.v20120810#" + typ}}
	}
	for _, c := range []struct {
		name string
		a    answer
		err  error
		want int
	}{
		{"ok", answer{status: 200}, nil, answerOK},
		{"condition", ans(400, "ConditionalCheckFailedException"), nil, answerRefused},
		{"transaction", ans(400, "TransactionCanceledException"), nil, answerRefused},
		{"throttling", ans(400, "ThrottlingException"), nil, answerThrottled},
		{"throughput", ans(400, "ProvisionedThroughputExceededException"), nil, answerThrottled},
		{"transport", answer{}, errors.New("dial tcp: connect: connection refused"), answerUnavailable},
		{"5xx", ans(500, "InternalServerError"), nil, answerUnavailable},
		{"503", answer{status: 503, raw: "unavailable"}, nil, answerUnavailable},
		{"validation", ans(400, "ValidationException"), nil, answerUnexpected},
		{"not found", ans(400, "ResourceNotFoundException"), nil, answerUnexpected},
		{"forbidden", answer{status: 403, raw: `{"code":"Unauthorized","message":"bad signature"}`}, nil, answerUnexpected},
	} {
		if got := classify(c.a, c.err); got != c.want {
			t.Errorf("%s: class %d, want %d", c.name, got, c.want)
		}
	}
}

// TestNothingToVerify: a run without any acknowledged write, without any
// audit record (regions run without -mrec-audit), or with a region whose
// audit is empty although it acknowledged writes, cannot pass.
func TestNothingToVerify(t *testing.T) {
	regs := []string{"us-east-1", "eu-west-1", "ap-northeast-1"}
	for _, c := range []struct {
		name            string
		acked, recorded []int64
		fails           bool
	}{
		{"no write", []int64{0, 0, 0}, []int64{0, 0, 0}, true},
		{"no audit", []int64{10, 12, 9}, []int64{0, 0, 0}, true},
		{"one region without audit", []int64{10, 12, 9}, []int64{11, 13, 0}, true},
		{"normal run", []int64{10, 12, 9}, []int64{11, 13, 9}, false},
		{"killed region idle", []int64{10, 12, 0}, []int64{11, 13, 0}, false},
	} {
		if got := nothingToVerify(regs, c.acked, c.recorded); (got != "") != c.fails {
			t.Errorf("%s: %q, want failure %v", c.name, got, c.fails)
		}
	}
}

// TestDownWindow: the killed region may be unavailable from the kill
// until grace after it first answers again; never back, it stays down.
func TestDownWindow(t *testing.T) {
	now := time.Unix(1000, 0)
	w := &downWindow{grace: 10 * time.Second, now: func() time.Time { return now }}
	if w.down() {
		t.Fatal("down before the kill")
	}
	w.kill()
	now = now.Add(time.Minute)
	if !w.down() {
		t.Fatal("not down after the kill")
	}
	w.back()
	now = now.Add(9 * time.Second)
	if !w.down() {
		t.Fatal("not down 9 s after its first answer (grace 10 s)")
	}
	now = now.Add(time.Second)
	if w.down() {
		t.Fatal("still down once the grace period is over")
	}
	w.kill() // killed again: down until it is back
	now = now.Add(time.Hour)
	if !w.down() {
		t.Fatal("not down after a second kill")
	}
}

// TestExpected: an unavailable region is expected only in its down
// window; a 4xx failure never is.
func TestExpected(t *testing.T) {
	for _, c := range []struct {
		class int
		down  bool
		want  bool
	}{
		{answerOK, false, true},
		{answerRefused, false, true},
		{answerThrottled, true, true},
		{answerUnavailable, true, true},
		{answerUnavailable, false, false},
		{answerUnexpected, true, false},
		{answerUnexpected, false, false},
	} {
		if got := expected(c.class, c.down); got != c.want {
			t.Errorf("class %d, down %v: %v, want %v", c.class, c.down, got, c.want)
		}
	}
}
