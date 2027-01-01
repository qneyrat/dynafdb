package audit

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

func TestAudit(t *testing.T) {
	var b bytes.Buffer
	audit := New(&b)
	send := func(op, body, errType string, authenticated bool) string {
		b.Reset()
		r := &protocol.Request{Operation: op, Body: []byte(body), Header: http.Header{"Authorization": {"AWS4-HMAC-SHA256 Credential=DYNAX/20261223/r/dynamodb/aws4_request, SignedHeaders=host, Signature=c0ffee"}}}
		if authenticated {
			r.Authenticated, r.Principal = true, sigv4.Principal{AccessKeyID: "DYNAOK", Name: "app"}
		}
		audit(protocol.AuditEvent{Request: r, Status: 200, ErrorType: errType})
		return b.String()
	}
	put := `{"TableName":"orders","Item":{"pk":{"S":"private-value"}}}`
	if got := send("DeleteTable", `{"TableName":"orders"}`, "", true); !strings.Contains(got, `"tables":["orders"]`) || !strings.Contains(got, `"access_key":"DYNAOK"`) {
		t.Errorf("DeleteTable: %s", got)
	}
	if got := send("PutItem", put, "", true) + send("DescribeTable", put, "", true); got != "" {
		t.Errorf("routine operations are logged: %s", got)
	}
	if got := send("PutItem", put, "AccessDeniedException", true); !strings.Contains(got, "AccessDenied") || strings.Contains(got, "private-value") {
		t.Errorf("refusal: %s", got)
	}
	if got := send("PutItem", put, "InvalidSignatureException", false); !strings.Contains(got, `"claimed_access_key":"DYNAX"`) || strings.Contains(got, "c0ffee") || strings.Contains(got, "orders") {
		t.Errorf("authentication failure: %s", got)
	}
}

func TestFailuresAreBounded(t *testing.T) {
	now := time.Unix(1000, 0)
	l := &log{now: func() time.Time { return now }}
	n := 0
	for range 1000 {
		if _, ok := l.admit(); ok {
			n++
		}
	}
	if n != MaxFailures {
		t.Errorf("%d failures written in one second", n)
	}
	now = now.Add(time.Second)
	if s, ok := l.admit(); !ok || s != 1000-MaxFailures {
		t.Errorf("next second: suppressed %d, %v", s, ok)
	}
}
