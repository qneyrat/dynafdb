// Package audit writes the audit log: who changed what, and who was
// refused. One JSON line per event, apart from the server's log so that
// -log-level does not silence it.
//
// Logged: every operation that is neither a read nor an item write
// (CreateTable, DeleteTable, UpdateTable, backups, restores, exports,
// imports, tags, TTL...), whether it succeeded or not; every refusal
// (AccessDeniedException) and authentication failure, whatever the
// operation. Never logged: keys and values of items, secrets, signatures.
// Item reads and writes that succeed are not logged.
//
// Authentication failures come from anyone: past MaxFailures per second
// they are counted, not written, and the next line written carries the
// count (suppressed). Changes made with dynafdbctl do not go through the
// server and are not logged here.
package audit

import (
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/qneyrat/dynafdb/internal/authz"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// MaxFailures is the most authentication failures written per second.
const MaxFailures = 10

// items are the operations on items, logged only when refused; so are the
// reads (Describe*, List*, Get*).
var items = map[string]bool{
	"PutItem": true, "UpdateItem": true, "DeleteItem": true, "BatchWriteItem": true, "TransactWriteItems": true,
	"Query": true, "Scan": true, "BatchGetItem": true, "TransactGetItems": true,
	"ExecuteStatement": true, "BatchExecuteStatement": true, "ExecuteTransaction": true,
}

func routine(op string) bool {
	return items[op] || strings.HasPrefix(op, "Describe") || strings.HasPrefix(op, "List") || strings.HasPrefix(op, "Get")
}

var authFailures = map[string]bool{
	"MissingAuthenticationTokenException": true, "IncompleteSignatureException": true,
	"InvalidSignatureException": true, "UnrecognizedClientException": true,
}

// New returns the protocol.Edge.Audit function writing to w.
func New(w io.Writer) func(protocol.AuditEvent) {
	l := &log{out: slog.New(slog.NewJSONHandler(w, nil)), now: time.Now}
	return l.event
}

type log struct {
	out *slog.Logger
	now func() time.Time

	mu         sync.Mutex
	second     int64
	written    int
	suppressed int
}

func (l *log) event(e protocol.AuditEvent) {
	failure := authFailures[e.ErrorType]
	if !failure && e.ErrorType != "AccessDeniedException" && routine(e.Request.Operation) {
		return
	}
	suppressed := 0
	if failure {
		var ok bool
		if suppressed, ok = l.admit(); !ok {
			return
		}
	}
	r := e.Request
	attrs := []any{"request_id", r.RequestID, "operation", r.Operation, "status", e.Status, "remote", r.RemoteAddr}
	if e.ErrorType != "" {
		attrs = append(attrs, "error", e.ErrorType)
	}
	if r.Authenticated {
		attrs = append(attrs, "access_key", r.Principal.AccessKeyID, "name", r.Principal.Name)
	} else if ak := claimedKey(r.Header.Get("Authorization")); ak != "" {
		attrs = append(attrs, "claimed_access_key", ak) // not verified
	}
	if f := r.Header.Get("X-Forwarded-For"); f != "" {
		attrs = append(attrs, "forwarded_for", f[:min(len(f), 200)]) // as sent: only as good as the proxy
	}
	if !failure { // the body of an unauthenticated request proves nothing
		if t := authz.Tables(r); len(t) > 0 {
			attrs = append(attrs, "tables", t[:min(len(t), 100)])
		}
	}
	if suppressed > 0 {
		attrs = append(attrs, "suppressed", suppressed)
	}
	l.out.Info("audit", attrs...)
}

// admit counts an authentication failure; false when it is over the rate.
func (l *log) admit() (suppressed int, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s := l.now().Unix(); s != l.second {
		l.second, l.written = s, 0
	}
	if l.written >= MaxFailures {
		l.suppressed++
		return 0, false
	}
	l.written++
	suppressed, l.suppressed = l.suppressed, 0
	return suppressed, true
}

var claimed = regexp.MustCompile(`Credential=([A-Za-z0-9_]{1,128})/`)

func claimedKey(h string) string {
	if m := claimed.FindStringSubmatch(h); m != nil {
		return m[1]
	}
	return ""
}
