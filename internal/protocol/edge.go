package protocol

import (
	"context"
	"net/http"
	"sync/atomic"
)

// Edge is what a server applies to the requests it receives over HTTP, on
// top of authentication. The servers a front dispatches to do not use it.
type Edge struct {
	// MaxInflightBytes bounds the request bodies held at once, all
	// requests together: over it a request is answered 503
	// ServiceUnavailable (the SDKs retry) before its body is read. A body
	// counts for its Content-Length, or for MaxBodyBytes when it has none.
	// 0 is no bound.
	MaxInflightBytes int64
	// Audit, when set, is called at the end of every request that named a
	// known operation, refused ones included. It must not keep the Request.
	Audit func(AuditEvent)
}

// AuditEvent is one finished request.
type AuditEvent struct {
	// Request has no Body when the request was refused on its headers, and
	// no Principal when it was not authenticated.
	Request   *Request
	Status    int
	ErrorType string // error name without namespace, empty on success
}

// maxUnauthenticatedBody is the largest body read for a request whose
// headers already refuse it (only to report a syntax error first, as
// DynamoDB does).
const maxUnauthenticatedBody = 64 << 10

// HeaderVerifier is an Authenticator that can refuse a request on its
// headers: the server then does not read the body of a request that cannot
// be authenticated, past maxUnauthenticatedBody.
type HeaderVerifier interface {
	VerifyHeaders(ctx context.Context, r *http.Request) error
}

// byteBudget counts the bytes held.
type byteBudget struct{ used atomic.Int64 }

func (b *byteBudget) take(n, limit int64) bool {
	if limit <= 0 {
		return true
	}
	if b.used.Add(n) > limit {
		b.used.Add(-n)
		return false
	}
	return true
}

func (b *byteBudget) release(n, limit int64) {
	if limit > 0 {
		b.used.Add(-n)
	}
}
