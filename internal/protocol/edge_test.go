package protocol

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

type headerAuth struct{ refuse bool }

func (a headerAuth) VerifyHeaders(context.Context, *http.Request) error {
	if a.refuse {
		return &sigv4.Error{Code: sigv4.CodeUnrecognizedClient, Message: sigv4.MsgUnrecognizedClient}
	}
	return nil
}

func (a headerAuth) Verify(ctx context.Context, r *http.Request, _ []byte) (sigv4.Principal, error) {
	return sigv4.Principal{AccessKeyID: "A"}, a.VerifyHeaders(ctx, r)
}

// watched fails the test when it is read.
type watched struct{ read bool }

func (w *watched) Read([]byte) (int, error) { w.read = true; return 0, io.EOF }

func postBody(s *Server, body io.Reader, length int64) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/", body)
	r.ContentLength = length
	r.Header.Set("Content-Type", ContentTypeAmzJSON)
	r.Header.Set("X-Amz-Target", TargetPrefixDynamoDB+"GetItem")
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestRefusedOnHeadersWithoutReadingTheBody(t *testing.T) {
	var events []AuditEvent
	s := NewServer(Config{Auth: headerAuth{refuse: true}, Edge: Edge{Audit: func(e AuditEvent) { events = append(events, e) }}})
	s.Register(TargetPrefixDynamoDB+"GetItem", func(context.Context, *Request) (any, error) { t.Error("handler ran"); return nil, nil })
	b := &watched{}
	w := postBody(s, b, 1<<20)
	if b.read || w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "UnrecognizedClientException") {
		t.Errorf("read %v, %d %s", b.read, w.Code, w.Body)
	}
	// A small body is checked first, as DynamoDB does.
	if w := postBody(s, strings.NewReader(`{`), 1); !strings.Contains(w.Body.String(), "SerializationException") {
		t.Errorf("small body, bad JSON: %s", w.Body)
	}
	if len(events) != 2 || events[0].ErrorType != "UnrecognizedClientException" || events[0].Request.Authenticated {
		t.Errorf("audit: %+v", events)
	}
}

func TestInflightBudget(t *testing.T) {
	s := NewServer(Config{Auth: headerAuth{}, Edge: Edge{MaxInflightBytes: 10}})
	inside := 0
	s.Register(TargetPrefixDynamoDB+"GetItem", func(context.Context, *Request) (any, error) {
		inside++
		if inside == 1 { // 6 bytes held: 4 more pass, 5 do not
			b := &watched{}
			if w := postBody(s, b, 5); w.Code != http.StatusServiceUnavailable || b.read {
				t.Errorf("over the budget: %d, read %v", w.Code, b.read)
			}
			if w := postBody(s, strings.NewReader(`{ } `), 4); w.Code != http.StatusOK {
				t.Errorf("within the budget: %d %s", w.Code, w.Body)
			}
			if w := postBody(s, strings.NewReader(`{}`), -1); w.Code != http.StatusServiceUnavailable {
				t.Errorf("a body without length must count for the largest one: %d", w.Code)
			}
		}
		return nil, nil
	})
	if w := postBody(s, strings.NewReader(`{    }`), 6); w.Code != http.StatusOK {
		t.Errorf("%d %s", w.Code, w.Body)
	}
	if n := s.inflight.used.Load(); n != 0 {
		t.Errorf("%d bytes never released", n)
	}
}
