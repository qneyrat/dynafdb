package protocol

import "context"

// Direct calls of handlers, for a front that serves several Servers in one
// process (package placement: one Server per cell behind a router). The
// front decodes HTTP, authenticates and records request metrics once, then
// calls the chosen Server's handler with the Request, possibly with a
// rewritten Body (a batch split by cell).

// Handler returns the handler registered for a full target.
func (s *Server) Handler(target string) (Handler, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.handlers[target]
	return h, ok
}

// WithRequest returns ctx carrying req, as ServeHTTP does before it calls a
// handler (RequestFromContext).
func WithRequest(ctx context.Context, req *Request) context.Context {
	return context.WithValue(ctx, ctxKey{}, req)
}
