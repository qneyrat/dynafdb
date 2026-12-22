package server

import (
	"context"
	"fmt"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Dispatch runs the handler of req.Target (interceptors included) without
// the HTTP layer: no body reading, syntax check, authentication nor
// request metrics, which the caller has done. Package placement calls it
// on the Server of the cell a request is routed to. A successful result is
// the encoded JSON body ([]byte); an unknown target is
// UnknownOperationException.
func (s *Server) Dispatch(ctx context.Context, req *protocol.Request) (any, error) {
	h, ok := s.Proto.Handler(req.Target)
	if !ok {
		return nil, protocol.NewUnknownOperationException()
	}
	return h(protocol.WithRequest(ctx, req), req)
}

// NewAuthenticator returns the authenticator of an auth mode as New builds
// it (nil for AuthNone), for a front that authenticates once for several
// Servers (package placement). store holds the access keys of AuthSigV4.
func NewAuthenticator(mode string, store sigv4.CredentialStore, region string) (protocol.Authenticator, error) {
	switch mode {
	case "", AuthNone:
		return nil, nil
	case AuthSigned:
		return signedAnyKey{}, nil
	case AuthSigV4:
		if store == nil {
			return nil, fmt.Errorf("server: auth %s needs a credential store", mode)
		}
		return &sigv4.Verifier{Store: store, Region: region}, nil
	}
	return nil, fmt.Errorf("server: unknown auth mode %q", mode)
}
