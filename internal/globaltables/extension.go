package globaltables

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Extension points of the inter-region API for the MREC replicator
// (package mrec): more operations under PathPrefix, signed and verified
// like the control plane's, and calls to the peers with a longer bound
// than the control plane's one second.

// InternalHandler serves one extra inter-region operation: caller is the
// verified region of the request, body its JSON body; the result is sent
// as JSON. An error made by NewPeerError is sent as is (status, code,
// message), a protocol error with its name, anything else as a 500.
type InternalHandler func(ctx context.Context, caller string, body []byte) (any, error)

var extraOps sync.Map // *Service -> *opTable

type opTable struct {
	mu  sync.RWMutex
	ops map[string]InternalHandler
}

// HandleInternal registers h as the inter-region operation op (an
// operation of the control plane cannot be replaced).
func (s *Service) HandleInternal(op string, h InternalHandler) error {
	switch op {
	case opDescribe, opCreateReplica, opDeleteReplica, opPutState, opRemoveRegion, opRefresh, opUpdateTable:
		return errors.New("globaltables: operation " + op + " is the control plane's")
	}
	v, _ := extraOps.LoadOrStore(s, &opTable{ops: map[string]InternalHandler{}})
	t := v.(*opTable)
	t.mu.Lock()
	t.ops[op] = h
	t.mu.Unlock()
	return nil
}

func (s *Service) internalHandler(op string) InternalHandler {
	v, ok := extraOps.Load(s)
	if !ok {
		return nil
	}
	t := v.(*opTable)
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.ops[op]
}

// CallPeer runs the inter-region operation op on region with req as JSON
// body and decodes the answer into out (may be nil), within timeout. A
// peer's error answer is a *PeerError.
func (s *Service) CallPeer(ctx context.Context, region, op string, req, out any, timeout time.Duration) error {
	err := s.peers.callWithin(ctx, region, op, req, out, timeout)
	var pe *peerError
	if errors.As(err, &pe) {
		return &PeerError{Status: pe.Status, Code: pe.Code, Message: pe.Message}
	}
	return err
}

// PeerError is an error answered by a peer region.
type PeerError struct {
	Status  int
	Code    string
	Message string
}

func (e *PeerError) Error() string { return "peer: " + e.Code + ": " + e.Message }

// NewPeerError is an error an InternalHandler returns to send status,
// code and message to the caller.
func NewPeerError(status int, code, message string) error {
	return &peerError{Status: status, Code: code, Message: message}
}
