package txn

import (
	"context"
	"fmt"
	"time"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Limits of the transaction operations.
const (
	// MaxItems is the largest number of actions of a TransactWriteItems or
	// TransactGetItems.
	MaxItems = 100
	// MaxPayload is the largest TransactWriteItems request payload and
	// TransactGetItems response payload (4 MB), as DynamoDB counts them.
	MaxPayload = 4 * 1024 * 1024
	// MaxTokenLength is the longest ClientRequestToken.
	MaxTokenLength = 36
	// TokenTTL is how long a ClientRequestToken stays bound to its request
	// (DynamoDB: 10 minutes).
	TokenTTL = 10 * time.Minute
	// DefaultMaxAttempts bounds the attempts of one TransactWriteItems
	// (conflicts and other retryable FoundationDB errors). Past it the
	// request is cancelled with TransactionConflict reasons.
	DefaultMaxAttempts = 10
	// Dir is the cell directory holding tokens and markers.
	Dir = "txn"
)

// Executor runs TransactWriteItems and TransactGetItems on an engine.
type Executor struct {
	Engine *engine.Engine
	// MaxAttempts bounds the FoundationDB attempts of one TransactWriteItems
	// (default DefaultMaxAttempts).
	MaxAttempts int
	// Now is the clock of token expiry (default Engine.Now).
	Now func() time.Time

	// space is the raw prefix of the cell's "txn" directory: tokens at
	// keys.TokenKey(space, token), markers at keys.MarkerKey(space, id).
	space []byte
}

// New opens (or creates) the cell's txn directory and returns an executor.
func New(ctx context.Context, e *engine.Engine) (*Executor, error) {
	dir, err := e.DB.Dir(ctx, Dir)
	if err != nil {
		return nil, fmt.Errorf("txn: open directory: %w", err)
	}
	return &Executor{Engine: e, space: append([]byte(nil), dir.Bytes()...)}, nil
}

// DB returns the database of the engine.
func (x *Executor) DB() *fdbx.DB { return x.Engine.DB }

func (x *Executor) now() time.Time {
	if x.Now != nil {
		return x.Now()
	}
	return x.Engine.Now()
}

func (x *Executor) maxAttempts() int {
	if x.MaxAttempts > 0 {
		return x.MaxAttempts
	}
	return DefaultMaxAttempts
}

// TokenKey returns the key of a ClientRequestToken.
func (x *Executor) TokenKey(token string) []byte { return keys.TokenKey(x.space, token) }

// MarkerKey returns the key of the idempotency marker of a request without
// ClientRequestToken.
func (x *Executor) MarkerKey(id string) []byte { return keys.MarkerKey(x.space, []byte(id)) }
