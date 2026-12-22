package streams

import (
	"context"
	"sync/atomic"
)

// Support for several cells (package placement, P6).

// StartProbe records whether a cell holds the ExclusiveStartStreamArn of a
// ListStreams (see WithStartElsewhere).
type StartProbe struct{ found atomic.Bool }

// Found reports whether the start stream was seen.
func (p *StartProbe) Found() bool { return p.found.Load() }

type startElsewhereKey struct{}

// WithStartElsewhere marks a ListStreams context: the stream named by
// ExclusiveStartStreamArn may live in another cell. The listing then
// starts after that position (table name, then stream label) whether or
// not this cell holds the stream, instead of answering an empty page when
// it does not; p.Found tells whether it does. Package placement merges the
// pages of every cell and answers an empty page, as one cell would, when
// no cell holds the start stream.
func WithStartElsewhere(ctx context.Context, p *StartProbe) context.Context {
	return context.WithValue(ctx, startElsewhereKey{}, p)
}

func startElsewhere(ctx context.Context) *StartProbe {
	p, _ := ctx.Value(startElsewhereKey{}).(*StartProbe)
	return p
}
