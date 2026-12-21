package capacity

import "context"

// Gate admits the requests of a batch operation table by table (package
// throttle implements it; the server puts it in the context of
// BatchGetItem and BatchWriteItem). The engine calls Admit once per table,
// after validating the whole request and before running anything, with an
// estimate of the units of each of the table's requests in order: it runs
// the first n and returns the others in UnprocessedKeys or
// UnprocessedItems. When no table admits anything, the engine returns the
// error of the first table that refused (a throttling error).
type Gate interface {
	Admit(table string, kind Kind, units []float64) (n int, err error)
}

type gateKey struct{}

// WithGate returns a context carrying g.
func WithGate(ctx context.Context, g Gate) context.Context {
	return context.WithValue(ctx, gateKey{}, g)
}

// GateFrom returns the gate of ctx, or nil (everything admitted).
func GateFrom(ctx context.Context) Gate {
	g, _ := ctx.Value(gateKey{}).(Gate)
	return g
}
