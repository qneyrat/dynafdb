package engine

import "context"

// Support for several cells (package placement, P6).

type validateOnlyKey struct{}

// WithValidateOnly marks ctx so that BatchWriteItem and BatchGetItem stop
// once the request is validated (every check that DynamoDB runs before
// reading or writing anything: names, counts, table existence, keys
// against the schemas, items) and answer an empty output instead of
// running. Package placement splits a batch whose tables live in several
// cells: it first validates every part, and runs them only when all are
// valid, so that a ValidationException never comes back after another
// cell has applied writes.
func WithValidateOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, validateOnlyKey{}, true)
}

// ValidateOnly reports whether ctx carries WithValidateOnly.
func ValidateOnly(ctx context.Context) bool {
	v, _ := ctx.Value(validateOnlyKey{}).(bool)
	return v
}
