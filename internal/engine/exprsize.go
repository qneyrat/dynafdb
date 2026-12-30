package engine

import "github.com/qneyrat/dynafdb/internal/expr"

// Size limits of the expressions (request.go, package txn), measured on the
// service by the ExtendDB suite. Order: ExpressionAttributeValues sized as an
// item (expr.MaxValuesSize) right after the placeholder maps are validated,
// before any expression is parsed; then each expression, once parsed, with
// its placeholders resolved (expr.MaxResolvedSize); unused placeholders come
// after, and the 400 KB of an update statement after the table lookup.
const (
	MsgConditionTooLarge = "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;"
	MsgUpdateTooLarge    = "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;"
)

// CheckValuesSize refuses ExpressionAttributeValues larger than
// expr.MaxValuesSize (MsgValuesTooLarge).
func CheckValuesSize(env *expr.Env) error {
	if env.ValuesSize() > expr.MaxValuesSize {
		return validation(MsgValuesTooLarge)
	}
	return nil
}

// CheckResolvedSize refuses a parsed expression whose resolved size is over
// expr.MaxResolvedSize, with msg (MsgConditionTooLarge or MsgUpdateTooLarge).
func CheckResolvedSize(env *expr.Env, text, msg string) error {
	if env.ResolvedSize(text) > expr.MaxResolvedSize {
		return validation(msg)
	}
	return nil
}
