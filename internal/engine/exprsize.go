package engine

import "github.com/qneyrat/dynafdb/internal/expr"

// Size limits of the expressions of PutItem, UpdateItem, DeleteItem and the
// members of TransactWriteItems, observed on DynamoDB Local (Query and Scan
// have theirs in query.go and scan.go). Order: ExpressionAttributeValues
// sized as an item (expr.MaxValuesSize) right after the placeholder maps are
// validated, before any expression is parsed; then each expression, once
// parsed, with its placeholders resolved (expr.MaxResolvedSize): the
// UpdateExpression (before its 400 KB statement limit), then the
// ConditionExpression; unused placeholders come after. The ExtendDB suite
// measured the same limits on Amazon DynamoDB, which wraps the standalone
// messages in "1 validation error detected: " (not verified; we send
// Local's text).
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
