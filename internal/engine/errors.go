package engine

import (
	"errors"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of the item operations, word for word from DynamoDB Local
// (testdata/oracle_items.json).
const (
	MsgInvalidReturnValues   = "Return values set to invalid value"
	MsgPutItemNull           = "Item to put in PutItem cannot be null"
	MsgNullKey               = "Cannot have null key for GetItem, DeleteItem, or UpdateItem"
	MsgNamesWithoutExpr      = "ExpressionAttributeNames can only be specified when using expressions"
	MsgValuesWithoutCond     = "ExpressionAttributeValues can only be specified when using expressions: ConditionExpression is null"
	MsgValuesWithoutUpdate   = "ExpressionAttributeValues can only be specified when using expressions: UpdateExpression and ConditionExpression are null"
	MsgDuplicateAttr         = "Cannot have two attributes with the same name"
	MsgCondOpWithoutExpected = "ConditionalOperator cannot be used without Filter or Expected"
	MsgLegacyTypeMismatch    = "Type mismatch for attribute to update"
)

// clientError turns the validation errors of the pure packages into the
// protocol errors sent to the client.
func clientError(err error) error {
	if err == nil {
		return nil
	}
	var te *types.Error
	if errors.As(err, &te) {
		if te.Code == types.CodeSerialization {
			return protocol.NewSerializationException(te.ClientMessage())
		}
		return protocol.NewValidationException(te.ClientMessage())
	}
	var ee *expr.Error
	if errors.As(err, &ee) {
		return protocol.NewValidationException(ee.Message)
	}
	return err
}

func validation(msg string) error { return protocol.NewValidationException(msg) }

// mixingError is DynamoDB's message for a request that mixes legacy and
// expression parameters (each list in DynamoDB's order).
func mixingError(legacy, exprs []string) error {
	return validation("Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {" +
		join(legacy) + "} Expression parameters: {" + join(exprs) + "}")
}

func join(s []string) string {
	out := ""
	for i, x := range s {
		if i > 0 {
			out += ", "
		}
		out += x
	}
	return out
}
