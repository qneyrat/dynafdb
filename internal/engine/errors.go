package engine

import (
	"errors"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of the item operations: the service's where the ExtendDB suite
// measured it, DynamoDB Local's (testdata/oracle_items.json) otherwise.
const (
	MsgReturnValuesPut       = "ReturnValues can only be ALL_OLD or NONE"
	MsgReturnValuesEnum      = protocol.ValidationErrorPrefix + "Failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATE_NEW, NONE]"
	MsgPutItemNull           = "Item to put in PutItem cannot be null"
	MsgNullKey               = "Cannot have null key for GetItem, DeleteItem, or UpdateItem"
	MsgNamesWithoutExpr      = "ExpressionAttributeNames can only be specified when using expressions"
	MsgValuesWithoutExpr     = "ExpressionAttributeValues can only be specified when using expressions"
	MsgDuplicateAttr         = "One or more parameter values were invalid: Duplicate value in attribute name: " // the service says "Duplicate" (Alternator suite, test_item.py), the other words are not verified
	MsgCondOpWithoutExpected = "ConditionalOperator cannot be used without Filter or Expected"
	MsgLegacyTypeMismatch    = "Type mismatch for attribute to update"
)

// clientError turns the validation errors of the pure packages into the
// protocol errors sent to the client.
func clientError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := protocol.AsError(err); ok {
		return err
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
