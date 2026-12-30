package txn

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of the transaction operations, word for word from DynamoDB Local
// (testdata/gen_oracle.py, testdata/oracle_txn.json) unless noted.
const (
	MsgItemsNull          = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	MsgItemsEmpty         = "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
	MsgItemsTooMany       = "Member must have length less than or equal to 100"
	MsgNoAction           = "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"
	MsgSeveralActions     = "TransactItems can only contain one of Check, Put, Update or Delete"
	MsgDuplicateItem      = "Transaction request cannot include multiple operations on one item"
	MsgPayloadTooLarge    = "Transaction payload size cannot exceed 4MB. Payload Size: %d"
	MsgResponseTooLarge   = "Payload in response is too large." // DynamoDB Local appends its own count
	MsgGetTableNameNull   = "Requested resource not found"
	MsgGetKeyNull         = "Get Condition for key not in key list"
	MsgConditionFailed    = "The conditional request failed"
	MsgCheckFailed        = "The conditional request failed." // ConditionCheck, with a period
	MsgTransactionOngoing = "Transaction is ongoing for the item"
	// MsgTokenMismatch is of the ExtendDB suite, measured on Amazon DynamoDB;
	// DynamoDB Local sends an empty message.
	MsgTokenMismatch      = "Specified idempotent token was used with different request parameters within the idempotency window"
	msgIndexKeyTypePrefix = "One or more parameter values were invalid: Type mismatch for Index Key "
	// msgEmptyKeyPrefix starts the errors of an empty key value, of a table
	// or of an index.
	msgEmptyKeyPrefix = "One or more parameter values are not valid. "
)

// Cancellation reason codes.
const (
	CodeNone                   = "None"
	CodeConditionalCheckFailed = "ConditionalCheckFailed"
	CodeValidationError        = "ValidationError"
	CodeTransactionConflict    = "TransactionConflict"
)

func validation(msg string) error { return protocol.NewValidationException(msg) }

func validationf(format string, a ...any) error { return validation(fmt.Sprintf(format, a...)) }

// nullMember is the message of a required member left out:
// "Value null at 'transactItems.1.member.put.tableName' ...".
func nullMember(i int, action, member string) error {
	return validationf("Value null at 'transactItems.%d.member.%s.%s' failed to satisfy constraint: Member must not be null", i+1, action, member)
}

// checkRequestMembers refuses an empty ClientRequestToken (ExtendDB suite,
// tests/test_empty_expression_shapes.py), one of more than 36 characters, and
// the unknown values of the two Return members, ahead of the comparison of
// the token (tests/test_transact_token_return_fields.py).
func checkRequestMembers(in *api.TransactWriteItemsInput) error {
	var c protocol.Constraints
	if in.ClientRequestToken != nil {
		switch n := utf8.RuneCountInString(*in.ClientRequestToken); {
		case n == 0:
			c.At("ClientRequestToken", protocol.MinLength(1))
		case n > MaxTokenLength:
			c.At("ClientRequestToken", protocol.MaxLength(MaxTokenLength))
		}
	}
	engine.AddReturnConstraints(&c, in.ReturnConsumedCapacity, in.ReturnItemCollectionMetrics)
	return c.Err()
}

func mismatch() error { return protocol.NewIdempotentParameterMismatchException(MsgTokenMismatch) }

// badOnFailure is the real service's enum message for
// ReturnValuesOnConditionCheckFailure inside a transaction. DynamoDB Local
// accepts any value there; the wording follows the coral validation
// messages of single-item operations (not verified on the real service).
func badOnFailure(i int, action, v string) error {
	return validationf("1 validation error detected: Value '%s' at 'transactItems.%d.member.%s.returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]", v, i+1, action)
}

// canceled builds TransactionCanceledException from the reasons.
func canceled(reasons []protocol.CancellationReason) *protocol.Error {
	return protocol.NewTransactionCanceledException(reasons)
}

// clientMessage is the message of an error of the key pass.
func clientMessage(err error) string {
	var te *types.Error
	if errors.As(err, &te) {
		return te.ClientMessage()
	}
	if pe, ok := protocol.AsError(err); ok {
		return pe.Message
	}
	return err.Error()
}

// indexKeyReason reports a secondary index key of the wrong type or too
// large in the new item (the index hook's ItemValidator): a ValidationError
// cancellation reason in a transaction. An empty index key stays a
// ValidationException (both observed on DynamoDB Local).
func indexKeyReason(err error) (string, bool) {
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "ValidationException" {
		return "", false
	}
	if pe.Message == types.MsgIndexKeyComputed || pe.Message == types.MsgIndexKeyTooLarge ||
		strings.HasPrefix(pe.Message, msgIndexKeyTypePrefix) {
		return pe.Message, true
	}
	return "", false
}
