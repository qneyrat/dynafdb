package txn

import (
	"fmt"
	"strings"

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
	MsgResponseTooLarge   = "Payload in response is too large.%d"
	MsgGetTableNameNull   = "Requested resource not found"
	MsgGetKeyNull         = "Get Condition for key not in key list"
	MsgConditionFailed    = "The conditional request failed"
	MsgCheckFailed        = "The conditional request failed." // ConditionCheck, with a period
	MsgTransactionOngoing = "Transaction is ongoing for the item"
	msgIndexKeyTypePrefix = "One or more parameter values were invalid: Type mismatch for Index Key "
	msgKeyUpdatePrefix    = "One or more parameter values were invalid: Cannot update attribute "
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

func tokenTooLong(token string) error {
	return validationf("Value %s at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to %d", token, MaxTokenLength)
}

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

func isKeyUpdateError(err error) (string, bool) {
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "ValidationException" || !strings.HasPrefix(pe.Message, msgKeyUpdatePrefix) {
		return "", false
	}
	return pe.Message, true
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
