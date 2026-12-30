// Package protocol: the DynamoDB error type and one constructor per error.
package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Namespaces used in __type. The SDKs keep only the part after '#', so the
// namespace is cosmetic for clients, but we send what the real service sends.
const (
	// NSDynamoDB prefixes the errors modeled by DynamoDB and DynamoDB Streams.
	NSDynamoDB = "com.amazonaws.dynamodb.v20120810#"
	// NSCoralService prefixes protocol and authentication errors
	// (observed on the real endpoint).
	NSCoralService = "com.amazon.coral.service#"
	// NSCoralValidate prefixes ValidationException (observed on DynamoDB Local
	// and in AWS documentation examples).
	NSCoralValidate = "com.amazon.coral.validate#"
	// NSCoralAvailability prefixes ThrottlingException and ServiceUnavailable.
	NSCoralAvailability = "com.amazon.coral.availability#"
)

// Error is a DynamoDB error response:
//
//	HTTP <Status>
//	{"__type": "<Type>", <Extra...>, "message": "<Message>"}
//
// The message key is "Message" for the three shapes whose model member is
// capitalised (TransactionCanceledException, TransactionInProgressException,
// IdempotentParameterMismatchException), for SerializationException and for
// AccessDeniedException, and "message" otherwise (Amazon DynamoDB, measured by
// the ExtendDB suite, tests/test_error_message_key.py). It is omitted when
// Message is empty, as the real service does for UnknownOperationException and
// some SerializationExceptions.
type Error struct {
	// Type is the full __type, namespace included, e.g.
	// "com.amazon.coral.validate#ValidationException".
	Type string
	// Message is the human readable message, copied word for word from
	// DynamoDB.
	Message string
	// Status is the HTTP status code.
	Status int
	// Extra holds additional top-level members (Item, CancellationReasons,
	// ThrottlingReasons...). Values must be JSON-marshalable; pass
	// pre-encoded JSON as json.RawMessage.
	Extra map[string]any

	// cause is the error this one was made from (Unwrap), never sent.
	cause error
	// members are, on the error Unmarshal returns for invalid attribute
	// values, the first fault of each member of the request (InvalidMember).
	members []memberFault
	older   bool   // OlderChecks
	faults  int    // InvalidCount
	body    []byte // the body it is about (MemberKeys)
}

type memberFault struct {
	member string
	err    *Error
	raw    []byte // the member's JSON
}

func (f memberFault) untyped() bool {
	var te *types.Error
	return errors.As(f.err, &te) && te.Untyped
}

// nameEntry words the fault of an ExpressionAttributeValues entry as the
// older checks do: always with the entry's name.
func (f memberFault) nameEntry() {
	var te *types.Error
	if errors.As(f.err, &te) && te.Key != "" && te.Code == types.CodeValidation {
		f.err.Message = te.InExpressionValues(te.Key)
	}
}

// legacyMembers hold conditions of the legacy form.
var legacyMembers = map[string]bool{"Expected": true, "KeyConditions": true, "QueryFilter": true, "ScanFilter": true}

// numberUnder makes the fault of a legacy condition's value nested too deep
// that of a malformed number it holds: the service checks the numbers of
// such a value, then its depth (ExtendDB suite,
// tests/test_legacy_filter_nesting.py). In an item, in
// ExpressionAttributeValues or in a PartiQL parameter it does not look below
// the limit.
func (f memberFault) numberUnder() {
	var te *types.Error
	if !legacyMembers[f.member] || !errors.As(f.err, &te) || te.Reason != types.ReasonNesting {
		return
	}
	if n := types.NumberFault(f.raw); n != nil {
		f.err.Message, f.err.cause = n.Message, n
	}
}

// OlderChecks reports whether the service answers the body Unmarshal refused
// with err by its older checks, which are DynamoDB Local's. The service reads
// a request into typed attribute values and checks those; a body it cannot
// read that way goes to the older checks instead: one that holds a value that
// is null or not of exactly one known type, a null attribute name, or 128
// JSON levels or more. They word and order things their own way:
//
//   - members are named with their value ("Value '0' at 'limit'", Select and
//     ReturnConsumedCapacity together, Constraints.Value);
//   - PutItem, UpdateItem and DeleteItem have no prefix;
//   - an invalid value of ExpressionAttributeValues is always named by its
//     entry, and comes before an empty name.
//
// (ExtendDB suite, tests/test_query_value_shapes.py and
// tests/test_request_member_order.py.)
func OlderChecks(err error) bool {
	e, ok := AsError(err)
	return ok && e.older
}

// InvalidCount is the number of members of the request, repeated ones
// included, that hold the invalid values Unmarshal refused with err.
func InvalidCount(err error) int {
	if e, ok := AsError(err); ok {
		return e.faults
	}
	return 0
}

// InvalidMember returns the first invalid attribute value that Unmarshal
// found in a member of the request ("ExpressionAttributeValues", "Item"),
// nil when that member has none. err is the error Unmarshal returned: the
// service looks at the members in its own order, not in the body's.
func InvalidMember(err error, member string) error {
	e, ok := AsError(err)
	if !ok {
		return nil
	}
	for _, f := range e.members {
		if f.member == member {
			return f.err
		}
	}
	return nil
}

// Unwrap returns the *types.Error behind an invalid attribute value found by
// Unmarshal, nil for the other errors.
func (e *Error) Unwrap() error { return e.cause }

// Name returns the error name without namespace, as the SDKs see it.
func (e *Error) Name() string {
	if i := strings.LastIndexByte(e.Type, '#'); i >= 0 {
		return e.Type[i+1:]
	}
	return e.Type
}

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Name()
	}
	return e.Name() + ": " + e.Message
}

// With returns a copy of e with an extra top-level member.
func (e *Error) With(key string, value any) *Error {
	c := *e
	c.Extra = make(map[string]any, len(e.Extra)+1)
	for k, v := range e.Extra {
		c.Extra[k] = v
	}
	c.Extra[key] = value
	return &c
}

// MessageKey returns the JSON key used for the message of this error.
func (e *Error) MessageKey() string {
	switch e.Name() {
	case "TransactionCanceledException", "TransactionInProgressException", "IdempotentParameterMismatchException",
		"SerializationException", "AccessDeniedException":
		return "Message"
	}
	return "message"
}

// MarshalJSON encodes the error body: __type, then Extra in key order, then
// the message. Amazon DynamoDB writes {"__type", "Item", "message"} for a
// ConditionalCheckFailedException and {"__type", "CancellationReasons",
// "Message"} for a TransactionCanceledException (raw bodies measured by the
// ExtendDB suite, tests/test_error_message_key.py, not verified). DynamoDB
// Local writes the second the same way but {"__type", "Message", "Item"}
// for the first (observed); we follow the real service for both.
func (e *Error) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteString(`{"__type":`)
	writeJSONString(&b, e.Type)
	keys := make([]string, 0, len(e.Extra))
	for k := range e.Extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v, err := marshalNoEscape(e.Extra[k])
		if err != nil {
			return nil, err
		}
		b.WriteByte(',')
		writeJSONString(&b, k)
		b.WriteByte(':')
		b.Write(v)
	}
	if e.Message != "" {
		b.WriteByte(',')
		writeJSONString(&b, e.MessageKey())
		b.WriteByte(':')
		writeJSONString(&b, e.Message)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

func writeJSONString(b *bytes.Buffer, s string) {
	v, _ := marshalNoEscape(s)
	b.Write(v)
}

// marshalNoEscape is json.Marshal without HTML escaping (DynamoDB sends
// '<', '>' and '&' as is).
func marshalNoEscape(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte{'\n'}), nil
}

// AsError returns the *Error in err's chain, if any.
func AsError(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}

// IsError reports whether err's chain holds an *Error with the given name
// (without namespace), e.g. IsError(err, "ResourceNotFoundException").
func IsError(err error, name string) bool {
	e, ok := AsError(err)
	return ok && e.Name() == name
}

func newError(ns, name string, status int, msg, def string) *Error {
	if msg == "" {
		msg = def
	}
	return &Error{Type: ns + name, Message: msg, Status: status}
}

func ddb(name, msg, def string) *Error {
	return newError(NSDynamoDB, name, http.StatusBadRequest, msg, def)
}

// Each constructor takes the message to send; an empty msg selects a
// default. Defaults stated as observed (real endpoint or DynamoDB Local)
// were seen on the wire; the others are placeholders written from memory of
// the AWS documentation and not verified. Operations should always pass the
// precise message DynamoDB uses in context.

// NewValidationException returns a ValidationException (400).
func NewValidationException(msg string) *Error {
	return newError(NSCoralValidate, "ValidationException", http.StatusBadRequest, msg, "Validation error")
}

// NewSerializationException returns a SerializationException (400). The real
// service sends no message for malformed JSON: pass "" and no default is
// used.
func NewSerializationException(msg string) *Error {
	return &Error{Type: NSCoralService + "SerializationException", Message: msg, Status: http.StatusBadRequest}
}

// NewUnknownOperationException returns an UnknownOperationException (400)
// without message, as observed on the real endpoint.
func NewUnknownOperationException() *Error {
	return &Error{Type: NSCoralService + "UnknownOperationException", Status: http.StatusBadRequest}
}

// NewAccessDeniedException returns an AccessDeniedException (400).
func NewAccessDeniedException(msg string) *Error {
	return newError(NSCoralService, "AccessDeniedException", http.StatusBadRequest, msg, "Access denied")
}

// NewMissingAuthenticationTokenException returns a
// MissingAuthenticationTokenException (400); default message observed on the
// real DynamoDB endpoint.
func NewMissingAuthenticationTokenException(msg string) *Error {
	return newError(NSCoralService, "MissingAuthenticationTokenException", http.StatusBadRequest, msg, "Request is missing Authentication Token")
}

// NewUnrecognizedClientException returns an UnrecognizedClientException
// (400); default message observed on the real endpoint.
func NewUnrecognizedClientException(msg string) *Error {
	return newError(NSCoralService, "UnrecognizedClientException", http.StatusBadRequest, msg, "The security token included in the request is invalid.")
}

// NewInvalidSignatureException returns an InvalidSignatureException (400).
func NewInvalidSignatureException(msg string) *Error {
	return newError(NSCoralService, "InvalidSignatureException", http.StatusBadRequest, msg,
		"The request signature we calculated does not match the signature you provided. Check your AWS Secret Access Key and signing method. Consult the service documentation for details.")
}

// NewIncompleteSignatureException returns an IncompleteSignatureException
// (400).
func NewIncompleteSignatureException(msg string) *Error {
	return newError(NSCoralService, "IncompleteSignatureException", http.StatusBadRequest, msg, "The request signature does not conform to AWS standards.")
}

// NewInternalFailure returns an InternalFailure (500), the generic coral
// failure.
func NewInternalFailure(msg string) *Error {
	return newError(NSCoralService, "InternalFailure", http.StatusInternalServerError, msg,
		"The request processing has failed because of an unknown error, exception or failure.")
}

// NewThrottlingException returns a ThrottlingException (400), used for
// control plane rate limits.
func NewThrottlingException(msg string) *Error {
	return newError(NSCoralAvailability, "ThrottlingException", http.StatusBadRequest, msg, "Rate of requests exceeds the allowed throughput.")
}

// NewServiceUnavailable returns ServiceUnavailable (503).
func NewServiceUnavailable(msg string) *Error {
	return newError(NSCoralAvailability, "ServiceUnavailable", http.StatusServiceUnavailable, msg, "Service unavailable")
}

// NewInternalServerError returns InternalServerError (500).
func NewInternalServerError(msg string) *Error {
	return newError(NSDynamoDB, "InternalServerError", http.StatusInternalServerError, msg, "Internal server error")
}

// NewResourceNotFoundException returns ResourceNotFoundException (400).
// DynamoDB uses "Requested resource not found" for data plane operations and
// "Requested resource not found: Table: <name> not found" for DescribeTable.
func NewResourceNotFoundException(msg string) *Error {
	return ddb("ResourceNotFoundException", msg, "Requested resource not found")
}

// NewResourceInUseException returns ResourceInUseException (400).
func NewResourceInUseException(msg string) *Error {
	return ddb("ResourceInUseException", msg, "The resource which you are attempting to change is in use.")
}

// MsgConditionalCheckFailed is the message of ConditionalCheckFailedException.
const MsgConditionalCheckFailed = "The conditional request failed"

// NewConditionalCheckFailedException returns ConditionalCheckFailedException
// (400). item is the old item when ReturnValuesOnConditionCheckFailure is
// ALL_OLD (its DynamoDB JSON encoding, e.g. a json.RawMessage); nil omits it.
func NewConditionalCheckFailedException(msg string, item any) *Error {
	e := ddb("ConditionalCheckFailedException", msg, MsgConditionalCheckFailed)
	if item != nil {
		e.Extra = map[string]any{"Item": item}
	}
	return e
}

// NewProvisionedThroughputExceededException returns
// ProvisionedThroughputExceededException (400). Retryable by the SDKs.
func NewProvisionedThroughputExceededException(msg string) *Error {
	return ddb("ProvisionedThroughputExceededException", msg,
		"The level of configured provisioned throughput for the table was exceeded. Consider increasing your provisioning level with the UpdateTable API.")
}

// NewRequestLimitExceeded returns RequestLimitExceeded (400).
func NewRequestLimitExceeded(msg string) *Error {
	return ddb("RequestLimitExceeded", msg,
		"Throughput exceeds the current throughput limit for your account. Please contact AWS Support at https://aws.amazon.com/support request a limit increase")
}

// CancellationReason is one entry of TransactionCanceledException's
// CancellationReasons, in the order of the transaction's items. Code is
// "None" for items that did not cause the cancellation.
//
// Members are encoded as Code, Item, Message: the order Amazon DynamoDB
// writes (measured by the ExtendDB suite, not verified; DynamoDB Local
// writes Item first).
type CancellationReason struct {
	Code string `json:"Code"`
	// Item is the old item (DynamoDB JSON) when requested; nil omits it.
	Item    any    `json:"Item,omitempty"`
	Message string `json:"Message,omitempty"`
}

// NewTransactionCanceledException returns TransactionCanceledException (400)
// with the message DynamoDB builds from the reason codes:
// "Transaction cancelled, please refer cancellation reasons for specific
// reasons [ConditionalCheckFailed, None]".
func NewTransactionCanceledException(reasons []CancellationReason) *Error {
	codes := make([]string, len(reasons))
	for i, r := range reasons {
		codes[i] = r.Code
	}
	e := ddb("TransactionCanceledException",
		"Transaction cancelled, please refer cancellation reasons for specific reasons ["+strings.Join(codes, ", ")+"]", "")
	if reasons == nil {
		reasons = []CancellationReason{}
	}
	e.Extra = map[string]any{"CancellationReasons": reasons}
	return e
}

// NewTransactionConflictException returns TransactionConflictException (400).
func NewTransactionConflictException(msg string) *Error {
	return ddb("TransactionConflictException", msg, "Transaction is ongoing for the item")
}

// NewTransactionInProgressException returns TransactionInProgressException
// (400).
func NewTransactionInProgressException(msg string) *Error {
	return ddb("TransactionInProgressException", msg, "Transaction is in progress")
}

// NewIdempotentParameterMismatchException returns
// IdempotentParameterMismatchException (400). DynamoDB Local sends an empty
// message; the default here is ours.
func NewIdempotentParameterMismatchException(msg string) *Error {
	return ddb("IdempotentParameterMismatchException", msg,
		"The request uses the same client token as a previous, but non-identical request.")
}

// NewItemCollectionSizeLimitExceededException returns
// ItemCollectionSizeLimitExceededException (400).
func NewItemCollectionSizeLimitExceededException(msg string) *Error {
	return ddb("ItemCollectionSizeLimitExceededException", msg, "Collection size exceeded.")
}

// NewLimitExceededException returns LimitExceededException (400).
func NewLimitExceededException(msg string) *Error {
	return ddb("LimitExceededException", msg, "Too many operations for a given subscriber.")
}

// NewExpiredIteratorException returns ExpiredIteratorException (400,
// DynamoDB Streams).
func NewExpiredIteratorException(msg string) *Error {
	return ddb("ExpiredIteratorException", msg, "Iterator expired. The iterator was created over 15 minutes ago.")
}

// NewTrimmedDataAccessException returns TrimmedDataAccessException (400,
// DynamoDB Streams).
func NewTrimmedDataAccessException(msg string) *Error {
	return ddb("TrimmedDataAccessException", msg, "The operation attempted to read past the oldest stream record in a shard.")
}

// NewBackupNotFoundException returns BackupNotFoundException (400).
func NewBackupNotFoundException(msg string) *Error {
	return ddb("BackupNotFoundException", msg, "Backup not found")
}

// NewBackupInUseException returns BackupInUseException (400).
func NewBackupInUseException(msg string) *Error {
	return ddb("BackupInUseException", msg, "Backup is in use")
}

// NewTableNotFoundException returns TableNotFoundException (400).
func NewTableNotFoundException(msg string) *Error {
	return ddb("TableNotFoundException", msg, "Table not found")
}

// NewTableAlreadyExistsException returns TableAlreadyExistsException (400).
func NewTableAlreadyExistsException(msg string) *Error {
	return ddb("TableAlreadyExistsException", msg, "Table already exists")
}

// NewTableInUseException returns TableInUseException (400).
func NewTableInUseException(msg string) *Error {
	return ddb("TableInUseException", msg, "Table is in use")
}

// NewPointInTimeRecoveryUnavailableException returns
// PointInTimeRecoveryUnavailableException (400).
func NewPointInTimeRecoveryUnavailableException(msg string) *Error {
	return ddb("PointInTimeRecoveryUnavailableException", msg, "Point in time recovery is not enabled for the table")
}

// NewContinuousBackupsUnavailableException returns
// ContinuousBackupsUnavailableException (400).
func NewContinuousBackupsUnavailableException(msg string) *Error {
	return ddb("ContinuousBackupsUnavailableException", msg, "Continuous backups are not available")
}

// NewInvalidRestoreTimeException returns InvalidRestoreTimeException (400).
func NewInvalidRestoreTimeException(msg string) *Error {
	return ddb("InvalidRestoreTimeException", msg, "Invalid restore time")
}

// NewGlobalTableNotFoundException returns GlobalTableNotFoundException (400).
func NewGlobalTableNotFoundException(msg string) *Error {
	return ddb("GlobalTableNotFoundException", msg, "Global table not found")
}

// NewGlobalTableAlreadyExistsException returns
// GlobalTableAlreadyExistsException (400).
func NewGlobalTableAlreadyExistsException(msg string) *Error {
	return ddb("GlobalTableAlreadyExistsException", msg, "Global table already exists")
}

// NewReplicaNotFoundException returns ReplicaNotFoundException (400).
func NewReplicaNotFoundException(msg string) *Error {
	return ddb("ReplicaNotFoundException", msg, "Replica not found")
}

// NewReplicaAlreadyExistsException returns ReplicaAlreadyExistsException
// (400).
func NewReplicaAlreadyExistsException(msg string) *Error {
	return ddb("ReplicaAlreadyExistsException", msg, "Replica already exists")
}

// NewIndexNotFoundException returns IndexNotFoundException (400).
func NewIndexNotFoundException(msg string) *Error {
	return ddb("IndexNotFoundException", msg, "Index not found")
}

// NewExportNotFoundException returns ExportNotFoundException (400).
func NewExportNotFoundException(msg string) *Error {
	return ddb("ExportNotFoundException", msg, "Export not found")
}

// NewExportConflictException returns ExportConflictException (400).
func NewExportConflictException(msg string) *Error {
	return ddb("ExportConflictException", msg, "Export conflict")
}

// NewInvalidExportTimeException returns InvalidExportTimeException (400).
func NewInvalidExportTimeException(msg string) *Error {
	return ddb("InvalidExportTimeException", msg, "Invalid export time")
}

// NewImportNotFoundException returns ImportNotFoundException (400).
func NewImportNotFoundException(msg string) *Error {
	return ddb("ImportNotFoundException", msg, "Import not found")
}

// NewImportConflictException returns ImportConflictException (400).
func NewImportConflictException(msg string) *Error {
	return ddb("ImportConflictException", msg, "Import conflict")
}

// NewDuplicateItemException returns DuplicateItemException (400, PartiQL).
func NewDuplicateItemException(msg string) *Error {
	return ddb("DuplicateItemException", msg, "Duplicate primary key exists in table")
}

// NewPolicyNotFoundException returns PolicyNotFoundException (400).
func NewPolicyNotFoundException(msg string) *Error {
	return ddb("PolicyNotFoundException", msg, "Resource-based policy not found")
}

// NewReplicatedWriteConflictException returns
// ReplicatedWriteConflictException (400).
func NewReplicatedWriteConflictException(msg string) *Error {
	return ddb("ReplicatedWriteConflictException", msg, "Replicated write conflict")
}
