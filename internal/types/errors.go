// Validation errors of attribute values, items and keys, with DynamoDB's
// wording. The observed messages and where they appear are listed in doc.go.

package types

import (
	"encoding/base64"
	"fmt"
	"strings"
)

// Error codes carried by *Error.
const (
	CodeValidation    = "ValidationException"
	CodeSerialization = "SerializationException"
)

// DynamoDB validation messages, word for word (DynamoDB Local, see doc.go).
const (
	MsgEmptyValue    = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
	MsgMultipleTypes = "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes"
	MsgNullNotTrue   = "One or more parameter values were invalid: Null attribute value types must have the value of true"
	MsgEmptySS       = "One or more parameter values were invalid: An string set  may not be empty"
	MsgEmptyNS       = "One or more parameter values were invalid: An number set  may not be empty"
	MsgEmptyBS       = "One or more parameter values were invalid: Binary sets should not be empty"
	MsgDuplicatesNS  = "Input collection contains duplicates"
	MsgNullSSMember  = "One or more parameter values were invalid: An string set may not have a null string as a member"
	MsgNullNSMember  = "One or more parameter values were invalid: Numeric sets may not contain null"
	MsgNesting       = "Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit"
	MsgNestingShort  = "Nesting Levels have exceeded supported limits"
	MsgEmptyName     = "Empty attribute name"
	MsgNameTooLarge  = "Attribute name is too large, must be less than 65536 bytes"
	MsgNullValue     = "The supplied Item contains a null AttributeValue"
	MsgItemTooLarge  = "Item size has exceeded the maximum allowed size"
	// MsgUpdateItemTooLarge is MsgItemTooLarge's counterpart for UpdateItem
	// (UpdateExpression or AttributeUpdates growing the item past 400 KB).
	MsgUpdateItemTooLarge = "Item size to update has exceeded the maximum allowed size"
	MsgHashKeyTooLarge    = "One or more parameter values were invalid: Size of hashkey has exceeded the maximum size limit of2048 bytes"
	MsgRangeKeyTooLarge   = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of1024 bytes"

	// Secondary index keys in a written item (checked by package index and
	// engine.IndexKeyMismatch). MsgIndexKeyEmptyPut is followed by
	// "IndexName: <index>, IndexKey: <attribute>".
	MsgIndexKeyTooLarge    = "One or more parameter values were invalid: Size limit exceeded"
	MsgIndexKeyEmptyPut    = "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty string value. "
	MsgIndexKeyEmptyUpdate = "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value."
	// MsgIndexKeyComputed is an update that gives an index key a value of
	// another type taken from the item.
	MsgIndexKeyComputed = "The update expression attempted to update the secondary index key to unsupported type"
	// MsgKeySchema is a Key without the attributes of the key schema.
	MsgKeySchema = "The provided key element does not match the schema"

	msgIndexKeyType = "One or more parameter values were invalid: Type mismatch for Index Key %s Expected: %s Actual: %s IndexName: %s"
	msgKeyMissing   = "One or more parameter values were invalid: Missing the key %s in the item"
	msgKeyType      = "One or more parameter values were invalid: Type mismatch for key %s expected: %s actual: %s"
	msgDuplicatesBS = "One or more parameter values were invalid: Input collection %sof type BS contains duplicates." // no space, as on the service
	msgDuplicatesSS = "One or more parameter values were invalid: Input collection %s contains duplicates."
	msgKeyEmptyS    = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: "
	msgKeyEmptyB    = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty binary value. Key: "
)

// Reason classifies an *Error so callers can react without parsing messages.
type Reason uint8

// Reasons of *Error.
const (
	ReasonEmptyValue      Reason = iota + 1 // no data type set
	ReasonMultipleTypes                     // more than one data type set
	ReasonNullNotTrue                       // {"NULL": false}
	ReasonEmptySet                          // SS, NS or BS with no element
	ReasonDuplicates                        // SS, NS or BS with equal elements
	ReasonNullSetMember                     // null element in SS or NS (BS reports ReasonSyntax)
	ReasonNumber                            // N or NS element rejected by number.Parse
	ReasonNesting                           // too many nested L and M
	ReasonEmptyName                         // "" as an item attribute name or map key
	ReasonNameTooLarge                      // an item attribute name or map key over MaxAttributeName
	ReasonNullValue                         // JSON null in place of an attribute value
	ReasonSyntax                            // malformed JSON, wrong JSON type, invalid base64 (SerializationException)
	ReasonKeyCount                          // Key has more or fewer attributes than the key schema
	ReasonKeyMissing                        // a key attribute is absent
	ReasonKeyInvalidType                    // a key attribute is not S, N or B
	ReasonKeyTypeMismatch                   // a key attribute has another scalar type than declared
	ReasonKeyEmpty                          // a key attribute is an empty string or binary
	ReasonKeyTooLarge                       // a partition key over 2048 bytes or a sort key over 1024
	ReasonIndexKeyType                      // a secondary index key has another type than declared
	ReasonItemTooLarge                      // an item over MaxItemSize (MsgItemTooLarge or MsgUpdateItemTooLarge)
)

// Error is a validation error. Message is DynamoDB's text when the value sits
// in an Item or a Key; see InExpressionValues for ExpressionAttributeValues.
type Error struct {
	Code    string // CodeValidation or CodeSerialization
	Reason  Reason
	Message string
	// Name is the attribute or map key concerned, when DynamoDB names it
	// (ReasonNullValue inside an item or a map, key errors). It is "" otherwise.
	Name string
	// Key is the ExpressionAttributeValues entry (":v") holding the faulty
	// value when it was decoded through Values, "" otherwise.
	Key string
	// NotANumber is set (with ReasonNumber) for a string that is not a
	// number, unlike one with too many digits or out of range.
	NotANumber bool
	// Untyped is set when a value decoded with the faulty one (another entry
	// of the item or of the map, or this one) does not have exactly one data
	// type: null, no type, several, or an unknown one. The service then
	// answers such a request with older checks (protocol.OlderChecks).
	Untyped bool
	// inValues is Message as InExpressionValues words it, when it differs (a
	// string that is not a number).
	inValues string
}

func (e *Error) Error() string { return e.Message }

// InExpressionValues returns the message DynamoDB gives when the faulty value
// is the ExpressionAttributeValues entry named key (":v").
func (e *Error) InExpressionValues(key string) string {
	msg := e.Message
	if e.inValues != "" {
		msg = e.inValues
	}
	return "ExpressionAttributeValues contains invalid value: " + msg + " for key " + key
}

// ClientMessage returns the text to send to the client. For an error found
// in a Values entry, a value without a type of its own (Untyped), or nested
// too deep, is named by its entry (InExpressionValues); a number or a set it
// refuses is not. PutItem, UpdateItem and DeleteItem do not name a nesting
// fault either (package engine, request.go).
func (e *Error) ClientMessage() string {
	if e.Key == "" {
		return e.Message
	}
	if e.Untyped {
		return e.InExpressionValues(e.Key)
	}
	switch e.Reason {
	case ReasonNumber, ReasonEmptySet, ReasonDuplicates, ReasonNullSetMember:
		return e.Message
	}
	return e.InExpressionValues(e.Key)
}

func validationErr(r Reason, msg string) *Error {
	return &Error{Code: CodeValidation, Reason: r, Message: msg}
}

// IndexKeyTypeError is the error of key attribute name of index, declared
// want, written as got.
func IndexKeyTypeError(name string, want, got Kind, index string) *Error {
	return &Error{Code: CodeValidation, Reason: ReasonIndexKeyType, Message: fmt.Sprintf(msgIndexKeyType, name, want, got, index), Name: name}
}

func syntaxErr(msg string) *Error {
	return &Error{Code: CodeSerialization, Reason: ReasonSyntax, Message: msg}
}

func nullValueErr(name string, named bool) *Error {
	if !named {
		return validationErr(ReasonNullValue, MsgNullValue)
	}
	return &Error{Code: CodeValidation, Reason: ReasonNullValue, Message: MsgNullValue + ": " + name + " is null", Name: name}
}

// duplicatesSSErr formats the list like Java's List.toString, nulls included.
func duplicatesSSErr(elems []wstr) *Error {
	var b strings.Builder
	b.WriteByte('[')
	for i, e := range elems {
		if i > 0 {
			b.WriteString(", ")
		}
		if e.null {
			b.WriteString("null")
		} else {
			b.WriteString(e.s)
		}
	}
	b.WriteByte(']')
	return validationErr(ReasonDuplicates, strings.Replace(msgDuplicatesSS, "%s", b.String(), 1))
}

// duplicatesBSErr lists the elements in base64.
func duplicatesBSErr(elems [][]byte) *Error {
	list := make([]string, len(elems))
	for i, e := range elems {
		list[i] = base64.StdEncoding.EncodeToString(e)
	}
	return validationErr(ReasonDuplicates, strings.Replace(msgDuplicatesBS, "%s", "["+strings.Join(list, ", ")+"]", 1))
}
