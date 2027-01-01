// Primary key extraction and validation against a key schema, with
// DynamoDB's messages and check order (see doc.go).

package types

import (
	"errors"
	"fmt"
)

// KeyOf returns the primary key attributes of item (partition key, and sort
// key when the schema has one). Values are shared with item, not copied.
// Missing attributes are simply absent from the result.
func KeyOf(item Item, ks KeySchema) Item {
	key := make(Item, 2)
	if v, ok := item[ks.PartitionKey]; ok {
		key[ks.PartitionKey] = v
	}
	if ks.HasSortKey() {
		if v, ok := item[ks.SortKey]; ok {
			key[ks.SortKey] = v
		}
	}
	return key
}

// ValidateKey checks a Key parameter (GetItem, DeleteItem, UpdateItem, ...)
// whose values were already validated by ParseItem. In order: the number of
// attributes must match the schema; then the partition key and then the sort
// key are checked as in ValidateItemKey. An attribute missing, in excess or of
// another type is MsgKeySchema, whatever the attribute: only an item to put
// (ValidateItemKey) has it named (the service, ExtendDB suite,
// tests/test_expression_semantics.py).
func ValidateKey(key Item, ks KeySchema) error {
	want := 1
	if ks.HasSortKey() {
		want = 2
	}
	if len(key) != want {
		return validationErr(ReasonKeyCount, MsgKeySchema)
	}
	return KeySchemaError(ValidateItemKey(key, ks))
}

// KeySchemaError words an error of ValidateItemKey as ValidateKey does
// (BatchWriteItem does so for the items it puts). Another error, or nil, is
// returned as is.
func KeySchemaError(err error) error {
	var e *Error
	if errors.As(err, &e) {
		switch e.Reason {
		case ReasonKeyMissing, ReasonKeyInvalidType, ReasonKeyTypeMismatch:
			return &Error{Code: CodeValidation, Reason: e.Reason, Message: MsgKeySchema, Name: e.Name}
		}
	}
	return err
}

// Largest key attribute values, in bytes (UTF-8 length for S).
const (
	MaxPartitionKeySize = 2048
	MaxSortKeySize      = 1024
)

// ValidateItemKey checks the key attributes of an item written with PutItem
// (other attributes are ignored). For the partition key, then the sort key:
// present, of the declared type, not an empty string or binary, not larger than
// MaxPartitionKeySize (MsgHashKeyTooLarge) or MaxSortKeySize
// (MsgRangeKeyTooLarge).
func ValidateItemKey(item Item, ks KeySchema) error {
	if err := checkKeyAttr(item, ks.PartitionKey, ks.PartitionKind, MaxPartitionKeySize, MsgHashKeyTooLarge); err != nil {
		return err
	}
	if ks.HasSortKey() {
		return checkKeyAttr(item, ks.SortKey, ks.SortKind, MaxSortKeySize, MsgRangeKeyTooLarge)
	}
	return nil
}

// TransactKeyError is the order of a transaction for the primary key in item
// (whole: the Item of a Put, else a Key): the attributes that do not fit the
// key schema, then the empty and the oversized values.
func TransactKeyError(item Item, ks KeySchema, whole bool) error {
	first := ValidateItemKey(item, ks)
	if whole {
		if ks.HasSortKey() {
			sort := checkKeyAttr(item, ks.SortKey, ks.SortKind, MaxSortKeySize, MsgRangeKeyTooLarge)
			if !IsKeySchemaFault(first) && IsKeySchemaFault(sort) {
				return sort
			}
		}
		return first
	}
	if err := ValidateKey(item, ks); IsKeySchemaFault(err) {
		return err
	}
	if err := TransactKeyError(item, ks, true); err != nil {
		return KeySchemaError(err)
	}
	return nil
}

// IsKeySchemaFault reports a key that does not fit the key schema: an
// attribute too many, missing or of another type. An empty or an oversized
// value is another fault.
func IsKeySchemaFault(err error) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	switch e.Reason {
	case ReasonKeyCount, ReasonKeyMissing, ReasonKeyInvalidType, ReasonKeyTypeMismatch:
		return true
	}
	return false
}

func checkKeyAttr(item Item, name string, kind Kind, maxSize int, tooLarge string) error {
	v, ok := item[name]
	if !ok {
		return &Error{Code: CodeValidation, Reason: ReasonKeyMissing, Message: fmt.Sprintf(msgKeyMissing, name), Name: name}
	}
	if v.Kind != kind {
		reason := ReasonKeyInvalidType
		if v.Kind == KindS || v.Kind == KindN || v.Kind == KindB {
			reason = ReasonKeyTypeMismatch
		}
		return &Error{Code: CodeValidation, Reason: reason, Message: fmt.Sprintf(msgKeyType, name, kind, v.Kind), Name: name}
	}
	switch {
	case v.Kind == KindS && v.S == "":
		return &Error{Code: CodeValidation, Reason: ReasonKeyEmpty, Message: msgKeyEmptyS + name, Name: name}
	case v.Kind == KindB && len(v.B) == 0:
		return &Error{Code: CodeValidation, Reason: ReasonKeyEmpty, Message: msgKeyEmptyB + name, Name: name}
	}
	if ValueSize(v) > maxSize {
		return &Error{Code: CodeValidation, Reason: ReasonKeyTooLarge, Message: tooLarge, Name: name}
	}
	return nil
}

// ValidateItemSize checks that it is at most MaxItemSize bytes, with
// MsgItemTooLarge (PutItem, BatchWriteItem, TransactWriteItems Put). For
// UpdateItem, DynamoDB says MsgUpdateItemTooLarge instead. In PutItem the
// check comes after value validation and before ValidateItemKey: a too large
// item with a missing, mistyped, empty or too large key gets MsgItemTooLarge.
func ValidateItemSize(it Item) error {
	if ItemSize(it) > MaxItemSize {
		return validationErr(ReasonItemTooLarge, MsgItemTooLarge)
	}
	return nil
}

// CheckKeyNotEmpty returns the *Error DynamoDB gives for an empty string or
// binary value of key attribute name (Item key or a key condition value of
// Query), or nil.
func CheckKeyNotEmpty(name string, v AV) error {
	switch {
	case v.Kind == KindS && v.S == "":
		return &Error{Code: CodeValidation, Reason: ReasonKeyEmpty, Message: msgKeyEmptyS + name, Name: name}
	case v.Kind == KindB && len(v.B) == 0:
		return &Error{Code: CodeValidation, Reason: ReasonKeyEmpty, Message: msgKeyEmptyB + name, Name: name}
	}
	return nil
}
