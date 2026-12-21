// Primary key extraction and validation against a key schema, with
// DynamoDB's messages and check order (see doc.go).

package types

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
// attributes must match the schema (MsgKeyCount); then the partition key and
// then the sort key are checked as in ValidateItemKey.
func ValidateKey(key Item, ks KeySchema) error {
	want := 1
	if ks.HasSortKey() {
		want = 2
	}
	if len(key) != want {
		return validationErr(ReasonKeyCount, MsgKeyCount)
	}
	return ValidateItemKey(key, ks)
}

// Largest key attribute values, in bytes (UTF-8 length for S).
const (
	MaxPartitionKeySize = 2048
	MaxSortKeySize      = 1024
)

// ValidateItemKey checks the key attributes of an item written with PutItem
// (other attributes are ignored). For the partition key, then the sort key:
// present (MsgKeyMissing), of a scalar type (MsgKeyInvalidType), of the
// declared type (MsgKeyTypeMismatch), not an empty string or binary, not
// larger than MaxPartitionKeySize or MaxSortKeySize (MsgKeyTooLarge).
func ValidateItemKey(item Item, ks KeySchema) error {
	if err := checkKeyAttr(item, ks.PartitionKey, ks.PartitionKind, MaxPartitionKeySize); err != nil {
		return err
	}
	if ks.HasSortKey() {
		return checkKeyAttr(item, ks.SortKey, ks.SortKind, MaxSortKeySize)
	}
	return nil
}

func checkKeyAttr(item Item, name string, kind Kind, maxSize int) error {
	v, ok := item[name]
	if !ok {
		return &Error{Code: CodeValidation, Reason: ReasonKeyMissing, Message: MsgKeyMissing, Name: name}
	}
	switch v.Kind {
	case KindS, KindN, KindB:
	default:
		return &Error{Code: CodeValidation, Reason: ReasonKeyInvalidType, Message: MsgKeyInvalidType, Name: name}
	}
	if v.Kind != kind {
		return &Error{Code: CodeValidation, Reason: ReasonKeyTypeMismatch, Message: MsgKeyTypeMismatch, Name: name}
	}
	switch {
	case v.Kind == KindS && v.S == "":
		return &Error{Code: CodeValidation, Reason: ReasonKeyEmpty, Message: msgKeyEmptyS + name, Name: name}
	case v.Kind == KindB && len(v.B) == 0:
		return &Error{Code: CodeValidation, Reason: ReasonKeyEmpty, Message: msgKeyEmptyB + name, Name: name}
	}
	if ValueSize(v) > maxSize {
		return &Error{Code: CodeValidation, Reason: ReasonKeyTooLarge, Message: MsgKeyTooLarge, Name: name}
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
