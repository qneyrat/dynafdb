package txn

import (
	"encoding/json"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// MemberFault holds the attribute value errors of one TransactItems entry:
// in its ExpressionAttributeValues, and in its Item (Put) or Key.
//
// The values of a transaction are validated entry by entry, in
// their own phase: an entry's expressions (their ExpressionAttributeValues
// first, then syntax and placeholders), then the values of its Item or
// Key, before the next entry; the ExpressionAttributeValues of an entry
// without any expression are not read at all. checkEarlyFaults has what
// comes before the expressions. protocol.Unmarshal reports the first invalid value of the
// whole body instead, so the TransactWriteItems handler, on such an error,
// decodes the entries again with MemberFaults and calls
// TransactWriteItemsFaults.
type MemberFault struct {
	Values error // ExpressionAttributeValues
	Data   error // Item or Key
}

// MemberFaults returns the value errors of every TransactItems entry of a
// TransactWriteItems body (nil entries for valid ones). ok is false when
// the body does not have the expected shape (the caller keeps the error it
// has).
func MemberFaults(body []byte) (faults []MemberFault, ok bool) {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return nil, false
	}
	var items []map[string]json.RawMessage
	if raw, has := top["TransactItems"]; !has || json.Unmarshal(raw, &items) != nil {
		return nil, false
	}
	faults = make([]MemberFault, len(items))
	for i, it := range items {
		for _, action := range []string{"Put", "Update", "Delete", "ConditionCheck"} {
			raw, has := it[action]
			if !has {
				continue
			}
			var m map[string]json.RawMessage
			if json.Unmarshal(raw, &m) != nil {
				continue
			}
			f := &faults[i]
			if v, has := m["ExpressionAttributeValues"]; has && f.Values == nil {
				var vals types.Values
				f.Values = valueErr(protocol.Unmarshal(v, &vals))
			}
			data := "Key"
			if action == "Put" {
				data = "Item"
			}
			if v, has := m[data]; has && f.Data == nil {
				var item types.Item
				f.Data = valueErr(protocol.Unmarshal(v, &item))
				if f.Data != nil && hasLongName(v) {
					f.Data = validation(types.MsgNameTooLarge)
				}
			}
		}
	}
	return faults, true
}

// hasLongName reports an attribute whose name is too long: it comes before
// what its Item holds.
func hasLongName(item []byte) bool {
	var m map[string]json.RawMessage
	if json.Unmarshal(item, &m) != nil {
		return false
	}
	for name := range m {
		if len(name) > types.MaxAttributeName {
			return true
		}
	}
	return false
}

// valueErr keeps a ValidationException (an invalid attribute value).
func valueErr(err error) error {
	if protocol.IsError(err, "ValidationException") {
		return err
	}
	return nil
}
