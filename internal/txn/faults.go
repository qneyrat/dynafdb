package txn

import (
	"encoding/json"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// MemberFault holds the attribute value errors of one TransactItems entry:
// in its ExpressionAttributeValues, and in its Item (Put) or Key.
//
// DynamoDB Local validates the values of a transaction entry by entry, in
// its own phase: an entry's expressions (their ExpressionAttributeValues
// first, then syntax and placeholders), then the values of its Item or
// Key, before the next entry; the ExpressionAttributeValues of an entry
// without any expression are not validated at all (the entry then fails
// with "ExpressionAttributeValues can only be specified when using
// expressions"). protocol.Unmarshal reports the first invalid value of the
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
			}
		}
	}
	return faults, true
}

// valueErr keeps a ValidationException (an invalid attribute value).
func valueErr(err error) error {
	if protocol.IsError(err, "ValidationException") {
		return err
	}
	return nil
}
