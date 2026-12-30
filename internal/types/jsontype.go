package types

// Texts of the SerializationException for a member of another JSON type than
// the model's (Amazon DynamoDB, measured by the ExtendDB suite,
// tests/test_request_nesting_depth.py, tests/test_request_member_order.py).
const (
	MsgUnexpectedStructure = "Start of structure or map found where not expected"
	MsgUnexpectedToken     = "Unexpected token received from parser"
	// A string, a number or a boolean where a map, a list or a structure goes:
	// as a member of a structure, then as an entry of a map or a list.
	MsgUnexpectedField = "Unexpected field type"
	MsgUnexpectedValue = "Unexpected value type in payload"
	msgNotBase64       = "only base-64-encoded strings are convertible to bytes"
)

// WrongJSONType returns the text for a JSON value, given by its first byte,
// that cannot be read as want: "String", "Boolean", "Integer" or "Date", or
// "" for bytes. An array gets no text wherever it is not expected.
func WrongJSONType(first byte, want string) string {
	var got string
	switch first {
	case '{':
		return MsgUnexpectedStructure
	case '[':
		return ""
	case '"':
		got = "STRING_VALUE"
	case 't':
		got = "TRUE_VALUE"
	case 'f':
		got = "FALSE_VALUE"
	default:
		got = "NUMBER_VALUE"
	}
	if want == "" {
		return msgNotBase64
	}
	return got + " cannot be converted to " + want
}

// WrongJSONContainer is WrongJSONType for a map, a list or a structure that
// is an entry of another map or list, or a member of a structure.
func WrongJSONContainer(first byte, entry bool) string {
	switch {
	case first == '{':
		return MsgUnexpectedStructure
	case first == '[':
		return ""
	case entry:
		return MsgUnexpectedValue
	}
	return MsgUnexpectedField
}

// ParseBool reads a boolean sent as a JSON string. The service's older reader
// takes "true", "TRUE", "T", "1", "false" and "no", and refuses "x", "on",
// "yes" and "" (ExtendDB suite, tests/test_table_enum_members.py,
// tests/python/test_batch.py, tests/test_empty_expression_authorization.py);
// ok is false for the strings it refuses.
func ParseBool(s string) (v, ok bool) {
	if len(s) > len("false") {
		return false, false
	}
	switch lower(s) {
	case "true", "t", "1":
		return true, true
	case "false", "f", "0", "no":
		return false, true
	}
	return false, false
}

func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}
