package catalog_test

import (
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// The TableName of a data plane operation: the service's constraints, those
// of the length and of the characters reported together.
func TestCheckRequestTableName(t *testing.T) {
	const pattern = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
	long := strings.Repeat("a", 256)
	for _, c := range []struct{ name, want string }{
		{"abc", ""},
		{strings.Repeat("a", 255), ""},
		{"", "1 validation error detected: Value at 'TableName' failed to satisfy constraint: Member must have length greater than or equal to 1"},
		{"ab", "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"},
		{long, "1 validation error detected: Value '" + long + "' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"},
		{"a b", "1 validation error detected: Value 'a b' at 'tableName' failed to satisfy constraint: " + pattern},
		{"a!", "2 validation errors detected: Value 'a!' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; " +
			"Value 'a!' at 'tableName' failed to satisfy constraint: " + pattern},
	} {
		got := ""
		if e, ok := protocol.AsError(catalog.CheckRequestTableName(&c.name)); ok {
			got = e.Message
		}
		if got != c.want {
			t.Errorf("%.20q: %q, want %q", c.name, got, c.want)
		}
	}
	if e, _ := protocol.AsError(catalog.CheckRequestTableName(nil)); e == nil || e.Message != catalog.MsgTableNameRequired {
		t.Errorf("no TableName: %v", e)
	}
}
