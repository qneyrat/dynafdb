package catalog

import (
	"strings"
	"unicode/utf16"

	"github.com/qneyrat/dynafdb/internal/protocol"
)

// A TableName member takes a table name or a table ARN. The service answers
// a bad one differently on its two planes (ExtendDB suite,
// tests/python/test_nul_arn_shapes.py and test_table_arn_resource_type.py):
//
//   - items, batches and transactions (CheckRequestTableName): the shape,
//     the vendor, the region, an empty account, the resource type, the
//     table's name, then the characters of the account;
//   - the control plane (Catalog.ControlTableName): an account that is not
//     the caller's first, as "Access is denied" whatever else is wrong, then
//     the shape, the vendor, the region, the resource type and the name. The
//     faults of the vendor, the region and the type have a sentence without
//     a member.

// MsgAccessDenied answers an ARN of another account.
const MsgAccessDenied = "Access is denied"

// MsgInvalidARN is the constraint a TableName breaks when it starts with
// "arn:" and does not have the shape of a table ARN.
const MsgInvalidARN = "Valid ARN format is " + arnFormat

const arnFormat = "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', where Resource name must have length less than or equal to 255, Resource name must have length greater than or equal to 3, Resource name must satisfy regular expression pattern: " + NamePattern

const (
	arnBadVendor  = "Invalid vendor code"
	arnBadRegion  = "Invalid AWS region"
	arnBadAccount = "Invalid subscriber ID"
	arnBadType    = "Invalid resource type"
)

// nameConstraint returns the constraint the table segment of an ARN breaks,
// "" when it is a table name. Its length comes before its characters. The
// item operations count it in bytes, the control plane in UTF-16 units.
func arnNameFault(name string, length int) string {
	switch {
	case length < 3:
		return "Table name of ARN must have length greater than or equal to 3"
	case length > 255:
		return "Table name of ARN must have length less than or equal to 255"
	case !tableNameChars(name):
		return "Table name of ARN must satisfy regular expression pattern: " + NamePattern
	}
	return ""
}

// tableARN is an ARN given as a TableName.
type tableARN struct {
	partition, vendor, region, account string
	kind, name                         string // "table", the table's name
	shaped                             bool   // six fields, one '/' in the resource
}

func parseTableARN(s string) tableARN {
	var a tableARN
	f := strings.SplitN(s, ":", 6)
	if len(f) > 4 {
		a.account = f[4]
	}
	if len(f) != 6 {
		return a
	}
	a.partition, a.vendor, a.region = f[1], f[2], f[3]
	var ok bool
	a.kind, a.name, ok = strings.Cut(f[5], "/")
	a.shaped = ok && !strings.Contains(a.name, "/")
	return a
}

// validRegion reports whether s has the characters of a region name.
func validRegion(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return s != ""
}

// ValidAccount reports whether s is an account ID (12 digits).
func ValidAccount(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) == 12
}

// requestFault returns the constraint the ARN breaks as the TableName of an
// item operation.
func (a tableARN) requestFault() string {
	switch {
	case !a.shaped || a.partition == "" || a.region == "":
		return MsgInvalidARN
	case a.vendor != "dynamodb":
		return arnBadVendor
	case !validRegion(a.region):
		return arnBadRegion
	case a.account == "":
		return arnBadAccount
	case a.kind != "table":
		return arnBadType
	}
	if m := arnNameFault(a.name, len(a.name)); m != "" {
		return m
	}
	if !ValidAccount(a.account) {
		return arnBadAccount
	}
	return ""
}

func isARN(name string) bool { return strings.HasPrefix(name, "arn:") }

// ResolveTableName returns the table a TableName of an item operation
// designates: name itself, or the table of an ARN. The region and the account
// of a well-formed ARN are not compared with the server's, as DynamoDB Local
// does not (the service reaches a table shared by another account that way).
func ResolveTableName(name *string) (*string, error) {
	if name == nil || !isARN(*name) {
		return name, nil
	}
	if err := CheckRequestTableName(name); err != nil {
		return nil, err
	}
	n := parseTableARN(*name).name
	return &n, nil
}

// AddRequestNameFaults adds to c the faults of a TableName (a name or an
// ARN) of an item operation, at member.
func AddRequestNameFaults(c *protocol.Constraints, name, member string) {
	if isARN(name) {
		if m := parseTableARN(name).requestFault(); m != "" {
			c.Value(name, member, m)
		}
		return
	}
	AddNameFaults(c, name, member)
}

// BatchKeyFault reports the constraint a key of RequestItems breaks: "" for
// a table name or a table ARN.
func BatchKeyFault(key string) string {
	if isARN(key) {
		if parseTableARN(key).requestFault() != "" {
			return "Map keys must satisfy constraint: [Valid resource name or resource arn must be given. Valid resource arn format is " + arnFormat + "]"
		}
		return ""
	}
	if !ValidTableName(key) {
		return "Map keys must satisfy constraint: [" + protocol.MaxLength(255) + ", " + protocol.MinLength(3) + ", " + protocol.Pattern(NamePattern) + "]"
	}
	return ""
}

// ForeignTableARN reports whether key is a table ARN of an account other than
// account, whatever the length and the characters of the table's name.
func ForeignTableARN(key, account string) bool {
	if !isARN(key) {
		return false
	}
	a := parseTableARN(key)
	return a.shaped && a.partition != "" && a.vendor == "dynamodb" && validRegion(a.region) && a.kind == "table" && a.account != account
}

// ARNAccount returns the account field of an ARN and whether s is one.
func ARNAccount(s string) (string, bool) {
	if !isARN(s) {
		return "", false
	}
	f := strings.SplitN(s, ":", 6)
	if len(f) < 5 {
		return "", true
	}
	return f[4], true
}

// ControlTableName returns the table that the TableName of a control plane
// operation designates, a name or an ARN of this deployment.
func (c *Catalog) ControlTableName(name *string) (string, error) {
	return c.controlTableName(name, false)
}

// BackupTableName is ControlTableName for the backup operations, which check
// the region of an ARN before its table name.
func (c *Catalog) BackupTableName(name *string) (string, error) {
	return c.controlTableName(name, true)
}

func (c *Catalog) controlTableName(name *string, regionFirst bool) (string, error) {
	if name == nil {
		return "", validation(MsgTableNameRequired)
	}
	if !isARN(*name) {
		return *name, CheckTableName(name)
	}
	a := parseTableARN(*name)
	at := func(constraint string) error {
		var cs protocol.Constraints
		cs.Value(*name, "tableName", constraint)
		return cs.Err()
	}
	in := func(fault string) error {
		return validation(protocol.ValidationErrorPrefix + fault + " in '" + *name + "'")
	}
	switch {
	case a.account != c.cfg.Account:
		return "", protocol.NewAccessDeniedException(MsgAccessDenied)
	case !a.shaped || a.partition == "":
		return "", at(MsgInvalidARN)
	case a.vendor != "dynamodb":
		return "", in(arnBadVendor)
	case !validRegion(a.region) || regionFirst && a.region != c.cfg.Region:
		return "", in(arnBadRegion)
	case a.kind != "table":
		return "", in(arnBadType)
	}
	if m := arnNameFault(a.name, utf16Len(a.name)); m != "" {
		return "", at(m)
	}
	if a.region != c.cfg.Region {
		return "", in(arnBadRegion)
	}
	return a.name, nil
}

// utf16Len is the length the control plane counts in a name or a tag
// (UTF-16 code units).
func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		n += max(utf16.RuneLen(r), 1)
	}
	return n
}
