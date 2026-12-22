package backup

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/protocol"
)

// DynamoDB Local implements none of the backup operations (it answers
// UnknownOperationException, probed 2026-12-21), so nothing here could be
// checked against it. Texts marked "measured" were measured on Amazon
// DynamoDB by the ExtendDB test suite (tests/test_continuous_backups.py,
// tests/test_backup_restore_fidelity.py, Apache-2.0) and copied from it;
// the others are written from the API documentation or from memory and are
// not verified.
const (
	// Measured.
	MsgTableNameRequired = "The parameter 'TableName' is required but was not present in the request"
	MsgInvalidBackupARN  = "Invalid Backup ARN"
	MsgBackupARNNotValid = "Invalid Request: BackupArn is not valid"
	MsgAccessDenied      = "Access is denied"
	MsgTargetNameLength  = "TableName must be at least 3 characters long and at most 255 characters long"
	MsgPeriodOnDisable   = "Invalid Request: Cannot specify RecoveryPeriodInDays when disabling point-in-time recovery."
	MsgCursorAccount     = "Invalid Request: The supplied ExclusiveStartBackupArn does not match the account"
	MsgTimeRange         = "Time range lower bound must be less than or equal to upper bound"
	// Measured substrings, completed by us.
	MsgCursorRegion = "Invalid Request: The supplied ExclusiveStartBackupArn does not match the region"
	MsgCursorTable  = "Invalid Request: The supplied ExclusiveStartBackupArn does not match the table name predicate"
	MsgCursorBad    = "Invalid Request: The supplied ExclusiveStartBackupArn is not a valid backup arn"
)

// Constraint texts of the API model (measured).
const (
	cMinLen3   = "Member must have length greater than or equal to 3"
	cMaxLen255 = "Member must have length less than or equal to 255"
	cPattern   = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
	cNotNull   = "Member must not be null"
)

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)

// violations collects the "Value 'v' at 'path' failed to satisfy
// constraint: c" clauses of a request, at most 10, as the service does.
type violations []string

func (v *violations) add(value, path, constraint string) {
	*v = append(*v, fmt.Sprintf("Value '%s' at '%s' failed to satisfy constraint: %s", value, path, constraint))
}

func (v *violations) addNull(path string) {
	if len(*v) < 10 {
		*v = append(*v, fmt.Sprintf("Value null at '%s' failed to satisfy constraint: %s", path, cNotNull))
	}
}

// name checks a table, backup or index name: 3 to 255 characters (code
// points) and the pattern.
//
// Once 10 constraints have failed no more names are checked, but the name
// that reaches 10 gets all its clauses (measured: 11 clauses then).
func (v *violations) name(value, path string) {
	if len(*v) >= 10 {
		return
	}
	n := utf8.RuneCountInString(value)
	if n < 3 {
		v.add(value, path, cMinLen3)
	}
	if n > 255 {
		v.add(value, path, cMaxLen255)
	}
	if !namePattern.MatchString(value) {
		v.add(value, path, cPattern)
	}
}

func (v violations) err() error {
	switch len(v) {
	case 0:
		return nil
	case 1:
		return protocol.NewValidationException("1 validation error detected: " + v[0])
	}
	return protocol.NewValidationException(fmt.Sprintf("%d validation errors detected: %s", len(v), strings.Join(v, "; ")))
}

// utf16Len is the length the restore's own TableName check counts
// (measured: UTF-16 code units).
func utf16Len(s string) int { return len(utf16.Encode([]rune(s))) }

func validation(msg string) error { return protocol.NewValidationException(msg) }

// ddbError builds a modeled DynamoDB exception (400).
func ddbError(name, msg string) error {
	return &protocol.Error{Type: protocol.NSDynamoDB + name, Message: msg, Status: http.StatusBadRequest}
}

// Exceptions of the backup operations.
func tableNotFound(name string) error { // measured
	return ddbError("TableNotFoundException", "Table not found: "+name)
}

func backupNotFound(arn string) error { // measured
	return ddbError("BackupNotFoundException", "Backup not found: "+arn)
}

func tableInUse(table, arn string) error { // measured
	return ddbError("TableInUseException", "Table: "+table+" is already being restored from backup: "+arn)
}

func tableAlreadyExists(name string) error { // exception measured, text not verified
	return ddbError("TableAlreadyExistsException", "Table already exists: "+name)
}

func backupInUse(msg string) error { // exception measured, text not verified
	return ddbError("BackupInUseException", msg)
}

func sourceTableNotFound(name string) error { // not verified
	return ddbError("SourceTableNotFoundException", "Source table not found: "+name)
}

func pitrUnavailable(name string) error { // not verified
	return ddbError("PointInTimeRecoveryUnavailableException", "Point in time recovery is not enabled for table '"+name+"'")
}

func continuousBackupsUnavailable(name string) error { // not verified
	return ddbError("ContinuousBackupsUnavailableException", "Backups are being enabled for the table: "+name+". Please retry later")
}

func invalidRestoreTime(msg string) error { // not verified
	return ddbError("InvalidRestoreTimeException", msg)
}
