// Package protocol: the member constraint messages of the service's API
// model ("1 validation error detected: Value ... failed to satisfy
// constraint: ...").
package protocol

import (
	"fmt"
	"strconv"
	"strings"
)

// ValidationErrorPrefix starts the message of a request that fails one
// validation of the API model. PutItem, UpdateItem and DeleteItem also have
// it on every check they make before the table lookup (package engine,
// request.go).
const ValidationErrorPrefix = "1 validation error detected: "

// Constraints collects the members of a request that break a constraint of
// the API model. The service reports them together, in the order they are
// added:
//
//	2 validation errors detected: Value at 'Limit' failed to satisfy
//	constraint: Member must have value greater than or equal to 1; Value ...
//
// The service writes a member in one of two ways. The newer one names the
// member as the API reference does and leaves the value out (At): bounds of
// numbers and lengths of the item operations. The older one gives the value
// and the member in lower camel case (Value): enums, table and index names,
// the control plane, and every member once the body holds a value the
// service cannot read. It lists the first ten, and counts ten.
type Constraints struct {
	clauses []string
}

func (c *Constraints) add(subject, constraint string) {
	if len(c.clauses) == 10 {
		return
	}
	c.clauses = append(c.clauses, subject+" failed to satisfy constraint: "+constraint)
}

// At adds a fault in the newer form: Value at 'Limit' failed to ...
func (c *Constraints) At(member, constraint string) {
	c.add("Value at '"+member+"'", constraint)
}

// Value adds a fault in the older form: Value '0' at 'limit' failed to ...
func (c *Constraints) Value(value, member, constraint string) {
	c.add("Value '"+value+"' at '"+member+"'", constraint)
}

// Null adds a required member left out: Value null at 'key' failed to ...
func (c *Constraints) Null(member string) {
	c.add("Value null at '"+member+"'", "Member must not be null")
}

// Err returns the ValidationException listing the faults, nil when there is
// none.
func (c *Constraints) Err() error {
	switch len(c.clauses) {
	case 0:
		return nil
	case 1:
		return NewValidationException(ValidationErrorPrefix + c.clauses[0])
	}
	return NewValidationException(strconv.Itoa(len(c.clauses)) + " validation errors detected: " + strings.Join(c.clauses, "; "))
}

// The constraints, word for word.

// AtLeast is the lower bound of a number.
func AtLeast(n int64) string {
	return fmt.Sprintf("Member must have value greater than or equal to %d", n)
}

// AtMost is the upper bound of a number.
func AtMost(n int64) string { return fmt.Sprintf("Member must have value less than or equal to %d", n) }

// MinLength is the lower bound of a string's or a list's length.
func MinLength(n int) string {
	return fmt.Sprintf("Member must have length greater than or equal to %d", n)
}

// MaxLength is the upper bound of a string's or a list's length.
func MaxLength(n int) string {
	return fmt.Sprintf("Member must have length less than or equal to %d", n)
}

// Pattern is the regular expression a string must match.
func Pattern(re string) string { return "Member must satisfy regular expression pattern: " + re }

// Enum is the set of values of an enum, in the service's own order.
func Enum(values ...string) string {
	return "Member must satisfy enum value set: [" + strings.Join(values, ", ") + "]"
}

// WithValidationPrefix returns err with ValidationErrorPrefix on its message
// when it is a ValidationException that has none yet (a Constraints message
// already carries its count).
func WithValidationPrefix(err error) error {
	e, ok := AsError(err)
	if !ok || e.Name() != "ValidationException" || hasValidationCount(e.Message) {
		return err
	}
	c := *e
	c.Message = ValidationErrorPrefix + c.Message
	return &c
}

// hasValidationCount reports whether msg starts with "<n> validation
// error(s) detected: ".
func hasValidationCount(msg string) bool {
	i := 0
	for i < len(msg) && msg[i] >= '0' && msg[i] <= '9' {
		i++
	}
	return i > 0 && (strings.HasPrefix(msg[i:], " validation error detected: ") || strings.HasPrefix(msg[i:], " validation errors detected: "))
}
