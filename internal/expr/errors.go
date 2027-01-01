// Package expr: validation errors and their DynamoDB wording.

package expr

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Error is a validation error. Message is DynamoDB's exact text; the protocol layer
// returns it as a ValidationException.
type Error struct {
	Message string
}

func (e *Error) Error() string { return e.Message }

func errorf(format string, args ...any) *Error {
	return &Error{Message: fmt.Sprintf(format, args...)}
}

// ExprType names the request parameter an expression comes from; it prefixes the
// messages ("Invalid ConditionExpression: ...").
type ExprType uint8

const (
	ConditionExpression ExprType = iota + 1
	FilterExpression
	KeyConditionExpression
	UpdateExpression
	ProjectionExpression
)

func (t ExprType) String() string {
	switch t {
	case ConditionExpression:
		return "ConditionExpression"
	case FilterExpression:
		return "FilterExpression"
	case KeyConditionExpression:
		return "KeyConditionExpression"
	case UpdateExpression:
		return "UpdateExpression"
	case ProjectionExpression:
		return "ProjectionExpression"
	}
	return "Expression"
}

// isCondition reports whether t uses the condition grammar.
func (t ExprType) isCondition() bool {
	return t == ConditionExpression || t == FilterExpression || t == KeyConditionExpression
}

// invalid wraps a detail message as "Invalid <ExprType>: <detail>".
func invalid(t ExprType, format string, args ...any) *Error {
	return &Error{Message: "Invalid " + t.String() + ": " + fmt.Sprintf(format, args...)}
}

const (
	maxExpressionSize = 4096 // UTF-16 code units
	maxPathDepth      = 32
	maxInOperands     = 100
	maxOperators      = 300
)

// Detail messages shared by several expression types.
const (
	msgEmpty           = "The expression can not be empty;"
	msgRedundantParens = "The expression has redundant parentheses;"
	msgNameUndefined   = "An expression attribute name used in the document path is not defined; attribute name: %s"
	msgValueUndefined  = "An expression attribute value used in expression is not defined; attribute value: %s"
	msgReserved        = "Attribute name is a reserved keyword; reserved keyword: %s"
	msgInvalidFunc     = "Invalid function name; function: %s"
	msgFuncMisused     = "The function is not allowed to be used this way in an expression; function: %s"
	msgFuncInCondition = "The function is not allowed in a condition expression; function: %s"
	msgFuncInUpdate    = "The function is not allowed in an update expression; function: %s"
	msgArity           = "Incorrect number of operands for operator or function; operator or function: %s, number of operands: %d"
	msgOperandType     = "Incorrect operand type for operator or function; operator or function: %s, operand type: %s"
	msgNeedsPath       = "Operator or function requires a document path; operator or function: %s"
	msgDistinct        = "The first operand must be distinct from the remaining operands for this operator or function; operator: %s, first operand: %s"
	msgDepth           = "The document path has too many nesting levels; nesting levels: %d"
	msgIndexRange      = "List index is not within the allowable range; index: [%s]"
	msgInTooMany       = "The IN operator is provided with too many operands; number of operands: %d"
	msgTooManyOps      = "The expression contains too many operators; operator count: %d"
	msgBetweenTypes    = "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: %s, upper bound operand: %s"
	msgBetweenOrder    = "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: %s, upper bound operand: %s"
	msgBadTypeName     = "Invalid attribute type name found; type: %s, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
	msgDupSection      = "The \"%s\" section can only be used once in an update expression;"
	msgOverlap         = "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: %s, path two: %s"
	msgConflict        = "Two document paths conflict with each other; must remove or rewrite one of these paths; path one: %s, path two: %s"
	msgAddDeleteType   = "Incorrect operand type for operator or function; operator: %s, operand type: %s, typeSet: ALLOWED_FOR_%s_OPERAND"
	// attributeTypePathType is what DynamoDB prints when the second argument of
	// attribute_type is a document path.
	attributeTypePathType = "{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}"
)

// sizeError is the message for an expression longer than 4096 UTF-16 code units.
// Only a ConditionExpression and a FilterExpression give the size, and only in the
// operations that do (Env.ReportSize); DynamoDB Local gives it in every condition.
func sizeError(t ExprType, n int, report bool) *Error {
	if report && (t == ConditionExpression || t == FilterExpression) {
		return invalid(t, "Expression size has exceeded the maximum allowed size; expression size: %d", n)
	}
	return invalid(t, "Expression size has exceeded the maximum allowed size;")
}

// formatPathList prints a path the way DynamoDB's messages do: [a, b, [3], c].
func formatPathList(p Path) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, e := range p {
		if i > 0 {
			b.WriteString(", ")
		}
		if e.IsIndex {
			b.WriteString("[" + strconv.Itoa(e.Index) + "]")
		} else {
			b.WriteString(e.Name)
		}
	}
	b.WriteByte(']')
	return b.String()
}

// formatJavaAV prints a scalar value the way DynamoDB Local's BETWEEN messages do:
// "AttributeValue: {S:x}". Binary values print as the Java buffer holding their
// bytes (lim and cap are the length of the value).
func formatJavaAV(v types.AV) string {
	switch v.Kind {
	case types.KindS:
		return "AttributeValue: {S:" + v.S + "}"
	case types.KindN:
		return "AttributeValue: {N:" + v.N + "}"
	case types.KindB:
		n := len(v.B)
		return fmt.Sprintf("AttributeValue: {B:java.nio.HeapByteBuffer[pos=0 lim=%d cap=%d]}", n, n)
	}
	return "AttributeValue: {" + v.Kind.String() + "}"
}

// longTypeName is the type name used by ADD and DELETE operand errors.
func longTypeName(k types.Kind) string {
	switch k {
	case types.KindS:
		return "STRING"
	case types.KindN:
		return "NUMBER"
	case types.KindB:
		return "Binary"
	case types.KindBOOL:
		return "BOOL"
	case types.KindNULL:
		return "NULL"
	case types.KindL:
		return "LIST"
	case types.KindM:
		return "MAP"
	case types.KindSS:
		return "STRING_SET"
	case types.KindNS:
		return "NUMBER_SET"
	case types.KindBS:
		return "BINARY_SET"
	}
	return k.String()
}
