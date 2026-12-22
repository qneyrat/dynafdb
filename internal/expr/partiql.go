package expr

import "github.com/qneyrat/dynafdb/internal/types"

// Entry points for package partiql, which builds condition and update trees
// directly from PartiQL statements instead of parsing expression text.

// CheckPathOverlap inserts paths into the overlap tree in reverse order, as
// UpdateExpression and ProjectionExpression do, and returns the first
// overlap or conflict ("Two document paths overlap with each other; ...")
// without any "Invalid ...Expression:" prefix.
func CheckPathOverlap(paths []Path) error {
	var t pathTree
	for i := len(paths) - 1; i >= 0; i-- {
		if msg, ok := t.insert(paths[i]); !ok {
			return &Error{Message: msg}
		}
	}
	return nil
}

// FormatPathList prints a path as DynamoDB's messages do: [a, b, [3]].
func FormatPathList(p Path) string { return formatPathList(p) }

// FormatJavaAV prints a scalar as DynamoDB Local's BETWEEN messages do:
// "AttributeValue: {N:1}".
func FormatJavaAV(v types.AV) string { return formatJavaAV(v) }

// CompareScalars orders two S, N or B values of the same type.
func CompareScalars(a, b types.AV) int { return compareScalars(a, b) }

// CondOperand is a condition used as an operand, as PartiQL allows
// ("b = attribute_exists(a)"): its value is a BOOL, whether the condition
// holds on the item.
type CondOperand struct {
	Cond Condition
}

func (*CondOperand) isOperand() {}
