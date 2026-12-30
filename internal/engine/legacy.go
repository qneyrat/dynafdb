package engine

import (
	"slices"
	"sort"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Legacy parameters (Expected, ConditionalOperator, AttributeUpdates,
// AttributesToGet) are translated to expression trees, so that the write
// path has a single evaluator. Messages from the service where the ExtendDB
// suite measured them, else from DynamoDB Local (testdata/oracle_items.json).

const msgInvalidParams = "One or more parameter values were invalid: "

func sortedNames[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func pathOf(name string) *expr.PathOperand  { return &expr.PathOperand{Path: expr.Path{{Name: name}}} }
func valueOf(v types.AV) *expr.ValueOperand { return &expr.ValueOperand{Value: v} }

// legacyArgs: number of AttributeValueList elements and allowed types per
// ComparisonOperator (nil: any type).
var legacyArgs = map[string]struct {
	min, max int
	kinds    []types.Kind
}{
	"EQ": {1, 1, nil}, "NE": {1, 1, nil},
	"LE": {1, 1, scalarKinds}, "LT": {1, 1, scalarKinds}, "GE": {1, 1, scalarKinds}, "GT": {1, 1, scalarKinds},
	"NOT_NULL": {0, 0, nil}, "NULL": {0, 0, nil},
	"CONTAINS": {1, 1, containsKinds}, "NOT_CONTAINS": {1, 1, containsKinds},
	"BEGINS_WITH": {1, 1, []types.Kind{types.KindS, types.KindB}},
	"IN":          {1, 1 << 30, scalarKinds}, // no limit on the legacy IN (an expression's IN takes 100)
	"BETWEEN":     {2, 2, scalarKinds},
}

var (
	scalarKinds = []types.Kind{types.KindS, types.KindN, types.KindB}
	// CONTAINS and NOT_CONTAINS also take a BOOL or NULL (list membership).
	containsKinds = []types.Kind{types.KindS, types.KindN, types.KindB, types.KindBOOL, types.KindNULL}
)

// expectedSize is the size of an Expected map: the bytes of every attribute
// name plus the size of every value (Value and AttributeValueList). Larger
// than an item, it is MsgItemTooLarge for PutItem, UpdateItem and DeleteItem
// alike, after the key checks (the service, measured by the ExtendDB suite,
// tests/test_legacy_condition_many_entries.py; DynamoDB Local answers the
// same).
func expectedSize(expected map[string]api.ExpectedAttributeValue) int {
	n := 0
	for name, e := range expected {
		n += len(name)
		if e.Value != nil {
			n += types.ValueSize(*e.Value)
		}
		for _, v := range e.AttributeValueList {
			n += types.ValueSize(v)
		}
	}
	return n
}

// checkConditionalOperator refuses a ConditionalOperator beside fewer than
// two conditions (Expected, QueryFilter or ScanFilter), then a value outside
// its enum.
func checkConditionalOperator(op *api.ConditionalOperator, conditions int) error {
	switch {
	case op == nil:
		return nil
	case conditions == 0:
		return validation(MsgCondOpWithoutExpected)
	case conditions == 1:
		return validation(MsgCondOpTwoElements)
	}
	return checkEnum("conditionalOperator", op, "AND", "OR")
}

// checkExpectedFields runs expectedFields on every entry: the service
// reports them before the values of any entry.
func checkExpectedFields(expected map[string]api.ExpectedAttributeValue) error {
	for _, name := range sortedNames(expected) {
		if err := expectedFields(name, expected[name]); err != nil {
			return err
		}
	}
	return nil
}

// legacyCondition translates Expected and ConditionalOperator (nil when
// there is no condition), once checkConditionalOperator and
// checkExpectedFields passed.
func legacyCondition(expected map[string]api.ExpectedAttributeValue, condOp *api.ConditionalOperator) (expr.Condition, error) {
	or := condOp != nil && *condOp == "OR"
	var out expr.Condition
	for _, name := range sortedNames(expected) {
		c, err := expectedCondition(name, expected[name])
		if err != nil {
			return nil, err
		}
		switch {
		case out == nil:
			out = c
		case or:
			out = &expr.OrCondition{Left: out, Right: c}
		default:
			out = &expr.AndCondition{Left: out, Right: c}
		}
	}
	return out, nil
}

// expectedFields checks which members an Expected entry gives, not their
// values.
func expectedFields(name string, e api.ExpectedAttributeValue) error {
	if e.ComparisonOperator == nil {
		exists := e.Exists == nil || *e.Exists
		switch {
		case e.Value != nil && e.AttributeValueList != nil:
			return validation(msgInvalidParams + "Value and AttributeValueList cannot be used together for Attribute: " + name)
		case e.AttributeValueList != nil:
			return validation(msgInvalidParams + "AttributeValueList can only be used with a ComparisonOperator for Attribute: " + name)
		case e.Exists == nil && e.Value == nil:
			return validation(msgInvalidParams + "Value must be provided when Exists is null for Attribute: " + name)
		case exists && e.Value == nil:
			return validation(msgInvalidParams + "Value must be provided when Exists is true for Attribute: " + name)
		case !exists && e.Value != nil:
			return validation(msgInvalidParams + "Value cannot be used when Exists is false for Attribute: " + name)
		}
		return nil
	}
	op := string(*e.ComparisonOperator)
	if e.Exists != nil {
		return validation(msgInvalidParams + "Exists and ComparisonOperator cannot be used together for Attribute: " + name)
	}
	spec := legacyArgs[op] // none for an unknown one: checkExpectedOperators
	if e.Value != nil && e.AttributeValueList != nil {
		return validation(msgInvalidParams + "Value and AttributeValueList cannot be used together for Attribute: " + name)
	}
	if spec.min > 0 && e.Value == nil && e.AttributeValueList == nil {
		return validation(msgInvalidParams + "Value or AttributeValueList must be used with ComparisonOperator: " + op + " for Attribute: " + name)
	}
	return nil
}

// comparisonOperators in the order the service lists them.
var comparisonOperators = []string{"IN", "NULL", "BETWEEN", "LT", "NOT_CONTAINS", "EQ", "GT", "NOT_NULL", "NE", "LE", "BEGINS_WITH", "GE", "CONTAINS"}

// checkExpectedOperators refuses an unknown ComparisonOperator of Expected,
// after the values of every entry are read (ExtendDB suite,
// tests/test_item_operations.py, test_expected_value_nesting).
func checkExpectedOperators(expected map[string]api.ExpectedAttributeValue) error {
	for _, name := range sortedNames(expected) {
		if err := checkEnum("expected."+name+".member.comparisonOperator", expected[name].ComparisonOperator, comparisonOperators...); err != nil {
			return err
		}
	}
	return nil
}

// msgBadOperator is an unknown ComparisonOperator of QueryFilter or
// ScanFilter (legacyKeyConditions quotes that of KeyConditions).
const msgBadOperator = msgInvalidParams + "Invalid comparison operator"

// expectedCondition checks the values of an Expected entry (expectedFields
// passed) and translates it.
func expectedCondition(name string, e api.ExpectedAttributeValue) (expr.Condition, error) {
	p := pathOf(name)
	if e.ComparisonOperator == nil {
		if e.Exists != nil && !*e.Exists {
			return &expr.FuncCondition{Func: expr.FuncAttributeNotExists, Args: []expr.Operand{p}}, nil
		}
		return &expr.CompareCondition{Op: expr.CmpEQ, Left: p, Right: valueOf(*e.Value)}, nil
	}
	op := string(*e.ComparisonOperator)
	spec, ok := legacyArgs[op]
	if !ok {
		return nil, validation(msgBadOperator)
	}
	args := e.AttributeValueList
	if e.Value != nil {
		args = []types.AV{*e.Value}
	}
	if len(args) < spec.min || len(args) > spec.max {
		return nil, validation(msgInvalidParams + "Invalid number of argument(s) for the " + op + " ComparisonOperator")
	}
	// The first value's type is checked against the operator, then every
	// other value must have that type (Amazon DynamoDB, measured by the
	// ExtendDB suite; DynamoDB Local answers the same).
	if spec.kinds != nil && len(args) > 0 && !slices.Contains(spec.kinds, args[0].Kind) {
		return nil, validation(msgInvalidParams + "ComparisonOperator " + op + " is not valid for " + args[0].Kind.String() + " AttributeValue type")
	}
	for _, a := range args[min(1, len(args)):] {
		if a.Kind != args[0].Kind {
			return nil, validation(msgInvalidParams + "AttributeValues inside AttributeValueList must be of same type")
		}
	}
	cmp := func(o expr.CompareOp) expr.Condition {
		return &expr.CompareCondition{Op: o, Left: p, Right: valueOf(args[0])}
	}
	switch op {
	case "EQ":
		return cmp(expr.CmpEQ), nil
	case "NE":
		return cmp(expr.CmpNE), nil
	case "LE":
		return cmp(expr.CmpLE), nil
	case "LT":
		return cmp(expr.CmpLT), nil
	case "GE":
		return cmp(expr.CmpGE), nil
	case "GT":
		return cmp(expr.CmpGT), nil
	case "NOT_NULL":
		return &expr.FuncCondition{Func: expr.FuncAttributeExists, Args: []expr.Operand{p}}, nil
	case "NULL":
		return &expr.FuncCondition{Func: expr.FuncAttributeNotExists, Args: []expr.Operand{p}}, nil
	case "CONTAINS":
		return &expr.FuncCondition{Func: expr.FuncContains, Args: []expr.Operand{p, valueOf(args[0])}}, nil
	case "NOT_CONTAINS":
		// False for an absent attribute (DynamoDB Local), unlike NOT contains().
		return &expr.AndCondition{
			Left:  &expr.FuncCondition{Func: expr.FuncAttributeExists, Args: []expr.Operand{p}},
			Right: &expr.NotCondition{Cond: &expr.FuncCondition{Func: expr.FuncContains, Args: []expr.Operand{p, valueOf(args[0])}}},
		}, nil
	case "BEGINS_WITH":
		return &expr.FuncCondition{Func: expr.FuncBeginsWith, Args: []expr.Operand{p, valueOf(args[0])}}, nil
	case "IN":
		in := &expr.InCondition{Value: p}
		for _, a := range args {
			in.List = append(in.List, valueOf(a))
		}
		return in, nil
	case "BETWEEN":
		if args[0].Kind == args[1].Kind && compareScalar(args[0], args[1]) > 0 {
			return nil, validation(msgInvalidParams + "The BETWEEN condition was provided a range where the lower bound is greater than the upper bound")
		}
		return &expr.BetweenCondition{Value: p, Low: valueOf(args[0]), High: valueOf(args[1])}, nil
	}
	return nil, validation(msgBadOperator)
}

// compareScalar orders two S, N or B values of the same kind.
func compareScalar(a, b types.AV) int {
	lt := &expr.CompareCondition{Op: expr.CmpLT, Left: valueOf(b), Right: valueOf(a)}
	if expr.Eval(lt, types.Item{}) {
		return 1
	}
	return 0
}

// legacyStatementSize is expr.Update.StatementSize for AttributeUpdates: each PUT
// or ADD counts its attribute name and the value given; a DELETE counts nothing.
func legacyStatementSize(updates map[string]api.AttributeValueUpdate) int {
	n := 0
	for name, a := range updates {
		if a.Value == nil || (a.Action != nil && *a.Action == "DELETE") {
			continue
		}
		n += types.AttrSize(name, *a.Value)
	}
	return n
}

// legacyUpdate translates AttributeUpdates (nil when absent), the updates of
// key attributes included (legacyKeyUpdate).
func legacyUpdate(updates map[string]api.AttributeValueUpdate) (*expr.Update, error) {
	if updates == nil {
		return nil, nil
	}
	u := &expr.Update{}
	for _, name := range sortedNames(updates) {
		a := updates[name]
		if name == "" {
			return nil, validation(types.MsgEmptyName)
		}
		if len(name) > types.MaxAttributeName {
			return nil, validation(types.MsgNameTooLarge)
		}
		action := "PUT"
		if a.Action != nil {
			action = string(*a.Action)
		}
		switch action {
		case "PUT", "ADD", "DELETE":
		default:
			return nil, validation("Member must satisfy enum value set: [ADD, DELETE, PUT]")
		}
		if a.Value == nil {
			if action != "DELETE" {
				return nil, validation(msgInvalidParams + "Only DELETE action is allowed when no attribute value is specified")
			}
			u.Actions = append(u.Actions, expr.UpdateAction{Kind: expr.ActionRemove, Path: expr.Path{{Name: name}}})
			continue
		}
		v := *a.Value
		path := expr.Path{{Name: name}}
		switch action {
		case "PUT":
			u.Actions = append(u.Actions, expr.UpdateAction{Kind: expr.ActionSet, Path: path, Value: valueOf(v)})
		case "DELETE":
			switch v.Kind {
			case types.KindSS, types.KindNS, types.KindBS:
				u.Actions = append(u.Actions, expr.UpdateAction{Kind: expr.ActionDelete, Path: path, Value: valueOf(v)})
			default:
				return nil, validation(msgInvalidParams + "DELETE action with value is not supported for the type " + v.Kind.String())
			}
		case "ADD":
			switch v.Kind {
			case types.KindN, types.KindSS, types.KindNS, types.KindBS:
				u.Actions = append(u.Actions, expr.UpdateAction{Kind: expr.ActionAdd, Path: path, Value: valueOf(v)})
			case types.KindL:
				// ADD on a list appends (and creates the list).
				u.Actions = append(u.Actions, expr.UpdateAction{Kind: expr.ActionSet, Path: path, Value: &expr.FuncOperand{
					Func: expr.FuncListAppend,
					Args: []expr.Operand{
						&expr.FuncOperand{Func: expr.FuncIfNotExists, Args: []expr.Operand{pathOf(name), valueOf(types.AV{Kind: types.KindL, L: []types.AV{}})}},
						valueOf(v),
					},
				}})
			default:
				return nil, validation(msgInvalidParams + "ADD action is not supported for the type " + v.Kind.String())
			}
		}
	}
	return u, nil
}

// legacyKeyUpdate returns the error of the first update of a key attribute.
func legacyKeyUpdate(updates map[string]api.AttributeValueUpdate, ks types.KeySchema) error {
	for _, name := range sortedNames(updates) {
		if name == ks.PartitionKey || name == ks.SortKey {
			return validation(msgInvalidParams + "Cannot update attribute " + name + ". This attribute is part of the key")
		}
	}
	return nil
}
