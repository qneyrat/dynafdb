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
// path has a single evaluator. Messages from DynamoDB Local
// (testdata/oracle_items.json).

const msgInvalidParams = "One or more parameter values were invalid: "

// legacyTypeName is the type name DynamoDB uses in legacy messages.
func legacyTypeName(k types.Kind) string {
	switch k {
	case types.KindS:
		return "STRING"
	case types.KindN:
		return "NUMBER"
	case types.KindB:
		return "BINARY"
	case types.KindBOOL:
		return "BOOLEAN"
	case types.KindNULL:
		return "NULL"
	case types.KindM:
		return "MAP"
	case types.KindL:
		return "LIST"
	case types.KindSS:
		return "STRING_SET"
	case types.KindNS:
		return "NUMBER_SET"
	case types.KindBS:
		return "BINARY_SET"
	}
	return k.String()
}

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

// checkExpectedSize refuses an Expected map larger than an item: the bytes
// of every attribute name plus the size of every value (Value and
// AttributeValueList), MsgItemTooLarge for PutItem, UpdateItem and
// DeleteItem alike, after the key checks (Amazon DynamoDB, measured by the
// ExtendDB suite, tests/test_legacy_condition_many_entries.py; DynamoDB
// Local answers the same).
func checkExpectedSize(expected map[string]api.ExpectedAttributeValue) error {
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
	if n > types.MaxItemSize {
		return validation(types.MsgItemTooLarge)
	}
	return nil
}

// legacyCondition translates Expected and ConditionalOperator (nil when
// there is no condition).
func legacyCondition(expected map[string]api.ExpectedAttributeValue, condOp *api.ConditionalOperator) (expr.Condition, error) {
	if len(expected) == 0 {
		// An empty Expected is no condition (DynamoDB Local).
		if condOp != nil {
			return nil, validation(MsgCondOpWithoutExpected)
		}
		return nil, nil
	}
	or := false
	if condOp != nil {
		switch *condOp {
		case "AND":
		case "OR":
			or = true
		default:
			return nil, validation("1 validation error detected: Value '" + string(*condOp) + "' at 'conditionalOperator' failed to satisfy constraint: Member must satisfy enum value set: [AND, OR]")
		}
	}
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

func expectedCondition(name string, e api.ExpectedAttributeValue) (expr.Condition, error) {
	p := pathOf(name)
	if e.ComparisonOperator == nil {
		exists := e.Exists == nil || *e.Exists
		switch {
		case e.Value != nil && e.AttributeValueList != nil:
			return nil, validation(msgInvalidParams + "Value and AttributeValueList cannot be used together for Attribute: " + name)
		case e.AttributeValueList != nil:
			return nil, validation(msgInvalidParams + "AttributeValueList can only be used with a ComparisonOperator for Attribute: " + name)
		case e.Exists == nil && e.Value == nil:
			return nil, validation(msgInvalidParams + "Value must be provided when Exists is null for Attribute: " + name)
		case exists && e.Value == nil:
			return nil, validation(msgInvalidParams + "Value must be provided when Exists is true for Attribute: " + name)
		case !exists && e.Value != nil:
			return nil, validation(msgInvalidParams + "Value cannot be used when Exists is false for Attribute: " + name)
		case !exists:
			return &expr.FuncCondition{Func: expr.FuncAttributeNotExists, Args: []expr.Operand{p}}, nil
		}
		return &expr.CompareCondition{Op: expr.CmpEQ, Left: p, Right: valueOf(*e.Value)}, nil
	}
	op := string(*e.ComparisonOperator)
	if e.Exists != nil {
		return nil, validation(msgInvalidParams + "Exists and ComparisonOperator cannot be used together for Attribute: " + name)
	}
	spec, ok := legacyArgs[op]
	if !ok {
		return nil, validation("Comparison type does not exist in DynamoDB")
	}
	if e.Value != nil && e.AttributeValueList != nil {
		return nil, validation(msgInvalidParams + "Value and AttributeValueList cannot be used together for Attribute: " + name)
	}
	args := e.AttributeValueList
	if e.Value != nil {
		args = []types.AV{*e.Value}
	}
	if spec.min > 0 && args == nil {
		return nil, validation(msgInvalidParams + "Value or AttributeValueList must be used with ComparisonOperator: " + op + " for Attribute: " + name)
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
			return nil, validation("The BETWEEN condition was provided a range where the lower bound is greater than the upper bound")
		}
		return &expr.BetweenCondition{Value: p, Low: valueOf(args[0]), High: valueOf(args[1])}, nil
	}
	return nil, validation("Comparison type does not exist in DynamoDB")
}

// compareScalar orders two S, N or B values of the same kind.
func compareScalar(a, b types.AV) int {
	lt := &expr.CompareCondition{Op: expr.CmpLT, Left: valueOf(b), Right: valueOf(a)}
	if expr.Eval(lt, types.Item{}) {
		return 1
	}
	return 0
}

// legacyUpdate translates AttributeUpdates (nil when absent).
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

// legacyUpdate translates AttributeUpdates. An update of a key attribute
// is an error, or with deferKey the returned keyErr (the first such
// attribute, the others go on being translated without it).
func legacyUpdate(updates map[string]api.AttributeValueUpdate, ks types.KeySchema, deferKey bool) (_ *expr.Update, keyErr, _ error) {
	if updates == nil {
		return nil, nil, nil
	}
	u := &expr.Update{}
	for _, name := range sortedNames(updates) {
		a := updates[name]
		if name == "" {
			return nil, nil, validation(types.MsgEmptyName)
		}
		if name == ks.PartitionKey || name == ks.SortKey {
			err := validation(msgInvalidParams + "Cannot update attribute " + name + ". This attribute is part of the key")
			if !deferKey {
				return nil, nil, err
			}
			if keyErr == nil {
				keyErr = err
			}
			continue
		}
		action := "PUT"
		if a.Action != nil {
			action = string(*a.Action)
		}
		switch action {
		case "PUT", "ADD", "DELETE":
		default:
			return nil, nil, validation("Member must satisfy enum value set: [ADD, DELETE, PUT]")
		}
		if a.Value == nil {
			if action != "DELETE" {
				return nil, nil, validation(msgInvalidParams + "Only DELETE action is allowed when no attribute value is specified")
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
				return nil, nil, validation(msgInvalidParams + "DELETE action with value is not supported for the type " + legacyTypeName(v.Kind))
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
				return nil, nil, validation(msgInvalidParams + "ADD action is not supported for the type " + legacyTypeName(v.Kind))
			}
		}
	}
	return u, keyErr, nil
}
