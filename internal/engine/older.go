package engine

import (
	"strings"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/javamap"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The older checks of PutItem, UpdateItem and DeleteItem (protocol.OlderChecks)
// start with a list of every member outside its constraint, in an order of
// each operation's own, before anything else, the table's name included
// unless it is missing, empty or over 1024 characters (Amazon DynamoDB,
// measured by the ExtendDB suite, tests/test_request_nesting_depth.py).

var (
	putOrder    = []string{"returnValues", "conditionalOperator", "item", "returnValuesOnConditionCheckFailure", "expected", "returnConsumedCapacity", "returnItemCollectionMetrics", "tableName"}
	updateOrder = []string{"expected", "returnConsumedCapacity", "tableName", "returnValues", "conditionalOperator", "returnValuesOnConditionCheckFailure", "attributeUpdates", "returnItemCollectionMetrics", "key"}
	deleteOrder = []string{"returnValues", "conditionalOperator", "returnValuesOnConditionCheckFailure", "expected", "returnConsumedCapacity", "returnItemCollectionMetrics", "key", "tableName"}
)

const maxNameMember = 1024 // the bound of TableName as a member of the API model

// checkOlder makes these checks; order is that of the operation, missing says
// that Item or Key is not given.
func (m *writeMembers) checkOlder(name *string, order []string, missing bool) error {
	var c protocol.Constraints
	for _, member := range order {
		switch member {
		case "returnValues":
			addEnum(&c, member, m.returnValues, "ALL_NEW", "UPDATED_OLD", "ALL_OLD", "NONE", "UPDATED_NEW")
		case "conditionalOperator":
			addEnum(&c, member, m.condOp, "OR", "AND")
		case "returnValuesOnConditionCheckFailure":
			addEnum(&c, member, m.onFailure, "ALL_OLD", "NONE")
		case "returnConsumedCapacity":
			addEnum(&c, member, m.consumed, consumedValues...)
		case "returnItemCollectionMetrics":
			addEnum(&c, member, m.metrics, "SIZE", "NONE")
		case "expected":
			for _, k := range javaNames(m.expected, m.keys("Expected")) {
				addEnum(&c, "expected."+k+".member.comparisonOperator", m.expected[k].ComparisonOperator, comparisonOperators...)
			}
		case "attributeUpdates":
			m.addActions(&c)
		case "item", "key":
			if missing {
				c.Null(member)
			}
		case "tableName":
			switch {
			case name == nil:
				c.Null(member)
			case *name == "":
				c.Value("", member, protocol.MinLength(1))
			case utf8.RuneCountInString(*name) > maxNameMember:
				c.Value(*name, member, protocol.MaxLength(maxNameMember))
			}
		}
	}
	if err := c.Err(); err != nil {
		return err
	}
	switch {
	case strings.HasPrefix(*name, "arn:"):
		return catalog.CheckRequestTableName(name)
	case catalog.NameLength(*name) > maxNameMember:
		c.Value(*name, "tableName", protocol.MaxLength(maxNameMember))
	default:
		catalog.AddNameFaults(&c, *name, "tableName")
	}
	return c.Err()
}

// addActions adds the entries of AttributeUpdates whose Action is not one:
// both forms list them, in this order.
func (m *writeMembers) addActions(c *protocol.Constraints) {
	bad := false
	for _, u := range m.updates {
		bad = bad || u.Action != nil && !validAction(*u.Action)
	}
	if !bad {
		return
	}
	for _, k := range javaNames(m.updates, m.keys("AttributeUpdates")) {
		addEnum(c, "attributeUpdates."+k+".member.action", m.updates[k].Action, updateActions...)
	}
}

var updateActions = []string{"ADD", "DELETE", "PUT"}

func validAction(a api.AttributeAction) bool {
	return a == api.AttributeActionAdd || a == api.AttributeActionPut || a == api.AttributeActionDelete
}

// javaNames returns the names of a map member in the order the service visits
// them, from their order in the request (nil when it is not known).
func javaNames[V any](m map[string]V, keys []string) []string {
	if len(keys) != len(m) {
		keys = sortedNames(m)
	}
	return javamap.Order(keys)
}

// keys returns the names of a map member of the request in the order it gives
// them, nil when they are not known.
func (m *writeMembers) keys(member string) []string {
	if m.order == nil {
		return nil
	}
	return m.order(member)
}

// precheckWrite is requestTableName and parseWrite on a body that holds an
// invalid attribute value.
func (e *Engine) precheckWrite(name *string, m *writeMembers, order []string, data types.Item, v invalidValues) error {
	m.order = func(member string) []string { return protocol.MemberKeys(v.err, member) }
	if v.older() {
		if name != nil && catalog.ForeignTableARN(*name, e.Catalog.Config().Account) {
			return protocol.NewAccessDeniedException(catalog.MsgAccessDenied)
		}
		missing := data == nil && v.at("Item", "Key") == nil
		if err := m.checkOlder(name, order, missing); err != nil {
			return err
		}
	} else if _, err := requestTableName(name); err != nil {
		return err
	}
	_, err := parseWrite(m, v)
	return err
}
