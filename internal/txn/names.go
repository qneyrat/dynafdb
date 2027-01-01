package txn

import (
	"fmt"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// The table names of a transaction are checked together, before anything
// else in its entries: names out of 1 to 1024 characters first
// (TransactItems, counted from 0), then every other fault (transactItems,
// counted from 1).

// namedMember is the TableName of one operation of an entry.
type namedMember struct {
	i      int
	action string // as in the request: "Put"
	name   *string
}

func checkNames(names []namedMember) error {
	var bounds, faults protocol.Constraints
	for _, n := range names {
		if n.name == nil {
			continue // a later check
		}
		if catalog.AddNameBounds(&bounds, *n.name, fmt.Sprintf("TransactItems.%d.member.%s.TableName", n.i, n.action)) {
			continue
		}
		member := string(n.action[0]+'a'-'A') + n.action[1:]
		catalog.AddRequestNameFaults(&faults, *n.name, fmt.Sprintf("transactItems.%d.member.%s.tableName", n.i+1, member))
	}
	if err := bounds.Err(); err != nil {
		return err
	}
	return faults.Err()
}

func checkGetNames(items []api.TransactGetItem) error {
	var names []namedMember
	for i, it := range items {
		if it.Get != nil {
			names = append(names, namedMember{i, "Get", it.Get.TableName})
		}
	}
	return checkNames(names)
}

// checkWriteNames also refuses first an entry without any operation.
func checkWriteNames(items []api.TransactWriteItem) error {
	var names []namedMember
	for i, it := range items {
		n := len(names)
		if it.ConditionCheck != nil {
			names = append(names, namedMember{i, "ConditionCheck", it.ConditionCheck.TableName})
		}
		if it.Put != nil {
			names = append(names, namedMember{i, "Put", it.Put.TableName})
		}
		if it.Delete != nil {
			names = append(names, namedMember{i, "Delete", it.Delete.TableName})
		}
		if it.Update != nil {
			names = append(names, namedMember{i, "Update", it.Update.TableName})
		}
		if len(names) == n {
			var c protocol.Constraints
			c.Value("", "transactItems", "TransactWriteRequest should contain Delete or Put or Update or ConditionCheck")
			return c.Err()
		}
	}
	return checkNames(names)
}
