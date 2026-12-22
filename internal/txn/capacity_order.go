package txn

import (
	"sort"
	"time"

	"github.com/qneyrat/dynafdb/internal/capacity"
)

// oldestFirst orders the ConsumedCapacity entries of a transaction by table
// creation time, oldest first, whatever the order of the request: Amazon
// DynamoDB does so for TransactGetItems and TransactWriteItems (measured by
// the ExtendDB suite, tests/test_transact_capacity_order.py; DynamoDB Local
// passes the TransactGetItems cases). created maps a table name to its
// CreatedAt; entries of equal times keep their order.
func oldestFirst(cs []capacity.Consumed, created map[string]time.Time) {
	sort.SliceStable(cs, func(i, j int) bool {
		return created[cs[i].TableName].Before(created[cs[j].TableName])
	})
}
