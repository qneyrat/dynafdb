package differential

import (
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Known returns the reason when a difference is one of the deliberate
// differences with DynamoDB Local (documented in the packages' doc.go and
// in docs/dev.md), or "" when it is unexplained. Each rule is narrow: it
// names the operation, the path and the direction of the difference.
func Known(r Result, d Diff) string {
	for _, k := range knownRules {
		if k.match(r, d) {
			return k.reason
		}
	}
	return ""
}

type knownRule struct {
	reason string
	match  func(r Result, d Diff) bool
}

func body(op *Op) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(op.Body, &m)
	return m
}

// capacityEntry is entry i of ConsumedCapacity in our answer, nil without.
func capacityEntry(r Result, i string) map[string]any {
	res, _ := r.Ours.(map[string]any)
	caps, _ := res["ConsumedCapacity"].([]any)
	n, err := strconv.Atoi(i)
	if err != nil || n >= len(caps) {
		return nil
	}
	e, _ := caps[n].(map[string]any)
	return e
}

var (
	reIndexStats = regexp.MustCompile(`(GlobalSecondaryIndexes|LocalSecondaryIndexes)\[\d+\]\.(ItemCount|IndexSizeBytes)$`)
	reCapPath    = regexp.MustCompile(`^ConsumedCapacity\[(\d+)\]\.(CapacityUnits|Table\.CapacityUnits)$`)
	reCapTxn     = regexp.MustCompile(`^ConsumedCapacity\[(\d+)\]\.(CapacityUnits|Table\.CapacityUnits|(GlobalSecondaryIndexes|LocalSecondaryIndexes)\.[^.]+\.CapacityUnits)$`)
	reCapNamed   = regexp.MustCompile(`^ConsumedCapacity\[(\d+)\]\.(?:(Table|GlobalSecondaryIndexes|LocalSecondaryIndexes)\.(?:([^.]+)\.)?)?(Read|Write)CapacityUnits$`)
	reCapWrite   = regexp.MustCompile(`^ConsumedCapacity(\[\d+\])?\.(CapacityUnits|GlobalSecondaryIndexes(\.[^.]+(\.CapacityUnits)?)?)$`)
	reCapQuery   = regexp.MustCompile(`^ConsumedCapacity(\[\d+\])?\.(CapacityUnits|Table\.CapacityUnits|(GlobalSecondaryIndexes|LocalSecondaryIndexes)\.[^.]+\.CapacityUnits)$`)
	reTxnItem    = regexp.MustCompile(`^Responses\[\d+\]\.Item$`)
	reValidTypes = regexp.MustCompile(`valid types: \{([A-Z,]+)\}`)
	reOnDemand   = regexp.MustCompile(`GlobalSecondaryIndexes\[\d+\]\.OnDemandThroughput$`)
)

// Members of a table description: see package catalog, doc.go. A tableWait op
// holds two, under UpdateTable and After.
var (
	reGSISchema   = regexp.MustCompile(`^(?:UpdateTable\.)?TableDescription\.GlobalSecondaryIndexes\[(\d+)\]\.(KeySchema|Projection)$`)
	reServiceDesc = regexp.MustCompile(`^(UpdateTable\.|After\.)?(TableDescription|Table)\.(WarmThroughput|TableThroughputModeSummary|GlobalSecondaryIndexes\[\d+\]\.WarmThroughput)$`)
	reGSICapacity = regexp.MustCompile(`^(UpdateTable\.|After\.)?(TableDescription|Table)\.GlobalSecondaryIndexes\[\d+\]\.ProvisionedThroughput$`)
	reDropped     = regexp.MustCompile(`^TableDescription\.(AttributeDefinitions|KeySchema|GlobalSecondaryIndexes|LocalSecondaryIndexes)$`)
)

var knownRules = []knownRule{
	{"descriptions show the warm throughput and the throughput mode, as the real service does; DynamoDB Local has neither (package catalog, doc.go)", func(r Result, d Diff) bool {
		return d.Oracle == nil && reServiceDesc.MatchString(d.Path)
	}},
	{"an on-demand GSI shows a ProvisionedThroughput of 0, as the real service does (package catalog, doc.go)", func(r Result, d Diff) bool {
		return d.Oracle == nil && reGSICapacity.MatchString(d.Path) && canon(d.Ours) == `{"ReadCapacityUnits":0,"WriteCapacityUnits":0}`
	}},
	{"DeleteTable answers without the schema and the indexes, as the real service does (package catalog, doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "DeleteTable" && d.Ours == nil && reDropped.MatchString(d.Path)
	}},
	{"UpdateTable answers UPDATING, as the real service does; DynamoDB Local ACTIVE for a change it applies at once (package catalog, doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "UpdateTable" && (d.Path == "TableDescription.TableStatus" || d.Path == "UpdateTable.TableDescription.TableStatus") && d.Oracle == "ACTIVE" && d.Ours == "UPDATING"
	}},
	{"an index being deleted has no KeySchema or Projection, as on the real service (package catalog, Describe)", func(r Result, d Diff) bool {
		m := reGSISchema.FindStringSubmatch(d.Path)
		if r.Op.Target != "UpdateTable" || m == nil || d.Ours != nil {
			return false
		}
		out, _ := r.Ours.(map[string]any)
		if u, ok := out["UpdateTable"].(map[string]any); ok {
			out = u
		}
		desc, _ := out["TableDescription"].(map[string]any)
		l, _ := desc["GlobalSecondaryIndexes"].([]any)
		i, _ := strconv.Atoi(m[1])
		if i >= len(l) {
			return false
		}
		ix, _ := l[i].(map[string]any)
		return ix["IndexStatus"] == "DELETING"
	}},
	{"UpdateTable and UpdateTimeToLive name the table or the attribute after DynamoDB Local's text, as the real service does (packages catalog and ttl)", func(r Result, d Diff) bool {
		a, _ := d.Oracle.(string)
		b, _ := d.Ours.(string)
		switch {
		case !strings.HasSuffix(d.Path, "message"):
			return false
		case r.Op.Target == "UpdateTable" && a == catalog.MsgStreamAlreadyEnabled:
			return strings.HasPrefix(b, a+": TableName: ")
		case r.Op.Target == "UpdateTimeToLive" && a == "TimeToLive is active on a different AttributeName":
			return strings.HasPrefix(b, a+": current AttributeName is ")
		}
		return false
	}},
	{"index ItemCount and IndexSizeBytes are not maintained (always 0, catalog doc.go)", func(r Result, d Diff) bool {
		return reIndexStats.MatchString(d.Path) && canon(d.Ours) == "0"
	}},
	{"DeleteTable answers DELETING (real service), DynamoDB Local ACTIVE (docs/dev.md)", func(r Result, d Diff) bool {
		return r.Op.Target == "DeleteTable" && strings.HasSuffix(d.Path, "TableDescription.TableStatus") && d.Ours == "DELETING"
	}},
	{"DynamoDB Local returns ConsumedCapacity for a DeleteItem of a missing item even unrequested (docs/dev.md)", func(r Result, d Diff) bool {
		if r.Op.Target != "DeleteItem" || d.Path != "ConsumedCapacity" || d.Ours != nil {
			return false
		}
		rcc, _ := body(r.Op)["ReturnConsumedCapacity"].(string)
		return rcc == "" || rcc == "NONE"
	}},
	{"DynamoDB Local charges 2 WCU for a DeleteRequest of a missing item in BatchWriteItem, we charge 1 (package capacity)", func(r Result, d Diff) bool {
		if r.Op.Target != "BatchWriteItem" {
			return false
		}
		m := reCapPath.FindStringSubmatch(d.Path)
		if m == nil {
			return false
		}
		a, okA := d.Oracle.(float64)
		b, okB := d.Ours.(float64)
		if !okA || !okB || a <= b {
			return false
		}
		// The table of this entry, from our answer (sorted by table name).
		res, _ := r.Ours.(map[string]any)
		caps, _ := res["ConsumedCapacity"].([]any)
		var i int
		for j := range m[1] {
			i = i*10 + int(m[1][j]-'0')
		}
		if i >= len(caps) {
			return false
		}
		table, _ := caps[i].(map[string]any)["TableName"].(string)
		reqs, _ := body(r.Op)["RequestItems"].(map[string]any)
		deletes := 0
		for name, l := range reqs {
			if slot := strings.TrimPrefix(strings.Trim(name, "@"), "T"); !strings.HasSuffix(table, "_t"+slot) {
				continue
			}
			ws, _ := l.([]any)
			for _, w := range ws {
				if _, ok := w.(map[string]any)["DeleteRequest"]; ok {
					deletes++
				}
			}
		}
		return a-b <= float64(deletes)
	}},
	{"a GSI created by UpdateTable on DynamoDB Local shows OnDemandThroughput -1/-1, one created by CreateTable does not; not reproduced (unverified on the real service)", func(r Result, d Diff) bool {
		return reOnDemand.MatchString(d.Path) && d.Ours == nil
	}},
	{"BatchWriteItem with invalid items in several tables: which table DynamoDB Local reports first depends on its internal map order", func(r Result, d Diff) bool {
		if r.Op.Target != "BatchWriteItem" || d.Path != "message" || errType(r.Oracle) != "ValidationException" || errType(r.Ours) != "ValidationException" {
			return false
		}
		reqs, _ := body(r.Op)["RequestItems"].(map[string]any)
		return len(reqs) > 1
	}},
	{"BatchWriteItem: an item to put without its sort key does not match the schema, as on the real service (ExtendDB suite, tests/test_expression_semantics.py)", func(r Result, d Diff) bool {
		return r.Op.Target == "BatchWriteItem" && d.Path == "message" && d.Oracle == "One of the required keys was not given a value" && d.Ours == "The provided key element does not match the schema"
	}},
	{"TransactWriteItems: an Update that cannot apply to its item is a ValidationError reason, as on the real service; DynamoDB Local fails the request with its message, as it does for a key that does not fit the key schema (package txn doc.go)", func(r Result, d Diff) bool {
		if r.Op.Target != "TransactWriteItems" || errType(r.Oracle) != "ValidationException" || errType(r.Ours) != "TransactionCanceledException" {
			return false
		}
		switch d.Path {
		case "error", "message", "CancellationReasons":
		default:
			return false
		}
		m, _ := r.Oracle.(map[string]any)
		msg, _ := m["message"].(string)
		// The keys of every action come before what depends on an item and
		// before an empty index key.
		switch {
		case strings.HasPrefix(msg, msgEmptyIndexKey), runTimeUpdateError(msg), msg == "One of the required keys was not given a value":
			if onlyKeyFault(r.Ours) {
				return true
			}
		}
		for _, ours := range reasonMessages(r.Ours) {
			if ours == msg || indexKeyWording(msg, ours) || keyWording(msg, ours) {
				return true
			}
		}
		return false
	}},
	{"TransactWriteItems: the first key fault is the only reason, as on the real service; DynamoDB Local gives those of the other actions too, or of another one (package txn doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "TransactWriteItems" && errType(r.Oracle) == "TransactionCanceledException" && errType(r.Ours) == "TransactionCanceledException" &&
			(d.Path == "message" || strings.HasPrefix(d.Path, "CancellationReasons")) && onlyKeyFault(r.Ours)
	}},
	{"TransactGetItems: DynamoDB Local fails the request for a key of a wrong type or too large, the real service gives a ValidationError reason (package txn doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "TransactGetItems" && errType(r.Oracle) == "ValidationException" && errType(r.Ours) == "TransactionCanceledException" && onlyKeyFault(r.Ours) &&
			(d.Path == "error" || d.Path == "message" || d.Path == "CancellationReasons")
	}},
	{"TransactGetItems leaves out an Item of which the projection keeps nothing, as the real service; DynamoDB Local sends {} (package txn doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "TransactGetItems" && reTxnItem.MatchString(d.Path) && canon(d.Oracle) == "{}" && d.Ours == nil
	}},
	{"an index key of a wrong type is worded with its name, types and index, as on the real service (package index doc.go)", func(r Result, d Diff) bool {
		a, _ := d.Oracle.(string)
		b, _ := d.Ours.(string)
		return strings.HasSuffix(strings.ToLower(d.Path), "message") && indexKeyWording(a, b)
	}},
	{"attribute_type lists the valid types in the real service's order (package expr doc.go)", func(r Result, d Diff) bool {
		a, _ := d.Oracle.(string)
		b, _ := d.Ours.(string)
		if !strings.HasSuffix(d.Path, "message") || !strings.Contains(a, "Invalid attribute type name found; ") {
			return false
		}
		switch r.Op.Target {
		case "PutItem", "UpdateItem", "DeleteItem":
			b = strings.TrimPrefix(b, protocol.ValidationErrorPrefix)
		}
		return sortTypes(a) == sortTypes(b)
	}},
	{"ReturnItemCollectionMetrics SIZE is answered for every write of a table with an LSI, as on the real service (package engine doc.go)", func(r Result, d Diff) bool {
		return d.Path == "ItemCollectionMetrics" && d.Oracle == nil && body(r.Op)["ReturnItemCollectionMetrics"] == "SIZE"
	}},
	{"a key that does not fit the key schema is worded as on the real service (package types, key.go)", func(r Result, d Diff) bool {
		a, _ := d.Oracle.(string)
		b, _ := d.Ours.(string)
		return strings.HasSuffix(d.Path, "message") && keyWording(a, b)
	}},
	{"UPDATED_OLD and UPDATED_NEW return the paths of the actions only, as the real service; DynamoDB Local sometimes more of the map (package expr doc.go)", func(r Result, d Diff) bool {
		rv, _ := body(r.Op)["ReturnValues"].(string)
		return r.Op.Target == "UpdateItem" && strings.HasPrefix(rv, "UPDATED_") && strings.HasPrefix(d.Path, "Attributes.") && strings.Contains(d.Path, ".M.") && d.Ours == nil
	}},
	{"UPDATED_OLD and UPDATED_NEW return the list elements of the actions only, as the real service; DynamoDB Local the whole list (package expr, ReturnedAttributes)", func(r Result, d Diff) bool {
		rv, _ := body(r.Op)["ReturnValues"].(string)
		return r.Op.Target == "UpdateItem" && strings.HasPrefix(rv, "UPDATED_") && strings.HasPrefix(d.Path, "Attributes.") && partOfList(d.Ours, d.Oracle)
	}},
	{"BatchGetItem charges the minimum read for an absent key, as the real service; DynamoDB Local nothing (package engine doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "BatchGetItem" && strings.HasPrefix(d.Path, "ConsumedCapacity") && absentKeysCharged(r)
	}},
	{"DynamoDB Local failed on its own (500, or a lost table); the episode is aborted", func(r Result, d Diff) bool {
		return r.Abort != ""
	}},
	{"out of this domain: DeleteTable answers ItemCount and TableSizeBytes 0, DynamoDB Local the last values (catalog)", func(r Result, d Diff) bool {
		return r.Op.Target == "DeleteTable" && (d.Path == "TableDescription.ItemCount" || d.Path == "TableDescription.TableSizeBytes") && canon(d.Ours) == "0"
	}},
	{"DynamoDB Local charges a GSI with a sort key for items that carry only one of its two key attributes (not in the index; package index doc.go)", func(r Result, d Diff) bool {
		if len(r.Op.RangeGSIs) == 0 || !reCapWrite.MatchString(d.Path) {
			return false
		}
		a, _ := d.Oracle.(float64)
		b, _ := d.Ours.(float64)
		if d.Ours != nil && a <= b {
			return false
		}
		for _, g := range r.Op.RangeGSIs {
			for _, it := range append(append([]any{}, r.Before...), r.After...) {
				if partialKey(it, g) {
					return true
				}
			}
		}
		return false
	}},
	{"TransactWriteItems with two actions on one item and an empty index key: we find the first before any item is read (package txn doc.go), DynamoDB Local the second; which one the real service gives is not measured", func(r Result, d Diff) bool {
		msg, _ := d.Oracle.(string)
		return r.Op.Target == "TransactWriteItems" && d.Path == "message" && errType(r.Oracle) == "ValidationException" &&
			strings.HasPrefix(msg, msgEmptyIndexKey) && d.Ours == txn.MsgDuplicateItem
	}},
	{"TransactWriteItems with an empty index key and an Update that cannot apply: we find the first before any item is read (package txn doc.go), DynamoDB Local the second when it reads the items; both refuse the request", func(r Result, d Diff) bool {
		msg, _ := d.Oracle.(string)
		ours, _ := d.Ours.(string)
		return r.Op.Target == "TransactWriteItems" && d.Path == "message" && errType(r.Oracle) == "ValidationException" && errType(r.Ours) == "ValidationException" &&
			runTimeUpdateError(msg) && strings.HasPrefix(ours, msgEmptyIndexKey)
	}},
	{"TransactWriteItems with two actions on one item: DynamoDB Local evaluates first a failing ConditionCheck, and cancels, or an Update that cannot apply and fails with its message; we reject the request as documented (ValidationException)", func(r Result, d Diff) bool {
		m, _ := r.Ours.(map[string]any)
		if r.Op.Target != "TransactWriteItems" || m["message"] != txn.MsgDuplicateItem {
			return false
		}
		msg, _ := d.Oracle.(string)
		return errType(r.Oracle) == "TransactionCanceledException" ||
			errType(r.Oracle) == "ValidationException" && d.Path == "message" && runTimeUpdateError(msg)
	}},
	{"TransactGetItems key errors: DynamoDB Local sends the key message without CancellationReasons, we send a ValidationError reason (package txn doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "TransactGetItems" && errType(r.Oracle) == "TransactionCanceledException" && errType(r.Ours) == "TransactionCanceledException" &&
			(d.Path == "message" || d.Path == "CancellationReasons")
	}},
	{"IdempotentParameterMismatchException: DynamoDB Local's message is empty, we send the real service's text (package txn doc.go)", func(r Result, d Diff) bool {
		return d.Path == "message" && errType(r.Oracle) == "IdempotentParameterMismatchException" && errType(r.Ours) == "IdempotentParameterMismatchException" && d.Oracle == ""
	}},
	{"Scan on an index: we charge the projected entries and the base-item fetches, DynamoDB Local whole items (package engine doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "Scan" && body(r.Op)["IndexName"] != nil && strings.HasPrefix(d.Path, "ConsumedCapacity")
	}},
	{"out of this domain (reported): UpdateItem checks a key attribute update before the condition, DynamoDB Local after it", func(r Result, d Diff) bool {
		m, _ := r.Ours.(map[string]any)
		msg, _ := m["message"].(string)
		return r.Op.Target == "UpdateItem" && errType(r.Oracle) == "ConditionalCheckFailedException" && strings.Contains(msg, "This attribute is part of the key")
	}},
	{"parallel Scan: items fall into segments by hash, which differs from DynamoDB Local's, so the per-segment page minimums differ", func(r Result, d Diff) bool {
		return r.Op.Kind == KindScanAll && r.Op.Segments > 0 && strings.HasPrefix(d.Path, "ConsumedCapacity")
	}},
	{"Scan with Limit: the scan order differs (hash), so items group into other pages and the per-page rounding of read units differs", func(r Result, d Diff) bool {
		if r.Op.Kind != KindScanAll || r.Op.Segments > 0 || body(r.Op)["Limit"] == nil || !strings.HasPrefix(d.Path, "ConsumedCapacity") {
			return false
		}
		a, _ := d.Oracle.(float64)
		b, _ := d.Ours.(float64)
		m, _ := r.Ours.(map[string]any)
		pages, _ := m["Pages"].(float64)
		return a-b <= pages*0.5 && b-a <= pages*0.5
	}},
	{"Query: one side ends with an empty page; DynamoDB Local returns a LastEvaluatedKey at the end of an equality range and omits it at some other far bounds, we omit it whenever no further key can match (package engine doc.go)", func(r Result, d Diff) bool {
		if r.Op.Kind != KindQueryAll || (d.Path != "Pages" && !strings.HasPrefix(d.Path, "ConsumedCapacity")) {
			return false
		}
		a, _ := r.Oracle.(map[string]any)
		b, _ := r.Ours.(map[string]any)
		pa, _ := a["Pages"].(float64)
		pb, _ := b["Pages"].(float64)
		if pa-pb != 1 && pb-pa != 1 {
			return false
		}
		for _, k := range []string{"Items", "Count", "ScannedCount"} {
			if canon(a[k]) != canon(b[k]) {
				return false
			}
		}
		if d.Path == "Pages" {
			return true
		}
		// The capacity lists differ by the extra page's entry only.
		ca, _ := a["ConsumedCapacity"].([]any)
		cb, _ := b["ConsumedCapacity"].([]any)
		long, short := ca, cb
		if len(cb) > len(ca) {
			long, short = cb, ca
		}
		return len(long) == len(short)+1 && canon(long[:len(short)]) == canon(short)
	}},
	{"UpdateItem: DynamoDB Local stores an LSI sort key of the wrong type, we refuse it with the PutItem message (package index doc.go)", func(r Result, d Diff) bool {
		m, _ := r.Ours.(map[string]any)
		msg, _ := m["message"].(string)
		return r.Op.Target == "UpdateItem" && errType(r.Oracle) == "" && indexKeyWording(msgIndexKeyType, msg)
	}},
	{"DynamoDB Local shows the stream of a deleted table (DISABLED) on a new table of the same name without stream", func(r Result, d Diff) bool {
		m, _ := r.Ours.(map[string]any)
		o, _ := r.Oracle.(map[string]any)
		st, _ := o["Stream"].(map[string]any)
		return r.Op.Kind == KindStream && r.Op.NeverStream && m["stream"] == "none" && st["StreamStatus"] == "DISABLED"
	}},
	{"TTL deletion record: DynamoDB Local sends eventName UNKNOWN_TO_SDK_VERSION without userIdentity; we send REMOVE with userIdentity Service/dynamodb.amazonaws.com, as the real service documents", func(r Result, d Diff) bool {
		if r.Op.Kind != KindStream {
			return false
		}
		switch {
		case strings.HasSuffix(d.Path, ".eventName"):
			return d.Oracle == "UNKNOWN_TO_SDK_VERSION" && d.Ours == "REMOVE"
		case strings.HasSuffix(d.Path, ".userIdentity"):
			return d.Oracle == nil && canon(d.Ours) == `{"PrincipalId":"dynamodb.amazonaws.com","Type":"Service"}`
		}
		return false
	}},
	{"out of this domain (reported): DynamoDB Local keeps the scale of arithmetic results (4.0, 0.0); stored numbers are normalized by both (4, 0)", func(r Result, d Diff) bool {
		a, okA := d.Oracle.(string)
		b, okB := d.Ours.(string)
		return okA && okB && strings.HasSuffix(d.Path, ".N") && strings.Contains(a, ".") && trimZeros(a) == b
	}},
	{"BatchGetItem with invalid keys in several tables: which table DynamoDB Local reports first depends on its internal map order", func(r Result, d Diff) bool {
		if r.Op.Target != "BatchGetItem" || !strings.HasSuffix(d.Path, "message") || errType(r.Oracle) != "ValidationException" || errType(r.Ours) != "ValidationException" {
			return false
		}
		reqs, _ := body(r.Op)["RequestItems"].(map[string]any)
		return len(reqs) > 1
	}},
	{"a transaction names its read or write units beside CapacityUnits, as the real service does (package engine, TransactionCapacity)", func(r Result, d Diff) bool {
		m := reCapNamed.FindStringSubmatch(d.Path)
		if m == nil || d.Oracle != nil || r.Op.Target != "TransactWriteItems" && (r.Op.Target != "TransactGetItems" || m[4] != "Read") {
			return false
		}
		u := capacityEntry(r, m[1])
		for _, k := range m[2:4] {
			if k != "" {
				u, _ = u[k].(map[string]any)
			}
		}
		return u["CapacityUnits"] != nil && canon(u["CapacityUnits"]) == canon(d.Ours)
	}},
	{"TransactWriteItems charges the indexes as an UpdateItem, as the real service does; DynamoDB Local doubles their units (package capacity, ScaleTable)", func(r Result, d Diff) bool {
		m := reCapTxn.FindStringSubmatch(d.Path)
		if r.Op.Target != "TransactWriteItems" || m == nil || m[2] == "Table.CapacityUnits" {
			return false
		}
		a, okA := d.Oracle.(float64)
		b, okB := d.Ours.(float64)
		if !okA || !okB || a <= b || a > 2*b {
			return false
		}
		if m[2] != "CapacityUnits" {
			return true // the units of one index
		}
		// The total of a table with an index: no more than the units of the
		// indexes, when the answer shows them, and less than twice ours, since
		// the table's own units are doubled on both sides.
		u := capacityEntry(r, m[1])
		name, _ := u["TableName"].(string)
		if !r.Indexed[name] || a >= 2*b {
			return false
		}
		if u["Table"] == nil {
			return true
		}
		sum := 0.0
		for _, k := range []string{"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} {
			ix, _ := u[k].(map[string]any)
			for _, x := range ix {
				n, _ := x.(map[string]any)["CapacityUnits"].(float64)
				sum += n
			}
		}
		return a-b <= sum
	}},
	{"TransactWriteItems capacity with several actions on a table, or a Delete of a missing item: DynamoDB Local aggregates per-item units in its own way (often once for equal amounts or for new items, not by value alone: probed 2026-12-21) and charges 1, not 2, for a Delete of a missing item; we charge every item (package txn doc.go)", func(r Result, d Diff) bool {
		m := reCapTxn.FindStringSubmatch(d.Path)
		if r.Op.Target != "TransactWriteItems" || m == nil {
			return false
		}
		a, okA := d.Oracle.(float64)
		b, okB := d.Ours.(float64)
		if !okA || !okB || a >= b {
			return false
		}
		res, _ := r.Ours.(map[string]any)
		caps, _ := res["ConsumedCapacity"].([]any)
		i, _ := strconv.Atoi(m[1])
		if i >= len(caps) {
			return false
		}
		table, _ := caps[i].(map[string]any)["TableName"].(string)
		items, _ := body(r.Op)["TransactItems"].([]any)
		if len(r.Before) != len(items) {
			return false
		}
		actions, deletes := 0, 0
		for j, it := range items {
			for kind, act := range it.(map[string]any) {
				name, _ := act.(map[string]any)["TableName"].(string)
				if slot := strings.TrimPrefix(strings.Trim(name, "@"), "T"); !strings.HasSuffix(table, "_t"+slot) {
					continue
				}
				actions++
				if kind == "Delete" && r.Before[j] == nil {
					deletes++
				}
			}
		}
		return a > 0 && (actions > 1 || deletes > 0)
	}},
	{"a missing table is worded as the real service does (docs/dev.md)", func(r Result, d Diff) bool {
		if d.Oracle != "Cannot do operations on a non-existent table" {
			return false
		}
		ours, _ := d.Ours.(string)
		return (d.Path == "message" || d.Path == "failed.message") && ours == catalog.MsgTableNotFound ||
			d.Path == "DescribeTable.message" && strings.HasPrefix(ours, catalog.MsgTableNotFound+": Table: ")
	}},
	{"the types of the index keys are checked before their values, as on the real service; DynamoDB Local takes each index in turn (package index, ValidateItem)", func(r Result, d Diff) bool {
		a, _ := d.Oracle.(string)
		b, _ := d.Ours.(string)
		return (r.Op.Target == "PutItem" || r.Op.Target == "BatchWriteItem") && d.Path == "message" &&
			strings.HasPrefix(a, msgEmptyIndexKey) && indexKeyWording(msgIndexKeyType, b)
	}},
	{"UpdateItem checks the type of an index key that the statement gives before it reads the item, as the real service does; DynamoDB Local after the update (package engine, keypaths.go)", func(r Result, d Diff) bool {
		a, _ := d.Oracle.(string)
		b, _ := d.Ours.(string)
		return r.Op.Target == "UpdateItem" && d.Path == "message" && runTimeUpdateError(a) && indexKeyWording(msgIndexKeyType, b)
	}},
	{"a ReturnValues that PutItem and DeleteItem do not take is worded as the real service does (package engine doc.go)", func(r Result, d Diff) bool {
		return (r.Op.Target == "PutItem" || r.Op.Target == "DeleteItem") && d.Path == "message" &&
			d.Oracle == "Return values set to invalid value" && d.Ours == engine.MsgReturnValuesPut
	}},
	{"PutItem, UpdateItem and DeleteItem prefix what they check before the table lookup, as the real service does (package engine, request.go)", func(r Result, d Diff) bool {
		oracle, ours, ok := prefixedWrite(r, d)
		return ok && ours == oracle
	}},
	{"a page of a Query that reads nothing costs one minimum read, as on the real service; DynamoDB Local charges 0 (package engine doc.go)", func(r Result, d Diff) bool {
		return r.Op.Target == "Query" && reCapQuery.MatchString(d.Path) && canon(d.Oracle) == "0" && (canon(d.Ours) == "0.5" || canon(d.Ours) == "1")
	}},
	{"Query: conditions on other attributes than the key are counted, and the missed key attribute is named, as on the real service (package expr, CheckKeyLeaves)", func(r Result, d Diff) bool {
		if r.Op.Target != "Query" || !strings.HasSuffix(d.Path, "message") {
			return false
		}
		const missed = "Query condition missed key schema element"
		ours, _ := d.Ours.(string)
		switch {
		case strings.HasPrefix(ours, missed+": "):
			return d.Oracle == missed
		case strings.HasPrefix(ours, "The number of query conditions ("):
			return d.Oracle == missed || d.Oracle == "Query key condition not supported"
		}
		return false
	}},
	{"Query of an index with an empty key value has the message of a table's key, as on the real service (package engine, checkKeyValues)", func(r Result, d Diff) bool {
		oracle, _ := d.Oracle.(string)
		ours, _ := d.Ours.(string)
		_, name, index := strings.Cut(oracle, ", IndexKey: ")
		return r.Op.Target == "Query" && strings.HasSuffix(d.Path, "message") && index &&
			strings.HasPrefix(oracle, msgEmptyIndexKey) &&
			strings.HasPrefix(ours, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty ") &&
			strings.HasSuffix(ours, " value. Key: "+name)
	}},
	{"PutItem, UpdateItem and DeleteItem check the expressions before the keys, as the real service does; DynamoDB Local the keys first (package engine, request.go)", func(r Result, d Diff) bool {
		oracle, ours, ok := prefixedWrite(r, d)
		if !ok || !strings.HasPrefix(ours, "Invalid ConditionExpression: ") && !strings.HasPrefix(ours, "Invalid UpdateExpression: ") {
			return false
		}
		return oracle == "The number of conditions on the keys is invalid" || oracle == "The provided key element does not match the schema" ||
			r.Op.Target == "PutItem" && (strings.HasPrefix(oracle, msgEmptyIndexKey) || oracle == msgIndexKeyType)
	}},
	{"UpdateItem, and an Update of TransactWriteItems, check the whole ConditionExpression before the UpdateExpression, as the real service does (package engine, request.go)", func(r Result, d Diff) bool {
		oracle, ours, ok := prefixedWrite(r, d)
		if r.Op.Target == "TransactWriteItems" && d.Path == "message" {
			oracle, _ = d.Oracle.(string)
			ours, ok = d.Ours.(string)
		}
		return ok && strings.HasPrefix(oracle, "Invalid UpdateExpression: ") && strings.HasPrefix(ours, "Invalid ConditionExpression: ")
	}},
	{"TransactWriteItems checks the expressions of every action before the size of an update, as the real service does; DynamoDB Local action by action (package txn doc.go)", func(r Result, d Diff) bool {
		ours, _ := d.Ours.(string)
		return r.Op.Target == "TransactWriteItems" && d.Path == "message" && d.Oracle == types.MsgUpdateItemTooLarge &&
			(strings.HasPrefix(ours, "Invalid ConditionExpression: ") || strings.HasPrefix(ours, "Invalid UpdateExpression: "))
	}},
}

// prefixedWrite returns the two messages of a ValidationException of
// PutItem, UpdateItem or DeleteItem that ours prefixes, ours without the
// prefix.
func prefixedWrite(r Result, d Diff) (oracle, ours string, ok bool) {
	switch r.Op.Target {
	case "PutItem", "UpdateItem", "DeleteItem":
	default:
		return "", "", false
	}
	if d.Path != "message" || errType(r.Oracle) != "ValidationException" || errType(r.Ours) != "ValidationException" {
		return "", "", false
	}
	oracle, _ = d.Oracle.(string)
	ours, _ = d.Ours.(string)
	ours, ok = strings.CutPrefix(ours, protocol.ValidationErrorPrefix)
	return oracle, ours, ok
}

// msgIndexKeyType is DynamoDB Local's text for an index key of a wrong type.
const msgIndexKeyType = "One or more parameter values were invalid: Type mismatch for Index Key"

// msgEmptyIndexKey begins its text for an empty index key in an item.
const msgEmptyIndexKey = "One or more parameter values are not valid. A value specified for a secondary index key is not supported."

// runTimeUpdateError reports a message that depends on the item an update
// applies to.
func runTimeUpdateError(msg string) bool {
	switch msg {
	case expr.MsgUpdateMissing, expr.MsgUpdateBadType, expr.MsgUpdateInvalidPath:
		return true
	}
	return false
}

// partOfList reports a list ours made of some elements of a longer one, in
// the same order.
func partOfList(ours, oracle any) bool {
	a, okA := ours.([]any)
	b, okB := oracle.([]any)
	if !okA || !okB || len(a) == 0 || len(a) >= len(b) {
		return false
	}
	for _, v := range b {
		if len(a) > 0 && canon(v) == canon(a[0]) {
			a = a[1:]
		}
	}
	return len(a) == 0
}

func indexKeyWording(oracle, ours string) bool {
	return oracle == msgIndexKeyType && strings.HasPrefix(ours, msgIndexKeyType+" ") && strings.Contains(ours, " IndexName: ")
}

// keyWording reports DynamoDB Local's and the real service's texts for a key
// that does not fit the key schema.
func keyWording(oracle, ours string) bool {
	switch oracle {
	case "The number of conditions on the keys is invalid":
		return ours == "The provided key element does not match the schema"
	case "One of the required keys was not given a value":
		return strings.HasPrefix(ours, "One or more parameter values were invalid: Missing the key ")
	case "One or more parameter values were invalid: Type mismatch for key":
		return strings.HasPrefix(ours, oracle+" ") && strings.Contains(ours, " expected: ")
	case "Invalid attribute value type":
		return ours == "The provided key element does not match the schema" ||
			strings.HasPrefix(ours, "One or more parameter values were invalid: Type mismatch for key ")
	}
	return false
}

// reasonMessages returns the messages of the ValidationError reasons of a
// TransactionCanceledException.
func reasonMessages(answer any) []string {
	m, _ := answer.(map[string]any)
	l, _ := m["CancellationReasons"].([]any)
	var out []string
	for _, e := range l {
		r, _ := e.(map[string]any)
		if msg, _ := r["Message"].(string); r["Code"] == "ValidationError" {
			out = append(out, msg)
		}
	}
	return out
}

// onlyKeyFault reports a transaction cancelled for one key fault, every
// other reason None.
func onlyKeyFault(answer any) bool {
	msgs := reasonMessages(answer)
	m, _ := answer.(map[string]any)
	l, _ := m["CancellationReasons"].([]any)
	none := 0
	for _, e := range l {
		if r, _ := e.(map[string]any); r["Code"] == "None" {
			none++
		}
	}
	if len(msgs) != 1 || none != len(l)-1 {
		return false
	}
	return msgs[0] == "The provided key element does not match the schema" ||
		strings.Contains(msgs[0], "This attribute is part of the key") ||
		strings.HasPrefix(msgs[0], msgIndexKeyType+" ") ||
		strings.HasPrefix(msgs[0], "One or more parameter values were invalid: Type mismatch for key ") ||
		strings.HasPrefix(msgs[0], "One or more parameter values were invalid: Missing the key ") ||
		msgs[0] == types.MsgHashKeyTooLarge || msgs[0] == types.MsgRangeKeyTooLarge
}

// sortTypes sorts the list of valid types in a message of attribute_type.
func sortTypes(msg string) string {
	return reValidTypes.ReplaceAllStringFunc(msg, func(s string) string {
		l := strings.Split(reValidTypes.FindStringSubmatch(s)[1], ",")
		sort.Strings(l)
		return strings.Join(l, ",")
	})
}

// absentKeysCharged reports whether, table by table, we charge at least
// what DynamoDB Local does, and at most one minimum read more per key.
func absentKeysCharged(r Result) bool {
	units := func(answer any) map[string]float64 {
		m, _ := answer.(map[string]any)
		l, _ := m["ConsumedCapacity"].([]any)
		out := map[string]float64{}
		for _, e := range l {
			c, _ := e.(map[string]any)
			name, _ := c["TableName"].(string)
			u, _ := c["CapacityUnits"].(float64)
			out[name] += u
		}
		return out
	}
	oracle, ours := units(r.Oracle), units(r.Ours)
	keys := 0
	reqs, _ := body(r.Op)["RequestItems"].(map[string]any)
	for _, q := range reqs {
		m, _ := q.(map[string]any)
		l, _ := m["Keys"].([]any)
		keys += len(l)
	}
	for name, u := range oracle {
		if v, ok := ours[name]; !ok || v < u {
			return false
		}
	}
	more := 0.0
	for name, v := range ours {
		more += v - oracle[name]
	}
	return more <= float64(keys)
}

func partialKey(item any, g [2]string) bool {
	m, ok := item.(map[string]any)
	if !ok {
		return false
	}
	_, h := m[g[0]]
	_, s := m[g[1]]
	return h != s
}

// trimZeros removes the trailing fractional zeros of a decimal ("4.0" ->
// "4", "-1.50" -> "-1.5", "0.0" -> "0").
func trimZeros(s string) string {
	if !strings.Contains(s, ".") || strings.ContainsAny(s, "eE") {
		return s
	}
	s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	if s == "-0" || s == "" {
		return "0"
	}
	return s
}
