package engine

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The request stage: every check of PutItem, UpdateItem, DeleteItem, GetItem,
// Query and Scan that the service makes before it looks the table up. A
// request with a fault here is a ValidationException even when its table does
// not exist. Each operation runs, in this order:
//
//	requestTableName  TableName alone (Query, Scan: readMembers.requestTable,
//	                  with IndexName and the ranges of the numbers)
//	parse*            the request stage (parseWrite, parseGet, parseRead):
//	                  members of the API model, then legacy and expression
//	                  parameters mixed, names, values, expressions
//	Catalog.Get       ResourceNotFoundException
//	bind*             what needs the table: item size, keys, indexes, key
//	                  condition, key paths, start key (bindPut, bindUpdate, bindDelete,
//	                  GetItem, bindQuery, bindScan)
//
// To add a check, put it in parse* when it holds on a table that does not
// exist, in bind* otherwise, at the place the service gives it.
//
// parse* also reports the attribute values that do not decode: they receive
// the error of protocol.Unmarshal as an invalidValues and call its at method
// where the service reaches the member. The Precheck* functions
// (protocol.TypedPrecheck) run them on such a body.
//
// Messages: a check of the API model builds its own with
// protocol.Constraints ("1 validation error detected: Value at 'Limit' ...").
// Every other request-stage error of PutItem, UpdateItem and DeleteItem gets
// the same prefix from writeRequestError, the only place that adds it to
// them, but for mixed legacy and expression parameters (checkMixing) and
// ReturnValues; the reads, the batches, the transactions and PartiQL have no
// prefix, but for the Select checks of Query (selectError).
//
// Older checks: a body the service cannot read into typed values goes through
// checks that word and order things otherwise (protocol.OlderChecks);
// invalidValues.older says so, and parse* branch on it. Those of the writes
// start with the list of older.go.

// requestTableName checks TableName and returns the table it names.
func requestTableName(name *string) (string, error) {
	name, err := catalog.ResolveTableName(name)
	if err != nil {
		return "", err
	}
	if err := catalog.CheckRequestTableName(name); err != nil {
		return "", err
	}
	return *name, nil
}

// invalidValues is the error of a body whose attribute values do not all
// decode (nil when they do). Every other member of the input is set.
type invalidValues struct{ err error }

// at returns the fault of the first of members that has one.
func (v invalidValues) at(members ...string) error {
	if v.err == nil {
		return nil
	}
	for _, m := range members {
		if err := protocol.InvalidMember(v.err, m); err != nil {
			return err
		}
	}
	return nil
}

// older reports whether the service answers this body with its older checks
// (protocol.OlderChecks).
func (v invalidValues) older() bool { return protocol.OlderChecks(v.err) }

// rest returns the error when no check of the request stage took it.
func (v invalidValues) rest() error { return v.err }

// checkEnum returns the fault of an enum member (nil when absent or valid):
// the service names it in lower camel case and lists its values in this
// order.
func checkEnum[T ~string](member string, v *T, values ...string) error {
	var c protocol.Constraints
	addEnum(&c, member, v, values...)
	return c.Err()
}

// addEnum is checkEnum for a member reported with others.
func addEnum[T ~string](c *protocol.Constraints, member string, v *T, values ...string) {
	if v != nil && !slices.Contains(values, string(*v)) {
		c.Value(string(*v), member, protocol.Enum(values...))
	}
}

var (
	selectValues   = []string{"SPECIFIC_ATTRIBUTES", "COUNT", "ALL_ATTRIBUTES", "ALL_PROJECTED_ATTRIBUTES"}
	consumedValues = []string{"INDEXES", "TOTAL", "NONE"}
	metricsValues  = []string{"SIZE", "NONE"}
)

func checkReturnConsumedCapacity(v *api.ReturnConsumedCapacity) error {
	return checkEnum("returnConsumedCapacity", v, consumedValues...)
}

func checkReturnItemCollectionMetrics(v *api.ReturnItemCollectionMetrics) error {
	return checkEnum("returnItemCollectionMetrics", v, metricsValues...)
}

// AddReturnConstraints adds the unknown values of the two Return members to
// the faults of a request (package txn).
func AddReturnConstraints(c *protocol.Constraints, consumed *api.ReturnConsumedCapacity, metrics *api.ReturnItemCollectionMetrics) {
	addEnum(c, "returnConsumedCapacity", consumed, consumedValues...)
	addEnum(c, "returnItemCollectionMetrics", metrics, metricsValues...)
}

// requestEnv checks the placeholder maps: the names, then the keys of the
// values, then the values themselves (invalid ones, their total size). The
// maps are checked even when no expression uses them, which is the next
// fault: useNames and useValues report whether the request has an expression
// that can use the names, or the values.
func requestEnv(names map[string]string, values types.Values, useNames, useValues bool, invalid invalidValues) (*expr.Env, error) {
	unusable := func() error {
		switch {
		case !useNames && len(names) > 0:
			return validation(MsgNamesWithoutExpr)
		case !useValues && len(values) > 0:
			return validation(MsgValuesWithoutExpr)
		}
		return nil
	}
	env := newEnv(names, values)
	checkNames := env.ValidateNames
	if invalid.older() {
		if err := unusable(); err != nil {
			return nil, err
		}
		checkNames = env.ValidateNameKeys
	}
	if err := checkNames(); err != nil {
		return nil, clientError(err)
	}
	if err := env.ValidateValueKeys(); err != nil {
		return nil, clientError(err)
	}
	if err := invalid.at("ExpressionAttributeValues"); err != nil {
		return nil, err
	}
	if invalid.older() {
		if err := invalid.at("ExclusiveStartKey"); err != nil {
			return nil, err
		}
		if err := env.ValidateNameValuesOlder(); err != nil {
			return nil, clientError(err)
		}
	}
	if err := CheckValuesSize(env); err != nil {
		return nil, err
	}
	return env, unusable()
}

// writeRequestError gives a request-stage error of PutItem, UpdateItem or
// DeleteItem the service's form: the prefix "1 validation error detected: ",
// and a value nested too deep, or holding a name that is too long, named
// without its ExpressionAttributeValues entry; a name of
// ExpressionAttributeNames that is too long keeps its entry, not its member.
func writeRequestError(err error) error {
	var te *types.Error
	if errors.As(err, &te) && (te.Reason == types.ReasonNesting || te.Reason == types.ReasonNameTooLarge) {
		err = validation(te.Message)
	}
	if pe, ok := protocol.AsError(err); ok {
		if msg := strings.TrimPrefix(pe.Message, "ExpressionAttributeNames contains invalid value: "); strings.HasPrefix(msg, types.MsgNameTooLarge) {
			err = validation(msg)
		}
	}
	return protocol.WithValidationPrefix(err)
}

// writeMembers are the members of PutItem, UpdateItem and DeleteItem the
// request stage reads.
type writeMembers struct {
	returnValues *api.ReturnValue
	metrics      *api.ReturnItemCollectionMetrics
	consumed     *api.ReturnConsumedCapacity
	onFailure    *api.ReturnValuesOnConditionCheckFailure

	isUpdate   bool
	updates    map[string]api.AttributeValueUpdate
	updateExpr *string
	expected   map[string]api.ExpectedAttributeValue
	condOp     *api.ConditionalOperator
	condExpr   *string
	names      map[string]string
	values     types.Values

	// order gives the names of a map member as the request orders them (nil:
	// not known), for the checks that list several entries.
	order func(member string) []string
}

// writeRequest is a write past its request stage.
type writeRequest struct {
	rv         api.ReturnValue
	onFail     bool
	cond       expr.Condition
	update     *expr.Update
	legacy     bool // no expression: cond and update come from Expected and AttributeUpdates
	statement  int  // size of the update (400 KB at most)
	expectSize int  // size of Expected (400 KB at most)
	deepValue  bool // a value of ExpressionAttributeValues that no item holds (checkValueDepth)
}

func putMembers(in *api.PutItemInput) *writeMembers {
	return &writeMembers{returnValues: in.ReturnValues, metrics: in.ReturnItemCollectionMetrics, consumed: in.ReturnConsumedCapacity,
		onFailure: in.ReturnValuesOnConditionCheckFailure, expected: in.Expected, condOp: in.ConditionalOperator, condExpr: in.ConditionExpression,
		names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues}
}

func deleteMembers(in *api.DeleteItemInput) *writeMembers {
	return &writeMembers{returnValues: in.ReturnValues, metrics: in.ReturnItemCollectionMetrics, consumed: in.ReturnConsumedCapacity,
		onFailure: in.ReturnValuesOnConditionCheckFailure, expected: in.Expected, condOp: in.ConditionalOperator, condExpr: in.ConditionExpression,
		names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues}
}

func updateMembers(in *api.UpdateItemInput) *writeMembers {
	return &writeMembers{isUpdate: true, returnValues: in.ReturnValues, metrics: in.ReturnItemCollectionMetrics, consumed: in.ReturnConsumedCapacity,
		onFailure: in.ReturnValuesOnConditionCheckFailure, updates: in.AttributeUpdates, updateExpr: in.UpdateExpression,
		expected: in.Expected, condOp: in.ConditionalOperator, condExpr: in.ConditionExpression,
		names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues}
}

// parseWrite is the request stage of PutItem, UpdateItem and DeleteItem, in
// the service's wording.
func parseWrite(m *writeMembers, invalid invalidValues) (*writeRequest, error) {
	r := &writeRequest{}
	if err := m.checkMembers(r); err != nil {
		return nil, err
	}
	if err := m.checkMixing(); err != nil {
		return nil, err
	}
	err := m.parse(r, invalid)
	switch {
	case err == nil:
		return r, nil
	case invalid.older():
		return nil, err
	}
	return nil, writeRequestError(err)
}

// parseWriteEntry is parseWrite for the entry of a batch or a transaction:
// no prefix.
func parseWriteEntry(m *writeMembers) (*writeRequest, error) {
	r := &writeRequest{}
	if err := m.checkMembers(r); err != nil {
		return nil, err
	}
	if err := m.checkMixing(); err != nil {
		return nil, err
	}
	if err := m.parse(r, invalidValues{}); err != nil {
		return nil, err
	}
	return r, nil
}

// checkMembers checks the members the API model constrains.
func (m *writeMembers) checkMembers(r *writeRequest) error {
	err := checkReturnConsumedCapacity(m.consumed)
	if err == nil {
		err = checkReturnItemCollectionMetrics(m.metrics)
	}
	if err == nil {
		r.onFail, err = checkOnFailure(m.onFailure)
	}
	if err == nil {
		r.rv, err = checkReturnValues(m.returnValues, m.isUpdate)
	}
	if err == nil {
		var c protocol.Constraints
		m.addActions(&c)
		err = c.Err()
	}
	return err
}

// checkMixing refuses legacy and expression parameters used together; the
// message has no prefix.
func (m *writeMembers) checkMixing() error {
	var legacy, exprs []string
	if m.updates != nil {
		legacy = append(legacy, "AttributeUpdates")
	}
	if m.expected != nil {
		legacy = append(legacy, "Expected")
	}
	if m.condOp != nil {
		legacy = append(legacy, "ConditionalOperator")
	}
	if m.updateExpr != nil {
		exprs = append(exprs, "UpdateExpression")
	}
	if m.condExpr != nil {
		exprs = append(exprs, "ConditionExpression")
	}
	if len(legacy) > 0 && len(exprs) > 0 {
		return mixingError(legacy, exprs)
	}
	return nil
}

// parse runs the other checks. Order: the placeholder maps and their values;
// placeholders without an expression; the Item or the Key; then the
// ConditionExpression, the UpdateExpression and unused placeholders, or
// AttributeUpdates, ConditionalOperator and Expected.
func (m *writeMembers) parse(r *writeRequest, invalid invalidValues) error {
	hasExpr := m.updateExpr != nil || m.condExpr != nil
	env, err := requestEnv(m.names, m.values, hasExpr, hasExpr, invalid)
	if err != nil {
		return err
	}
	env.ReportSize = m.isUpdate
	if err := invalid.at("Item", "Key", "AttributeUpdates"); err != nil {
		return err
	}
	for _, v := range m.values {
		r.deepValue = r.deepValue || types.TooDeep(v)
	}
	if !hasExpr {
		r.legacy = true
		if r.update, err = legacyUpdate(m.updates); err != nil {
			return err
		}
		r.statement = legacyStatementSize(m.updates)
		if err := checkConditionalOperator(m.condOp, len(m.expected)); err != nil {
			return err
		}
		if err := checkExpectedFields(m.expected); err != nil {
			return err
		}
		if err := invalid.at("Expected"); err != nil {
			return err
		}
		if err := checkExpectedOperators(m.expected); err != nil {
			return err
		}
		r.expectSize = expectedSize(m.expected)
		r.cond, err = legacyCondition(m.expected, m.condOp)
		if err != nil {
			return err
		}
		return invalid.rest()
	}
	if m.condExpr != nil {
		if r.cond, err = expr.ParseCondition(*m.condExpr, env); err != nil {
			return clientError(err)
		}
		if err := CheckResolvedSize(env, *m.condExpr, MsgConditionTooLarge); err != nil {
			return err
		}
	}
	if m.updateExpr != nil {
		if r.update, err = expr.ParseUpdate(*m.updateExpr, env); err != nil {
			return clientError(err)
		}
		if err := CheckResolvedSize(env, *m.updateExpr, MsgUpdateTooLarge); err != nil {
			return err
		}
		r.statement = r.update.StatementSize()
	}
	if err := env.CheckUnused(); err != nil {
		return clientError(err)
	}
	return invalid.rest()
}

// checkSizes refuses, once the table and the key are known, an update
// statement then an Expected map larger than an item.
func (r *writeRequest) checkSizes() error {
	if r.statement > types.MaxItemSize {
		return validation(types.MsgUpdateItemTooLarge)
	}
	if r.expectSize > types.MaxItemSize {
		return validation(types.MsgItemTooLarge)
	}
	return nil
}

// checkValueDepth refuses a value of ExpressionAttributeValues nested one
// level deeper than an item attribute may be, used or not: the last check of
// PutItem, UpdateItem and DeleteItem before the item is read (ExtendDB suite,
// tests/test_item_operations.py and tests/test_key_attribute_paths.py).
// Transactions and reads accept it.
func (r *writeRequest) checkValueDepth() error {
	if !r.deepValue {
		return nil
	}
	return writeRequestError(validation(types.MsgNesting))
}

// checkConditionPaths refuses nested paths into key attributes in a
// ConditionExpression.
func (r *writeRequest) checkConditionPaths(t *catalog.Table) error {
	if r.legacy || r.cond == nil {
		return nil
	}
	return checkWritePaths(r.cond, t)
}

// ParseReadProjection checks the ProjectionExpression or AttributesToGet of
// GetItem and of an entry of BatchGetItem or TransactGetItems, with their
// placeholders, before the table lookup (nil Projector: every attribute).
// CheckKeyPaths ends the check with the table.
func ParseReadProjection(pe *string, attrs []string, names map[string]string) (*Projector, error) {
	return parseGet(pe, attrs, names, invalidValues{})
}

func parseGet(pe *string, attrs []string, names map[string]string, invalid invalidValues) (*Projector, error) {
	if pe != nil && attrs != nil {
		return nil, mixingError([]string{"AttributesToGet"}, []string{"ProjectionExpression"})
	}
	env, err := requestEnv(names, nil, pe != nil, false, invalid)
	if err != nil {
		return nil, err
	}
	if err := invalid.at("Key"); err != nil {
		return nil, err
	}
	for _, name := range attrs {
		if len(name) > types.MaxAttributeName {
			return nil, validation(types.MsgNameTooLarge)
		}
	}
	p, _, err := parseReadProjection(pe, attrs, env)
	if err != nil {
		return nil, err
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	if p != nil {
		p.parsed = pe != nil
	}
	return p, invalid.rest()
}

// CheckKeyPaths refuses nested paths into the table's key attributes.
func (p *Projector) CheckKeyPaths(t *catalog.Table) error {
	if p == nil || !p.parsed {
		return nil
	}
	return checkReadPaths(&expr.Projection{Paths: p.paths}, t, nil)
}

// readMembers are the members Query and Scan share.
type readMembers struct {
	query       bool // Query, else Scan
	limit       *int32
	segment     *int32 // Scan
	total       *int32 // Scan
	consumed    *api.ReturnConsumedCapacity
	sel         *api.Select
	index       *string
	attrs       []string
	projection  *string
	filterExpr  *string
	keyExpr     *string                  // Query
	keyConds    map[string]api.Condition // Query
	filter      map[string]api.Condition // QueryFilter or ScanFilter
	filterName  string                   // "QueryFilter" or "ScanFilter"
	condOp      *api.ConditionalOperator
	names       map[string]string
	values      types.Values
	consistent  bool
	filterIsSet bool // the filter member is present, even empty
}

func queryMembers(in *api.QueryInput) *readMembers {
	return &readMembers{query: true, limit: in.Limit, consumed: in.ReturnConsumedCapacity, sel: in.Select, index: in.IndexName,
		attrs: in.AttributesToGet, projection: in.ProjectionExpression, filterExpr: in.FilterExpression, keyExpr: in.KeyConditionExpression,
		keyConds: in.KeyConditions, filter: in.QueryFilter, filterIsSet: in.QueryFilter != nil, filterName: "QueryFilter",
		condOp: in.ConditionalOperator, names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues,
		consistent: in.ConsistentRead != nil && *in.ConsistentRead}
}

func scanMembers(in *api.ScanInput) *readMembers {
	return &readMembers{limit: in.Limit, segment: in.Segment, total: in.TotalSegments, consumed: in.ReturnConsumedCapacity, sel: in.Select,
		index: in.IndexName, attrs: in.AttributesToGet, projection: in.ProjectionExpression, filterExpr: in.FilterExpression,
		filter: in.ScanFilter, filterIsSet: in.ScanFilter != nil, filterName: "ScanFilter", condOp: in.ConditionalOperator,
		names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues,
		consistent: in.ConsistentRead != nil && *in.ConsistentRead}
}

// readRequest is a Query or a Scan past its request stage.
type readRequest struct {
	*readMembers
	filterCond expr.Condition
	proj       *Projector
	projPaths  []expr.Path
	keyLeaves  []expr.KeyLeaf // KeyConditionExpression or KeyConditions
	selected   selectMode
}

// parseRead is the request stage of Query and Scan.
func parseRead(m *readMembers, invalid invalidValues) (*readRequest, error) {
	if err := m.checkMembers(invalid.older()); err != nil {
		return nil, err
	}
	r := &readRequest{readMembers: m}
	if err := m.mixing(); err != nil {
		return nil, err
	}
	useValues := m.filterExpr != nil || m.keyExpr != nil
	env, err := requestEnv(m.names, m.values, useValues || m.projection != nil, useValues, invalid)
	if err != nil {
		return nil, err
	}
	env.ReportSize = !m.query
	if err := checkConditionalOperator(m.condOp, len(m.filter)); err != nil {
		return nil, err
	}
	// Filter, key condition, projection; then the legacy KeyConditions, which
	// may come with expressions.
	if m.filterExpr != nil {
		if r.filterCond, err = expr.ParseFilter(*m.filterExpr, env); err != nil {
			return nil, clientError(err)
		}
		if err := CheckResolvedSize(env, *m.filterExpr, MsgFilterTooLarge); err != nil {
			return nil, err
		}
	}
	if err := invalid.at(m.filterName); err != nil {
		return nil, err
	}
	if m.filterExpr == nil {
		if r.filterCond, err = legacyFilter(m.filter, m.condOp); err != nil {
			return nil, err
		}
	}
	if m.keyExpr != nil {
		keyCond, err := expr.ParseKeyCondition(*m.keyExpr, env)
		if err != nil {
			return nil, clientError(err)
		}
		if r.keyLeaves, err = expr.KeyLeaves(keyCond); err != nil {
			return nil, clientError(err)
		}
	}
	if r.proj, r.projPaths, err = parseReadProjection(m.projection, m.attrs, env); err != nil {
		return nil, err
	}
	if err := invalid.at("KeyConditions"); err != nil {
		return nil, err
	}
	if m.keyConds != nil {
		if r.keyLeaves, err = legacyKeyConditions(m.keyConds); err != nil {
			return nil, err
		}
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	if m.query && m.keyExpr == nil && m.keyConds == nil {
		return nil, validation(MsgNoKeyCondition)
	}
	if r.selected, err = m.checkSelect(); err != nil {
		return nil, err
	}
	if err := checkSegments(m.segment, m.total); err != nil {
		return nil, err
	}
	return r, invalid.rest()
}

// checkMembers checks the members the API model constrains, but for those
// requestTable has checked: the characters of IndexName and
// ReturnConsumedCapacity (Select comes much later). The older checks report
// Select, ReturnConsumedCapacity and the ranges together, with their values.
//
// A Segment or TotalSegments over its maximum always echoes its value. The
// ExtendDB suite holds both texts: that one in test_query_scan.py, which
// DynamoDB Local answers too, and one without the value, measured later, in
// test_scan_number_values.py.
func (m *readMembers) checkMembers(older bool) error {
	var c protocol.Constraints
	if older {
		addEnum(&c, "select", m.sel, selectValues...)
		addEnum(&c, "returnConsumedCapacity", m.consumed, consumedValues...)
		m.addRanges(&c, true)
		if err := c.Err(); err != nil {
			return err
		}
	}
	if m.index != nil && !catalog.ValidTableName(*m.index) {
		c.Value(*m.index, "indexName", protocol.Pattern(catalog.NamePattern))
	}
	addEnum(&c, "returnConsumedCapacity", m.consumed, consumedValues...)
	return c.Err()
}

// requestTable checks the members the newer checks bound (the length of
// TableName and IndexName, the ranges of the numbers), which come first and
// together, then TableName itself; it returns the table it names. The older
// checks take the ranges later (checkMembers).
func (m *readMembers) requestTable(name *string, older bool) (string, error) {
	if name == nil {
		return requestTableName(name)
	}
	var c protocol.Constraints
	catalog.AddNameBounds(&c, *name, "TableName")
	if m.index != nil {
		switch n := utf8.RuneCountInString(*m.index); {
		case n < 3:
			c.At("IndexName", protocol.MinLength(3))
		case n > 255:
			c.At("IndexName", protocol.MaxLength(255))
		}
	}
	if !older {
		m.addRanges(&c, false)
	}
	if err := c.Err(); err != nil {
		return "", err
	}
	return requestTableName(name)
}

func (m *readMembers) addRanges(c *protocol.Constraints, older bool) {
	withValue := func(member string, v int32, constraint string) {
		c.Value(strconv.Itoa(int(v)), strings.ToLower(member[:1])+member[1:], constraint)
	}
	at := func(member string, v int32, constraint string) {
		if older {
			withValue(member, v, constraint)
			return
		}
		c.At(member, constraint)
	}
	if m.limit != nil && *m.limit < 1 {
		at("Limit", *m.limit, protocol.AtLeast(1))
	}
	if m.segment != nil {
		switch {
		case *m.segment < 0:
			at("Segment", *m.segment, protocol.AtLeast(0))
		case int64(*m.segment) >= keys.MaxTotalSegments:
			withValue("Segment", *m.segment, protocol.AtMost(keys.MaxTotalSegments-1))
		}
	}
	if m.attrs != nil && len(m.attrs) == 0 {
		c.At("AttributesToGet", protocol.MinLength(1))
	}
	if m.total != nil {
		switch {
		case *m.total < 1:
			at("TotalSegments", *m.total, protocol.AtLeast(1))
		case int64(*m.total) > keys.MaxTotalSegments:
			withValue("TotalSegments", *m.total, protocol.AtMost(keys.MaxTotalSegments))
		}
	}
}

// mixing refuses legacy and expression parameters used together, each list
// in the service's order.
func (m *readMembers) mixing() error {
	var legacy, exprs []string
	// KeyConditions only counts as a legacy member next to a
	// KeyConditionExpression (it may be used with FilterExpression and
	// ProjectionExpression).
	if len(m.attrs) > 0 {
		legacy = append(legacy, "AttributesToGet")
	}
	if m.filterIsSet {
		legacy = append(legacy, m.filterName)
	}
	if m.condOp != nil {
		legacy = append(legacy, "ConditionalOperator")
	}
	if m.keyConds != nil && m.keyExpr != nil {
		legacy = append(legacy, "KeyConditions")
	}
	if m.projection != nil {
		exprs = append(exprs, "ProjectionExpression")
	}
	if m.filterExpr != nil {
		exprs = append(exprs, "FilterExpression")
	}
	if m.keyExpr != nil {
		exprs = append(exprs, "KeyConditionExpression")
	}
	if len(legacy) > 0 && len(exprs) > 0 {
		return mixingError(legacy, exprs)
	}
	return nil
}

// selectError is a Select that does not fit the projection or the index:
// Query prefixes it, Scan does not.
func (m *readMembers) selectError(msg string) error {
	if m.query {
		return protocol.WithValidationPrefix(validation(msg))
	}
	return validation(msg)
}

// checkSelect validates Select against the projection and IndexName (against
// the index itself: checkSelectIndex, once the table is known).
func (m *readMembers) checkSelect() (selectMode, error) {
	what := ""
	switch {
	case m.projection != nil:
		what = "ProjectionExpression"
	case len(m.attrs) > 0:
		what = "AttributesToGet"
	}
	if m.sel == nil {
		switch {
		case what != "":
			return selectSpecific, nil
		case m.index != nil:
			return selectProjected, nil
		}
		return selectAll, nil
	}
	if err := checkEnum("select", m.sel, selectValues...); err != nil {
		return 0, err
	}
	switch *m.sel {
	case api.SelectAllAttributes:
		if what != "" {
			return 0, m.selectError(fmt.Sprintf(msgSelectWith, what, "ALL_ATTRIBUTES"))
		}
		return selectAll, nil
	case api.SelectAllProjectedAttributes:
		if what != "" {
			return 0, m.selectError(fmt.Sprintf(msgSelectWith, what, "ALL_PROJECTED_ATTRIBUTES"))
		}
		if m.index == nil {
			return 0, protocol.WithValidationPrefix(validation(MsgAllProjectedNoIndex)) // Scan too
		}
		return selectProjected, nil
	case api.SelectCount:
		if what != "" {
			return 0, m.selectError(fmt.Sprintf(msgSelectWith, what, "only the Count"))
		}
		return selectCount, nil
	default: // SPECIFIC_ATTRIBUTES
		if what == "" {
			return 0, m.selectError(MsgSelectSpecific)
		}
		return selectSpecific, nil
	}
}

// checkSelectIndex refuses Select ALL_ATTRIBUTES on a GSI that does not
// project every attribute.
func (r *readRequest) checkSelectIndex(ix *catalog.Index) error {
	if r.sel != nil && *r.sel == api.SelectAllAttributes && ix != nil && ix.Global && ix.Projection.Type != catalog.ProjectAll {
		return validation(fmt.Sprintf(msgSelectAllGSI, ix.Name))
	}
	return nil
}

// checkSegments refuses Segment without TotalSegments or the reverse, and a
// Segment that is not one of them.
func checkSegments(seg, total *int32) error {
	switch {
	case seg == nil && total == nil:
		return nil
	case total == nil:
		return validation(MsgSegmentWithoutTotal)
	case seg == nil:
		return validation(MsgTotalWithoutSegment)
	case *seg >= *total:
		return validation(MsgSegmentRange)
	}
	return nil
}

// PrecheckItem returns the error of a PutItem, GetItem, UpdateItem or
// DeleteItem input whose body holds an invalid attribute value (invalid,
// from protocol.Unmarshal): that of the first check that fails, the value's
// own when none comes before it (server precheck, protocol.TypedPrecheck).
func (e *Engine) PrecheckItem(in any, invalid error) error {
	v := invalidValues{invalid}
	switch in := in.(type) {
	case *api.PutItemInput:
		return e.precheckWrite(in.TableName, putMembers(in), putOrder, in.Item, v)
	case *api.DeleteItemInput:
		return e.precheckWrite(in.TableName, deleteMembers(in), deleteOrder, in.Key, v)
	case *api.UpdateItemInput:
		return e.precheckWrite(in.TableName, updateMembers(in), updateOrder, in.Key, v)
	case *api.GetItemInput:
		if _, err := requestTableName(in.TableName); err != nil {
			return err
		}
		_, err := parseGetItem(in, v)
		return err
	}
	return invalid
}

func parseGetItem(in *api.GetItemInput, invalid invalidValues) (*Projector, error) {
	if err := checkReturnConsumedCapacity(in.ReturnConsumedCapacity); err != nil {
		return nil, err
	}
	if in.AttributesToGet != nil && len(in.AttributesToGet) == 0 { // Alternator suite, test_item.py
		var c protocol.Constraints
		c.At("AttributesToGet", protocol.MinLength(1))
		return nil, c.Err()
	}
	return parseGet(in.ProjectionExpression, in.AttributesToGet, in.ExpressionAttributeNames, invalid)
}

// PrecheckQuery is PrecheckItem for Query.
func PrecheckQuery(in *api.QueryInput, invalid error) error {
	return precheckRead(in.TableName, queryMembers(in), invalid)
}

// PrecheckScan is PrecheckItem for Scan.
func PrecheckScan(in *api.ScanInput, invalid error) error {
	return precheckRead(in.TableName, scanMembers(in), invalid)
}

func precheckRead(name *string, m *readMembers, invalid error) error {
	v := invalidValues{invalid}
	if _, err := m.requestTable(name, v.older()); err != nil {
		return err
	}
	_, err := parseRead(m, v)
	return err
}
