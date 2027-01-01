package engine

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// PageBytes is DynamoDB's page size for Query and Scan: a page stops once
// the items read (before any filter) reach 1 MB. The item that crosses the
// limit is returned.
const PageBytes = 1 << 20

// indexFetchBytes bounds the base items an index page reads in its
// transaction: 1 MB of KEYS_ONLY entries may point to far more data, and a
// transaction lasts 5 s at most. A page cut there is shorter than
// DynamoDB's (allowed: Limit and 1 MB are upper bounds) and always has a
// LastEvaluatedKey.
const indexFetchBytes = 8 << 20

// Messages of Query and Scan: the service's where the ExtendDB suite measured
// it, else DynamoDB Local's (testdata/oracle_read.json).
const (
	MsgNoKeyCondition      = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
	MsgSelectSpecific      = "Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"
	MsgAllProjectedNoIndex = "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"
	MsgConsistentGSI       = "Consistent reads are not supported on global secondary indexes"
	MsgCondOpTwoElements   = "ConditionalOperator can only be used when Filter or Expected has two or more elements"
	MsgConditionsEmpty     = "Conditions must be at least length 1"
	MsgValuesTooLarge      = "ExpressionAttributeValues exceeds max size"
	MsgFilterTooLarge      = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"
	MsgRangeKeysTooLarge   = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
	MsgHashKeyTooLarge     = "One or more parameter values were invalid: Size of hashkey has exceeded the maximum size limit of2048 bytes"
	MsgHashKeysTooLarge    = "One or more parameter values were invalid: Aggregated size of all hash keys has exceeded the size limit of 2048 bytes"
	MsgNotIndexable        = msgInvalidParams + "Attempted conditional constraint is not an indexable operation"

	// ExclusiveStartKey: MsgStartKeyInvalid for its shape, the others for
	// its place (checkStartPosition; the segment, bindScan).
	MsgStartKeyInvalid   = "The provided starting key is invalid"
	MsgStartKeyExclusive = "The provided exclusive start key is invalid"
	MsgStartKeyPredicate = "The provided starting key does not match the range key predicate"
	MsgStartKeyPartition = "The provided starting key is outside query boundaries based on provided conditions"
	MsgStartKeyRestart   = "The query can return at most one row and cannot be restarted"
	MsgStartKeySegment   = MsgStartKeyInvalid + ": Invalid ExclusiveStartKey. Please use ExclusiveStartKey with correct Segment. TotalSegments: %d Segment: %d"

	msgNoIndex            = "The table does not have the specified index: %s"
	msgSelectWith         = "Cannot specify the %s when choosing to get %s"
	msgSelectAllGSI       = "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not supported for global secondary index %s because its projection type is not ALL"
	msgNotProjected       = "One or more parameter values were invalid: Global secondary index %s does not project [%s]"
	msgFilterNotProjected = "One or more parameter values were invalid: Secondary index %s does not project one or more filter attributes: [%s]"
	msgFilterKeyAttr      = "%s can only contain non-primary key attributes: Primary key attribute: %s"
	msgKeyScalar          = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: %s: %s"
	// msgBackfilling is the real service's message for a GSI still being
	// created (not observable on DynamoDB Local, which creates indexes
	// synchronously).
	msgBackfilling = "Cannot read from backfilling global secondary index: %s"
)

// readSpec is a validated Query or Scan page: what to read and how to turn
// what was read into the response.
type readSpec struct {
	t  *catalog.Table
	ix *catalog.Index // nil: the table itself
	// begin and end bound the raw keys (item space or index entries), with
	// ExclusiveStartKey already applied.
	begin, end []byte
	reverse    bool
	limit      int // 0: none
	consistent bool
	filter     expr.Condition
	// proj is the ProjectionExpression or AttributesToGet (nil: every
	// attribute the Select mode returns).
	proj  *Projector
	count bool // Select COUNT
	// fetch is true when an LSI read returns attributes the index does not
	// project (Select ALL_ATTRIBUTES or a wider projection): the table is
	// then charged for the item reads.
	fetch bool
	// ixPaths is the index projection (nil for the table or an ALL index).
	ixPaths []expr.Path
	// lastInRange, when set (Query on the table), reports whether no key
	// after key in the scan direction can satisfy the key condition: a
	// page cut by Limit on such a key has no LastEvaluatedKey.
	lastInRange func(key types.Item) bool
	// chargeEmpty makes a page that read nothing cost one minimum read
	// (Query; measured by the ExtendDB suite,
	// tests/test_query_emptied_partition.py).
	chargeEmpty bool
	// pageBytes stops the page (0: PageBytes).
	pageBytes int
	// filterVisible filters what the index projects, not the base item.
	filterVisible bool
}

// page is the outcome of one Query or Scan page.
type page struct {
	items          []types.Item
	count, scanned int
	lek            types.Item
	last           types.Item // key of the last item read
	bytes          int        // size read, as pageBytes counts it
	consumed       capacity.Consumed
}

// indexPaths returns the attributes an index projects (nil for ALL): the
// table key, the index key, then the INCLUDE attributes.
func indexPaths(t *catalog.Table, ix *catalog.Index) []expr.Path {
	if ix == nil || ix.Projection.Type == catalog.ProjectAll {
		return nil
	}
	var out []expr.Path
	seen := map[string]bool{}
	add := func(n string) {
		if n != "" && !seen[n] {
			seen[n] = true
			out = append(out, expr.Path{{Name: n}})
		}
	}
	add(t.KeySchema.PartitionKey)
	add(t.KeySchema.SortKey)
	for _, n := range ix.KeyNames() {
		add(n)
	}
	if ix.Projection.Type == catalog.ProjectInclude {
		for _, n := range ix.Projection.NonKey {
			add(n)
		}
	}
	return out
}

// readPage reads one page in a read-only transaction (snapshot reads: no
// cross-page consistency, as in DynamoDB).
func (e *Engine) readPage(ctx context.Context, s *readSpec) (*page, error) {
	return fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (*page, error) {
		cur, err := e.Catalog.Table(tr, s.t.Name)
		if err != nil {
			return nil, err
		}
		if cur.ID != s.t.ID {
			return nil, catalog.NotFound()
		}
		var ix *catalog.Index
		if s.ix != nil {
			if ix = cur.Index(s.ix.Name); ix == nil || ix.Num != s.ix.Num || ix.Status == catalog.StatusDeleting {
				return nil, validation(fmt.Sprintf(msgNoIndex, s.ix.Name))
			}
		}
		return s.run(tr.Snapshot(), cur, ix)
	})
}

// run reads the page in tr (state is rebuilt on every attempt).
func (s *readSpec) run(tr fdb.ReadTransaction, t *catalog.Table, ix *catalog.Index) (*page, error) {
	pg := &page{consumed: capacity.Consumed{TableName: t.Name}}
	if !s.count {
		pg.items = []types.Item{}
	}
	var (
		bytesRead  int     // entry sizes, for the page limit and the index units
		baseRead   int     // base item sizes read (index reads)
		fetchUnits float64 // LSI fetches charged to the table
		byteStop   bool
		last       types.Item
	)
	limitBytes := s.pageBytes
	if limitBytes == 0 {
		limitBytes = PageBytes
	}
	visit := func(item types.Item, size int, key types.Item) bool {
		pg.scanned++
		visible := item
		baseRead += size
		if s.ixPaths != nil {
			visible = expr.Project(item, s.ixPaths)
			size = types.ItemSize(visible)
		}
		bytesRead += size
		if s.fetch {
			fetchUnits += capacity.ReadUnits(types.ItemSize(item), s.consistent)
		}
		last = key
		tested := item
		if s.filterVisible {
			tested = visible
		}
		if s.filter == nil || expr.Eval(s.filter, tested) {
			pg.count++
			if !s.count {
				out := visible
				if s.proj != nil {
					out = s.proj.Apply(item)
				} else if s.fetch {
					out = item
				}
				pg.items = append(pg.items, out)
			}
		}
		if bytesRead >= limitBytes {
			// Stopped by the page size, unless Limit stops here too.
			byteStop = s.limit == 0 || pg.scanned < s.limit
			return false
		}
		return ix == nil || baseRead < indexFetchBytes
	}
	o := RangeOptions{Begin: s.begin, End: s.end, Reverse: s.reverse, Limit: s.limit}
	var res ScanResult
	var err error
	if ix == nil {
		res, err = ScanItems(tr, t, o, func(r ItemRecord) (bool, error) {
			return visit(r.Item, r.Size, types.KeyOf(r.Item, t.KeySchema)), nil
		})
	} else {
		res, err = ScanIndex(tr, t, ix, o, func(r IndexRecord) (bool, error) {
			return visit(r.Item, r.Size, r.Key), nil
		})
	}
	if err != nil {
		return nil, err
	}
	if res.More {
		pg.lek = last
		// A page cut by the 1 MB limit on the last item of the range has
		// no LastEvaluatedKey (DynamoDB Local looks ahead). A page of a
		// table Query cut by Limit has one unless its last key is the far
		// bound of the key condition (lastInRange): Amazon DynamoDB
		// (ExtendDB suite, tests/python/test_query_start_key_range.py) and
		// DynamoDB Local reason on the condition, not on the data.
		if !byteStop && s.lastInRange != nil && s.lastInRange(last) {
			pg.lek = nil
		}
		if byteStop {
			more, err := rangeHasKey(tr, res.ResumeBegin, res.ResumeEnd, s.reverse)
			if err != nil {
				return nil, err
			}
			if !more {
				pg.lek = nil
			}
		}
	}
	pg.last, pg.bytes = last, bytesRead
	var units float64
	if bytesRead > 0 || s.chargeEmpty {
		units = capacity.ReadUnits(bytesRead, s.consistent)
	}
	switch {
	case ix == nil:
		pg.consumed.AddTable(units)
	case ix.Global:
		pg.consumed.AddGSI(ix.Name, units)
	default:
		pg.consumed.AddLSI(ix.Name, units)
		pg.consumed.AddTable(fetchUnits)
	}
	return pg, nil
}

// rangeHasKey reports whether [begin, end) holds at least one key.
func rangeHasKey(tr fdb.ReadTransaction, begin, end []byte, reverse bool) (bool, error) {
	if bytes.Compare(begin, end) >= 0 {
		return false, nil
	}
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)},
		fdb.RangeOptions{Limit: 1, Reverse: reverse}).GetSliceWithError()
	if err != nil {
		return false, err
	}
	return len(kvs) > 0, nil
}

// sortOp converts a key condition operator of package expr into the
// operator of keys.SortKeyRange (explicitly: the two enumerations are
// declared separately).
func sortOp(op expr.KeyOp) (keys.SortOp, error) {
	switch op {
	case expr.KeyEQ:
		return keys.SortEQ, nil
	case expr.KeyLT:
		return keys.SortLT, nil
	case expr.KeyLE:
		return keys.SortLE, nil
	case expr.KeyGT:
		return keys.SortGT, nil
	case expr.KeyGE:
		return keys.SortGE, nil
	case expr.KeyBetween:
		return keys.SortBetween, nil
	case expr.KeyBeginsWith:
		return keys.SortBeginsWith, nil
	}
	return 0, fmt.Errorf("engine: unknown key operator %d", op)
}

// selectMode is the resolved Select of a Query or Scan.
type selectMode uint8

const (
	selectAll selectMode = iota + 1
	selectProjected
	selectSpecific
	selectCount
)

// conditionNames returns the top-level attribute names a condition reads,
// in textual order, without duplicates.
func conditionNames(c expr.Condition) []string {
	var out []string
	seen := map[string]bool{}
	var cond func(c expr.Condition)
	var operand func(o expr.Operand)
	operand = func(o expr.Operand) {
		switch o := o.(type) {
		case *expr.PathOperand:
			if n := o.Path[0].Name; !seen[n] {
				seen[n] = true
				out = append(out, n)
			}
		case *expr.FuncOperand:
			for _, a := range o.Args {
				operand(a)
			}
		case *expr.ArithOperand:
			operand(o.Left)
			operand(o.Right)
		case *expr.CondOperand:
			cond(o.Cond)
		}
	}
	cond = func(c expr.Condition) {
		switch c := c.(type) {
		case *expr.AndCondition:
			cond(c.Left)
			cond(c.Right)
		case *expr.OrCondition:
			cond(c.Left)
			cond(c.Right)
		case *expr.NotCondition:
			cond(c.Cond)
		case *expr.CompareCondition:
			operand(c.Left)
			operand(c.Right)
		case *expr.BetweenCondition:
			operand(c.Value)
			operand(c.Low)
			operand(c.High)
		case *expr.InCondition:
			operand(c.Value)
			for _, o := range c.List {
				operand(o)
			}
		case *expr.FuncCondition:
			for _, o := range c.Args {
				operand(o)
			}
		}
	}
	if c != nil {
		cond(c)
	}
	return out
}

// readSchema is the key schema of what a Query or Scan reads (the index's,
// or the table's).
func readSchema(t *catalog.Table, ix *catalog.Index) types.KeySchema {
	if ix != nil {
		return ix.KeySchema
	}
	return t.KeySchema
}

// lookupIndex resolves IndexName: a missing or DELETING index does not
// exist, a CREATING GSI (backfill running, entries incomplete) is not
// readable yet (same choices as package index).
func lookupIndex(t *catalog.Table, name *string) (*catalog.Index, error) {
	if name == nil {
		return nil, nil
	}
	ix := t.Index(*name)
	if ix == nil || ix.Status == catalog.StatusDeleting {
		return nil, validation(fmt.Sprintf(msgNoIndex, *name))
	}
	if ix.Status == catalog.StatusCreating {
		return nil, validation(fmt.Sprintf(msgBackfilling, *name))
	}
	return ix, nil
}

// checkFilterProjected rejects (Query only) filter attributes an index
// does not project, GSI and LSI alike, sorted.
func checkFilterProjected(t *catalog.Table, ix *catalog.Index, filter expr.Condition) error {
	if ix == nil || ix.Projection.Type == catalog.ProjectAll {
		return nil
	}
	var missing []string
	for _, n := range conditionNames(filter) {
		if !ix.Projects(t, n) {
			missing = append(missing, n)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return validation(fmt.Sprintf(msgFilterNotProjected, ix.Name, strings.Join(missing, ", ")))
	}
	return nil
}

// checkProjected rejects the projected attributes a GSI does not project
// (an LSI fetches them from the table instead), listed in DynamoDB Local's
// order. Its model, fitted on probes of DynamoDB Local (2026-12-21,
// testdata/oracle_read.json and the index package's oracle; neither the
// first-appearance nor the reversed order alone fits them): the paths are
// put, last to first, in a hash set whose element hash is 961 +
// String.hashCode of the name (a two-field key whose first field hashes to
// 0); the names it does not project are then put, in that set's iteration
// order, in a set of names. "zz, yy" gives [yy, zz] and "yy, zz" [zz, yy]
// (same bucket in both sets), while "zeta, aa" and "aa, zeta" both give
// [zeta, aa] (same bucket of names only).
func checkProjected(t *catalog.Table, ix *catalog.Index, projNames []string) error {
	if ix == nil || !ix.Global || ix.Projection.Type == catalog.ProjectAll {
		return nil
	}
	paths := make([]string, 0, len(projNames))
	for i := len(projNames) - 1; i >= 0; i-- {
		paths = append(paths, projNames[i])
	}
	var missing []string
	for _, n := range javaOrderSeeded(paths, 961) {
		if !ix.Projects(t, n) {
			missing = append(missing, n)
		}
	}
	if len(missing) > 0 {
		return validation(fmt.Sprintf(msgNotProjected, ix.Name, strings.Join(javaOrder(missing), ", ")))
	}
	return nil
}

// projectionNames returns the distinct top-level names of a projection.
func projectionNames(paths []expr.Path) []string {
	var out []string
	seen := map[string]bool{}
	for _, p := range paths {
		if n := p[0].Name; !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

// lsiFetch reports whether an LSI read must return attributes the index
// does not project.
func lsiFetch(t *catalog.Table, ix *catalog.Index, sel selectMode, projNames []string) bool {
	if ix == nil || ix.Global || ix.Projection.Type == catalog.ProjectAll {
		return false
	}
	if sel == selectAll {
		return true
	}
	if sel != selectSpecific {
		return false
	}
	for _, n := range projNames {
		if !ix.Projects(t, n) {
			return true
		}
	}
	return false
}

// startKey checks the shape of an ExclusiveStartKey: every key attribute of
// the table and of the index read, with its type, and nothing else. A Scan
// (scan) of an index names an attribute of the wrong type first; everything
// else has one message (ExtendDB suite, tests/python/test_scan_edge_cases.py).
func startKey(esk types.Item, t *catalog.Table, ix *catalog.Index, scan bool) error {
	want := map[string]types.Kind{t.KeySchema.PartitionKey: t.KeySchema.PartitionKind}
	names := []string{t.KeySchema.PartitionKey}
	add := func(n string, k types.Kind) {
		if _, seen := want[n]; !seen {
			want[n] = k
			names = append(names, n)
		}
	}
	if t.KeySchema.HasSortKey() {
		add(t.KeySchema.SortKey, t.KeySchema.SortKind)
	}
	if ix != nil {
		for _, a := range slices.Concat(ix.HashAttrs(), ix.RangeAttrs()) {
			add(a.Name, a.Kind)
		}
	}
	valid := len(esk) == len(names)
	for _, n := range names {
		v, ok := esk[n]
		if ok && v.Kind != want[n] && scan && ix != nil {
			return clientError(types.IndexKeyTypeError(n, want[n], v.Kind, ix.Name))
		}
		valid = valid && ok && v.Kind == want[n] && types.CheckKeyNotEmpty(n, v) == nil
	}
	if !valid {
		return validation(MsgStartKeyInvalid)
	}
	return nil
}

// checkStartPosition checks that a Query can resume at the ExclusiveStartKey
// esk (startKey passed), a key condition being kc. Amazon DynamoDB reasons on
// the condition, not on the data (ExtendDB suite,
// tests/python/test_query_start_key_*.py):
//
//   - a table without sort key takes no start key: a partition has one item;
//   - with a condition on the sort key, the start key's sort value must be
//     one after which a key can satisfy it. On the table the inclusive far
//     bound (<= forward, >= in reverse, BETWEEN) is refused; on an index it
//     is not, index keys may repeat;
//   - then its partition must be the queried one;
//   - then, on the table, "sk = :v" at :v, and begins_with in reverse at the
//     prefix itself, have their own messages.
func checkStartPosition(kc *expr.MultiKeyCondition, table, sortKey, reverse bool, esk types.Item) error {
	if table && !sortKey {
		return validation(MsgStartKeyExclusive)
	}
	partition := (&expr.MultiKeyCondition{Hash: kc.Hash}).Match(esk)
	last := kc.Last()
	if last == nil {
		if !partition {
			return validation(MsgStartKeyPartition)
		}
		return nil
	}
	far := table && atFarBound(last, reverse, esk)
	switch {
	case !(&expr.MultiKeyCondition{Range: kc.Range}).Match(esk),
		far && last.Op != expr.KeyEQ && last.Op != expr.KeyBeginsWith:
		return validation(MsgStartKeyPredicate)
	case !partition:
		return validation(MsgStartKeyRestart)
	case far && last.Op == expr.KeyEQ:
		return validation(MsgStartKeyExclusive)
	case far:
		return validation(MsgStartKeyPartition)
	}
	return nil
}

// resumeKey returns where a read resumes after the ExclusiveStartKey esk:
// the first key after it going forward, the key itself (exclusive end)
// going backward.
func resumeKey(t *catalog.Table, ix *catalog.Index, esk types.Item, reverse bool) ([]byte, error) {
	var k []byte
	var err error
	switch {
	case ix == nil:
		var b, e []byte
		b, e, err = keys.ItemRange(t.Prefix, t.KeySchema, esk)
		if err != nil {
			return nil, err
		}
		if reverse {
			return b, nil
		}
		return e, nil
	case ix.IsMulti():
		k, _, err = keys.GSIMultiKey(t.Prefix, ix.Num, ix.HashAttrs(), ix.RangeAttrs(), t.KeySchema, esk)
	case ix.Global:
		k, _, err = keys.GSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, esk)
	default:
		k, _, err = keys.LSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, esk)
	}
	if err != nil {
		return nil, err
	}
	if reverse {
		return k, nil
	}
	return append(k, 0x00), nil
}

// applyStart narrows [begin, end) to what follows esk in the read
// direction.
func applyStart(s *readSpec, esk types.Item) error {
	if esk == nil {
		return nil
	}
	k, err := resumeKey(s.t, s.ix, esk, s.reverse)
	if err != nil {
		return err
	}
	if s.reverse {
		if bytes.Compare(k, s.end) < 0 {
			s.end = k
		}
	} else if bytes.Compare(k, s.begin) > 0 {
		s.begin = k
	}
	if bytes.Compare(s.begin, s.end) > 0 {
		s.end = s.begin
	}
	return nil
}

// parseReadProjection parses ProjectionExpression or AttributesToGet (env already
// validated). It returns the projector and the paths.
func parseReadProjection(pe *string, attrs []string, env *expr.Env) (*Projector, []expr.Path, error) {
	if pe != nil {
		proj, err := expr.ParseProjection(*pe, env)
		if err != nil {
			return nil, nil, clientError(err)
		}
		return &Projector{paths: proj.Paths}, proj.Paths, nil
	}
	if len(attrs) == 0 {
		return nil, nil, nil
	}
	seen := map[string]bool{}
	p := &Projector{}
	for _, a := range attrs {
		if seen[a] {
			return nil, nil, validation(MsgDuplicateAttr + a)
		}
		seen[a] = true
		p.paths = append(p.paths, expr.Path{{Name: a}})
	}
	return p, p.paths, nil
}

// legacyFilter translates QueryFilter or ScanFilter with ConditionalOperator
// (checkConditionalOperator passed); an empty filter is no filter.
func legacyFilter(filter map[string]api.Condition, condOp *api.ConditionalOperator) (expr.Condition, error) {
	exp, err := legacyConditions(filter)
	if err != nil {
		return nil, err
	}
	return legacyCondition(exp, condOp)
}

// legacyConditions turns the conditions of QueryFilter, ScanFilter or
// KeyConditions into Expected entries and checks their fields.
func legacyConditions(conds map[string]api.Condition) (map[string]api.ExpectedAttributeValue, error) {
	out := make(map[string]api.ExpectedAttributeValue, len(conds))
	for _, name := range sortedNames(conds) {
		if conds[name].ComparisonOperator == nil {
			return nil, validation("Comparison type does not exist in DynamoDB")
		}
		out[name] = legacyExpected(conds[name])
	}
	return out, checkExpectedFields(out)
}

// legacyExpected turns a Condition into the ExpectedAttributeValue the
// legacy translation reads. A Condition has no Value member: a missing
// AttributeValueList is an empty one ("Invalid number of argument(s)").
func legacyExpected(c api.Condition) api.ExpectedAttributeValue {
	l := c.AttributeValueList
	if l == nil {
		l = []types.AV{}
	}
	return api.ExpectedAttributeValue{ComparisonOperator: c.ComparisonOperator, AttributeValueList: l}
}

// filterKeyAttr rejects a filter that reads a key attribute of the queried
// key schema (Query only): keyNames are the table's or the index's key
// attributes, HASH ones first.
func filterKeyAttr(member string, filter expr.Condition, keyNames []string) error {
	names := conditionNames(filter)
	for _, k := range keyNames {
		if k == "" {
			continue
		}
		for _, n := range names {
			if n == k {
				return validation(fmt.Sprintf(msgFilterKeyAttr, member, k))
			}
		}
	}
	return nil
}

// readTable is requestTable for Query and Scan.
func (e *Engine) readTable(ctx context.Context, name *string, m *readMembers) (*catalog.Table, *readRequest, error) {
	n, err := m.requestTable(name, false)
	if err != nil {
		return nil, nil, err
	}
	r, err := parseRead(m, invalidValues{})
	if err != nil {
		return nil, nil, err
	}
	t, err := e.Catalog.Get(ctx, n)
	return t, r, err
}

// Query implements the Query operation.
func (e *Engine) Query(ctx context.Context, in *api.QueryInput) (*api.QueryOutput, error) {
	t, r, err := e.readTable(ctx, in.TableName, queryMembers(in))
	if err != nil {
		return nil, err
	}
	s, err := bindQuery(t, in, r)
	if err != nil {
		return nil, err
	}
	pg, err := e.readPage(ctx, s)
	if err != nil {
		return nil, err
	}
	capacity.Record(ctx, capacity.Read, pg.consumed)
	return &api.QueryOutput{Items: pg.items, Count: int32(pg.count), ScannedCount: int32(pg.scanned),
		LastEvaluatedKey: pg.lek, ConsumedCapacity: ConsumedCapacity(pg.consumed, in.ReturnConsumedCapacity)}, nil
}

// bindQuery checks a parsed Query against its table, in Amazon DynamoDB's
// order (ExtendDB suite, tests/test_key_attribute_paths.py,
// test_legacy_condition_parity.py, python/test_query_key_size_order.py): the
// index, ConsistentRead on a GSI, the key condition against the key schema,
// nested paths into keys (projection, then filter), empty then too large key
// values, a filter on a key attribute, the start key, the attributes the
// index does not project, Select on the index.
func bindQuery(t *catalog.Table, in *api.QueryInput, r *readRequest) (*readSpec, error) {
	ix, err := lookupIndex(t, in.IndexName)
	if err != nil {
		return nil, err
	}
	if ix != nil && ix.Global && r.consistent {
		return nil, validation(MsgConsistentGSI)
	}
	ks := readSchema(t, ix)
	multi := ix != nil && ix.IsMulti()
	var kc *expr.KeyCondition // nil on a multi-attribute key
	var mkc *expr.MultiKeyCondition
	keyNames := []string{ks.PartitionKey, ks.SortKey}
	if multi {
		keyNames = ix.KeyNames()
		mkc, err = expr.CheckMultiKeyLeaves(r.keyLeaves, ix.HashAttrs(), ix.RangeAttrs())
	} else if kc, err = expr.CheckKeyLeaves(r.keyLeaves, ks); err == nil {
		mkc = singleKeyCondition(kc)
	}
	if err != nil {
		return nil, clientError(err)
	}
	filter := r.filterCond
	filterMember := "QueryFilter"
	if in.ProjectionExpression != nil {
		if err := checkReadPaths(&expr.Projection{Paths: r.projPaths}, t, ix); err != nil {
			return nil, err
		}
	}
	if in.FilterExpression != nil {
		filterMember = "Filter Expression"
		// A path into a key of the schema read is a filter on that key.
		if err := checkReadPaths(filter, t, ix, keyNames...); err != nil {
			return nil, err
		}
	}
	if err := checkKeyValues(mkc); err != nil {
		return nil, err
	}
	if err := filterKeyAttr(filterMember, filter, keyNames); err != nil {
		return nil, err
	}
	reverse := in.ScanIndexForward != nil && !*in.ScanIndexForward
	if in.ExclusiveStartKey != nil {
		if err := startKey(in.ExclusiveStartKey, t, ix, false); err != nil {
			return nil, err
		}
		if err := checkStartPosition(mkc, ix == nil, ks.HasSortKey(), reverse, in.ExclusiveStartKey); err != nil {
			return nil, err
		}
	}
	if err := checkFilterProjected(t, ix, filter); err != nil {
		return nil, err
	}
	if err := r.checkSelectIndex(ix); err != nil {
		return nil, err
	}
	projNames := projectionNames(r.projPaths)
	if err := checkProjected(t, ix, projNames); err != nil {
		return nil, err
	}
	s := &readSpec{t: t, ix: ix, consistent: r.consistent, filter: filter, proj: r.proj, count: r.selected == selectCount,
		reverse: reverse, ixPaths: indexPaths(t, ix), fetch: lsiFetch(t, ix, r.selected, projNames), chargeEmpty: true}
	if in.Limit != nil {
		s.limit = int(*in.Limit)
	}
	if ix == nil {
		s.lastInRange = lastInRange(t, kc, reverse)
	}
	if multi {
		s.begin, s.end, err = multiQueryRange(t, ix, mkc)
	} else {
		s.begin, s.end, err = queryRange(t, ix, kc)
	}
	if err != nil {
		return nil, clientError(err)
	}
	if err := applyStart(s, in.ExclusiveStartKey); err != nil {
		return nil, clientError(err)
	}
	return s, nil
}

// singleKeyCondition is kc in the form of a multi-attribute condition, which
// the checks of the values and of the start key take.
func singleKeyCondition(kc *expr.KeyCondition) *expr.MultiKeyCondition {
	out := &expr.MultiKeyCondition{Hash: []expr.KeyLeaf{{Name: kc.PartitionKey, Op: expr.KeyEQ, Values: []types.AV{kc.PartitionValue}}}}
	if kc.Sort != nil {
		out.Range = []expr.KeyLeaf{{Name: kc.Sort.Name, Op: kc.Sort.Op, Values: kc.Sort.Values}}
	}
	return out
}

// checkKeyValues refuses, HASH attributes first and in key schema order, an
// empty string or binary key value, then a HASH value over 2048 bytes, HASH
// values over 2048 bytes together, and RANGE values over 1024 bytes together,
// a BETWEEN counting its larger bound (measured by the ExtendDB suite,
// tests/test_query_key_size_values.py and test_legacy_condition_parity.py).
// An index has the messages of the table.
func checkKeyValues(kc *expr.MultiKeyCondition) error {
	for _, l := range slices.Concat(kc.Hash, kc.Range) {
		for _, v := range l.Values {
			if err := types.CheckKeyNotEmpty(l.Name, v); err != nil {
				return clientError(err)
			}
		}
	}
	hash := 0
	for _, v := range kc.HashValues() {
		n := types.ValueSize(v)
		if n > types.MaxPartitionKeySize {
			return validation(MsgHashKeyTooLarge)
		}
		hash += n
	}
	if hash > types.MaxPartitionKeySize {
		return validation(MsgHashKeysTooLarge)
	}
	rng := 0
	for _, l := range kc.Range {
		size := 0
		for _, v := range l.Values {
			size = max(size, types.ValueSize(v))
		}
		rng += size
	}
	if rng > types.MaxSortKeySize {
		return validation(MsgRangeKeysTooLarge)
	}
	return nil
}

// lastInRange is readSpec.lastInRange for a Query of the table.
func lastInRange(t *catalog.Table, kc *expr.KeyCondition, reverse bool) func(types.Item) bool {
	if !t.KeySchema.HasSortKey() {
		return func(types.Item) bool { return true } // one item per partition
	}
	return func(key types.Item) bool { return kc.Sort != nil && atFarBound(kc.Sort, reverse, key) }
}

// atFarBound reports whether key is a table key after which no key in the
// scan direction can satisfy the sort key condition c: when its sort key
// equals the inclusive far bound of the condition (=; <= and the BETWEEN
// upper bound forward; >=, the BETWEEN lower bound and the begins_with prefix
// in reverse).
func atFarBound(c *expr.SortKeyCondition, reverse bool, key types.Item) bool {
	sk, ok := key[c.Name]
	if !ok {
		return false
	}
	v, v2 := c.Bounds()
	switch c.Op {
	case expr.KeyEQ:
		return types.Equal(sk, v)
	case expr.KeyLE:
		return !reverse && types.Equal(sk, v)
	case expr.KeyGE, expr.KeyBeginsWith:
		return reverse && types.Equal(sk, v)
	case expr.KeyBetween:
		if reverse {
			return types.Equal(sk, v)
		}
		return types.Equal(sk, v2)
	}
	return false
}

// queryRange returns the raw key range of a checked key condition.
func queryRange(t *catalog.Table, ix *catalog.Index, kc *expr.KeyCondition) ([]byte, []byte, error) {
	var prefix []byte
	var err error
	switch {
	case ix == nil:
		prefix, err = keys.PartitionPrefix(t.Prefix, kc.PartitionValue)
	case ix.Global:
		prefix, err = keys.GSIPartitionPrefix(t.Prefix, ix.Num, kc.PartitionValue)
	default:
		prefix, err = keys.LSIPartitionPrefix(t.Prefix, ix.Num, kc.PartitionValue)
	}
	if err != nil {
		return nil, nil, err
	}
	if kc.Sort == nil {
		b, e := keys.ComponentRange(prefix)
		return b, e, nil
	}
	op, err := sortOp(kc.Sort.Op)
	if err != nil {
		return nil, nil, err
	}
	v, v2 := kc.Sort.Bounds()
	return keys.SortKeyRange(prefix, op, v, v2)
}

// legacyKeyConditions checks KeyConditions (the key schema apart) and returns
// its conditions: their fields and values, then an operator no key takes.
func legacyKeyConditions(kc map[string]api.Condition) ([]expr.KeyLeaf, error) {
	if len(kc) == 0 {
		return nil, validation(MsgConditionsEmpty)
	}
	// An unknown operator is quoted (Alternator suite, test_key_conditions.py).
	// Its exact text was not measured: this is the one of Expected.
	for _, name := range sortedNames(kc) {
		if err := checkEnum("keyConditions."+name+".member.comparisonOperator", kc[name].ComparisonOperator, comparisonOperators...); err != nil {
			return nil, err
		}
	}
	exp, err := legacyConditions(kc)
	if err != nil {
		return nil, err
	}
	var out []expr.KeyLeaf
	for _, name := range sortedNames(exp) {
		if _, err := expectedCondition(name, exp[name]); err != nil {
			return nil, err
		}
		out = append(out, expr.KeyLeaf{Name: name, Op: legacyKeyOps[*kc[name].ComparisonOperator], Values: kc[name].AttributeValueList})
	}
	for _, l := range out {
		if l.Op == 0 {
			return nil, validation(MsgNotIndexable)
		}
	}
	return out, nil
}

// legacyKeyOps are the ComparisonOperators a key takes.
var legacyKeyOps = map[api.ComparisonOperator]expr.KeyOp{
	api.ComparisonOperatorEq:         expr.KeyEQ,
	api.ComparisonOperatorLt:         expr.KeyLT,
	api.ComparisonOperatorLe:         expr.KeyLE,
	api.ComparisonOperatorGt:         expr.KeyGT,
	api.ComparisonOperatorGe:         expr.KeyGE,
	api.ComparisonOperatorBetween:    expr.KeyBetween,
	api.ComparisonOperatorBeginsWith: expr.KeyBeginsWith,
}

// javaOrder returns distinct names, given in insertion order, in
// java.util.HashMap (HashSet) iteration order, as DynamoDB Local lists
// them: by bucket of the spread String.hashCode, then insertion order.
func javaOrder(names []string) []string { return javaOrderSeeded(names, 0) }

// javaOrderSeeded is javaOrder for set elements whose hash is seed +
// String.hashCode of the name.
func javaOrderSeeded(names []string, seed int32) []string {
	c := uint32(16)
	for float64(len(names)) > 0.75*float64(c) {
		c *= 2
	}
	mask := c - 1
	bucket := func(s string) uint32 {
		h := int32(0)
		for _, r := range s {
			if r >= 0x10000 {
				r -= 0x10000
				h = 31*h + int32(0xD800+(r>>10))
				h = 31*h + int32(0xDC00+(r&0x3FF))
				continue
			}
			h = 31*h + int32(r)
		}
		u := uint32(seed + h)
		return (u ^ (u >> 16)) & mask
	}
	out := append([]string(nil), names...)
	sort.SliceStable(out, func(i, j int) bool { return bucket(out[i]) < bucket(out[j]) })
	return out
}
