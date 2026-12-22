package engine

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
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

// Messages of Query and Scan, word for word from DynamoDB Local
// (testdata/oracle_read.json).
const (
	MsgLimit               = "Limit must be greater than or equal to 1"
	MsgNoKeyCondition      = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
	MsgSelectEnum          = "Select must be ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, COUNT, or SPECIFIC_ATTRIBUTES"
	MsgSelectSpecific      = "Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"
	MsgAllProjectedNoIndex = "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"
	MsgConsistentGSI       = "Consistent reads are not supported on global secondary indexes"
	MsgValuesWithoutQuery  = "ExpressionAttributeValues can only be specified when using expressions: FilterExpression and KeyConditionExpression are null"
	MsgValuesWithoutScan   = "ExpressionAttributeValues can only be specified when using expressions: FilterExpression is null"
	MsgCondOpTwoElements   = "ConditionalOperator can only be used when Filter or Expected has two or more elements"
	MsgConditionsEmpty     = "Conditions must be at least length 1"
	MsgValuesTooLarge      = "ExpressionAttributeValues exceeds max size"
	MsgFilterTooLarge      = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"
	MsgRangeKeysTooLarge   = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
	MsgNotIndexable        = "Attempted conditional constraint is not an indexable operation"
	MsgRangeKeyScalar      = "Only scalar types can be used as Range Key values"

	MsgStartKeySize      = "Exclusive Start Key must have same size as table's key schema"
	MsgStartKeyInvalid   = "The provided starting key is invalid"
	MsgStartKeyPredicate = "The provided starting key does not match the range key predicate"
	MsgStartKeySegment   = "Exclusive start key must lie within the segment"
	// MsgStartKeyType is DynamoDB Local's message for an ExclusiveStartKey
	// attribute of the wrong type.
	MsgStartKeyType = "Type mismatch for attribute to update"

	msgNoIndex            = "The table does not have the specified index: %s"
	msgSelectWith         = "Cannot specify the %s when choosing to get %s"
	msgSelectAllGSI       = "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not supported for global secondary index %s because its projection type is not ALL"
	msgNotProjected       = "One or more parameter values were invalid: Global secondary index %s does not project [%s]"
	msgFilterNotProjected = "One or more parameter values were invalid: Secondary index %s does not project one or more filter attributes: [%s]"
	msgFilterKeyAttr      = "%s can only contain non-primary key attributes: Primary key attribute: %s"
	msgKeyScalar          = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: %s: %s"
	msgStartKeyRestart    = "The query can return at most one row and cannot be restarted. "
	// msgBackfilling is the real service's message for a GSI still being
	// created (not observable on DynamoDB Local, which creates indexes
	// synchronously).
	msgBackfilling = "Cannot read from backfilling global secondary index: %s"

	// Legacy KeyConditions messages (expr's own are not exported).
	msgKeyLength       = "Conditions can be of length 1 or 2 only"
	msgKeyMissed       = "Query condition missed key schema element"
	msgKeyNotSupported = "Query key condition not supported"
	msgKeyTypeMismatch = "One or more parameter values were invalid: Condition parameter type does not match schema type"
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
}

// page is the outcome of one Query or Scan page.
type page struct {
	items          []types.Item
	count, scanned int
	lek            types.Item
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
		if s.filter == nil || expr.Eval(s.filter, item) {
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
		if bytesRead >= PageBytes {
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
	var units float64
	if bytesRead > 0 {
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

// readParams are the members Query and Scan share.
type readParams struct {
	t           *catalog.Table
	ix          *catalog.Index
	sel         *api.Select
	attrs       []string
	projection  *string
	consistent  bool
	legacyNames []string // legacy members present, in DynamoDB's order
	exprNames   []string // expression members present, in DynamoDB's order
}

// checkSelect validates Select against the projection and the index.
func (p *readParams) checkSelect() (selectMode, error) {
	what := ""
	switch {
	case p.projection != nil:
		what = "ProjectionExpression"
	case len(p.attrs) > 0:
		what = "AttributesToGet"
	}
	if p.sel == nil {
		switch {
		case what != "":
			return selectSpecific, nil
		case p.ix != nil:
			return selectProjected, nil
		}
		return selectAll, nil
	}
	switch *p.sel {
	case api.SelectAllAttributes:
		if what != "" {
			return 0, validation(fmt.Sprintf(msgSelectWith, what, "ALL_ATTRIBUTES"))
		}
		if p.ix != nil && p.ix.Global && p.ix.Projection.Type != catalog.ProjectAll {
			return 0, validation(fmt.Sprintf(msgSelectAllGSI, p.ix.Name))
		}
		return selectAll, nil
	case api.SelectAllProjectedAttributes:
		if what != "" {
			return 0, validation(fmt.Sprintf(msgSelectWith, what, "ALL_PROJECTED_ATTRIBUTES"))
		}
		if p.ix == nil {
			return 0, validation(MsgAllProjectedNoIndex)
		}
		return selectProjected, nil
	case api.SelectCount:
		if what != "" {
			return 0, validation(fmt.Sprintf(msgSelectWith, what, "only the Count"))
		}
		return selectCount, nil
	case api.SelectSpecificAttributes:
		if what == "" {
			return 0, validation(MsgSelectSpecific)
		}
		return selectSpecific, nil
	}
	return 0, validation(MsgSelectEnum)
}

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

// checkKeyPaths rejects key attributes read through a nested path (pk.x,
// sk[0]): the table key first ("Key: pk"), then the index key ("IndexKey:
// gpk"). ixKS is the key schema of the queried index, or of every index for
// a KeyConditionExpression on the table (DynamoDB checks them too).
func checkKeyPaths(x any, t *catalog.Table, ixKS []types.KeySchema) error {
	if x == nil {
		return nil
	}
	if c, ok := x.(expr.Condition); ok && c == nil {
		return nil
	}
	if p, ok := x.(*expr.Projection); ok && p == nil {
		return nil
	}
	if err := expr.CheckKeyPaths(x, t.KeySchema); err != nil {
		return err
	}
	isTableKey := func(n string) bool { return n == t.KeySchema.PartitionKey || n == t.KeySchema.SortKey }
	for _, ks := range ixKS {
		for _, n := range []string{ks.PartitionKey, ks.SortKey} {
			if n == "" || isTableKey(n) {
				continue
			}
			if err := expr.CheckKeyPaths(x, types.KeySchema{PartitionKey: n}); err != nil {
				return validation(fmt.Sprintf(msgKeyScalar, "IndexKey", n))
			}
		}
	}
	return nil
}

// allIndexKeySchemas returns the key schemas of the table's indexes (see
// indexKeySchemas).
func allIndexKeySchemas(t *catalog.Table) []types.KeySchema {
	var out []types.KeySchema
	for _, ix := range t.Indexes() {
		out = append(out, indexKeySchemas(ix)...)
	}
	return out
}

// indexKeySchemas returns the key schema of ix for checkKeyPaths: its
// KeySchema, or, for a multi-attribute key, one schema per key attribute
// (HASH ones, then RANGE ones).
func indexKeySchemas(ix *catalog.Index) []types.KeySchema {
	if !ix.IsMulti() {
		return []types.KeySchema{ix.KeySchema}
	}
	var out []types.KeySchema
	for _, n := range ix.KeyNames() {
		out = append(out, types.KeySchema{PartitionKey: n})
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

// startKey validates an ExclusiveStartKey against the table and index key
// schemas (DynamoDB Local's checks and messages).
func startKey(esk types.Item, t *catalog.Table, ix *catalog.Index) error {
	type attr struct {
		name  string
		kind  types.Kind
		index bool
	}
	var want []attr
	seen := map[string]bool{}
	add := func(n string, k types.Kind, index bool) {
		if n != "" && !seen[n] {
			seen[n] = true
			want = append(want, attr{n, k, index})
		}
	}
	add(t.KeySchema.PartitionKey, t.KeySchema.PartitionKind, false)
	add(t.KeySchema.SortKey, t.KeySchema.SortKind, false)
	if ix != nil {
		for _, a := range ix.HashAttrs() {
			add(a.Name, a.Kind, true)
		}
		for _, a := range ix.RangeAttrs() {
			add(a.Name, a.Kind, true)
		}
	}
	if len(esk) == 0 {
		return validation(MsgStartKeyInvalid)
	}
	if len(esk) != len(want) {
		if ix != nil && ix.Global {
			return validation(MsgStartKeyInvalid)
		}
		return validation(MsgStartKeySize)
	}
	for _, a := range want {
		if _, ok := esk[a.name]; !ok {
			return validation(MsgStartKeyInvalid)
		}
	}
	for _, a := range want {
		if esk[a.name].Kind != a.kind {
			return validation(MsgStartKeyType)
		}
	}
	for _, a := range want {
		v := esk[a.name]
		empty := (v.Kind == types.KindS && v.S == "") || (v.Kind == types.KindB && len(v.B) == 0)
		if !empty {
			continue
		}
		if !a.index {
			err := types.ValidateItemKey(types.Item{a.name: v}, types.KeySchema{PartitionKey: a.name, PartitionKind: a.kind})
			return validation(msgStartKeyRestart + MsgStartKeyInvalid + ": " + clientMessage(err))
		}
		msg := MsgStartKeyInvalid + ": " + types.MsgIndexKeyEmptyPut + "IndexName: " + ix.Name + ", IndexKey: " + a.name
		// DynamoDB Local leaves the prefix out on a multi-attribute key.
		if ix.Global && !ix.IsMulti() {
			msg = msgStartKeyRestart + msg
		}
		return validation(msg)
	}
	return nil
}

func clientMessage(err error) string {
	if pe, ok := protocol.AsError(clientError(err)); ok {
		return pe.Message
	}
	return err.Error()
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

// mixing returns DynamoDB's error for legacy and expression members used
// together.
func (p *readParams) mixing() error {
	if len(p.legacyNames) > 0 && len(p.exprNames) > 0 {
		return mixingError(p.legacyNames, p.exprNames)
	}
	return nil
}

// projection parses ProjectionExpression or AttributesToGet (env already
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
			return nil, nil, validation(MsgDuplicateAttr)
		}
		seen[a] = true
		p.paths = append(p.paths, expr.Path{{Name: a}})
	}
	return p, p.paths, nil
}

// legacyFilter translates QueryFilter or ScanFilter with ConditionalOperator.
func legacyFilter(filter map[string]api.Condition, condOp *api.ConditionalOperator) (expr.Condition, error) {
	if len(filter) == 0 {
		// An empty filter is no filter (DynamoDB Local).
		if condOp != nil {
			return nil, validation(MsgCondOpWithoutExpected)
		}
		return nil, nil
	}
	if condOp != nil && len(filter) < 2 {
		return nil, validation(MsgCondOpTwoElements)
	}
	exp := make(map[string]api.ExpectedAttributeValue, len(filter))
	for _, name := range sortedNames(filter) {
		c := filter[name]
		if c.ComparisonOperator == nil {
			return nil, validation("Comparison type does not exist in DynamoDB")
		}
		exp[name] = legacyExpected(c)
	}
	return legacyCondition(exp, condOp)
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

// PrecheckQuery runs the checks DynamoDB makes before it rejects an
// invalid attribute value (protocol.TypedPrecheck): TableName, the table,
// Limit, IndexName, mixed legacy and expression parameters and the
// placeholder maps (keys, names; the values are checked next).
func (e *Engine) PrecheckQuery(ctx context.Context, in *api.QueryInput) error {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return err
	}
	if _, _, _, err = queryHead(t, true, in); err != nil {
		return err
	}
	// The invalid value may be in KeyConditions (the
	// ExpressionAttributeValues all decoded): a FilterExpression beside
	// KeyConditions is parsed first ("The expression can not be empty",
	// an undefined value: DynamoDB Local; ExtendDB suite,
	// tests/test_empty_expression.py).
	if in.FilterExpression != nil && in.KeyConditionExpression == nil && in.KeyConditions != nil && valuesDecoded(in.ExpressionAttributeValues) {
		env := newEnv(in.ExpressionAttributeNames, in.ExpressionAttributeValues)
		if err := env.Validate(); err != nil {
			return clientError(err)
		}
		if _, err := expr.ParseFilter(*in.FilterExpression, env); err != nil {
			return clientError(err)
		}
	}
	return nil
}

// valuesDecoded reports whether every ExpressionAttributeValues entry
// decoded (an invalid entry leaves the names with zero values,
// types.Values.UnmarshalJSON).
func valuesDecoded(vs types.Values) bool {
	for _, v := range vs {
		if v.Kind == types.KindInvalid {
			return false
		}
	}
	return true
}

// readCapacity is ConsumedCapacity for Query and Scan: DynamoDB Local
// answers an unknown ReturnConsumedCapacity as INDEXES there.
func readCapacity(c capacity.Consumed, mode *api.ReturnConsumedCapacity) *api.ConsumedCapacity {
	if mode != nil {
		if _, ok := capacity.ParseMode(string(*mode)); !ok {
			mode = api.Ptr(api.ReturnConsumedCapacityIndexes)
		}
	}
	return ConsumedCapacity(c, mode)
}

// Query implements the Query operation.
func (e *Engine) Query(ctx context.Context, in *api.QueryInput) (*api.QueryOutput, error) {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return nil, err
	}
	s, err := e.prepareQuery(t, in)
	if err != nil {
		return nil, err
	}
	pg, err := e.readPage(ctx, s)
	if err != nil {
		return nil, err
	}
	capacity.Record(ctx, capacity.Read, pg.consumed)
	return &api.QueryOutput{Items: pg.items, Count: int32(pg.count), ScannedCount: int32(pg.scanned),
		LastEvaluatedKey: pg.lek, ConsumedCapacity: readCapacity(pg.consumed, in.ReturnConsumedCapacity)}, nil
}

// prepareQuery validates a Query in DynamoDB's order (testdata/oracle_read.json).
// queryHead runs the checks of a Query up to the placeholder maps: they
// come before attribute values are validated (PrecheckQuery) and start
// prepareQuery.
func queryHead(t *catalog.Table, pre bool, in *api.QueryInput) (*readParams, *catalog.Index, *expr.Env, error) {
	if in.Limit != nil && *in.Limit < 1 {
		return nil, nil, nil, validation(MsgLimit)
	}
	ix, err := lookupIndex(t, in.IndexName)
	if err != nil {
		return nil, nil, nil, err
	}
	p := &readParams{t: t, ix: ix, sel: in.Select, attrs: in.AttributesToGet, projection: in.ProjectionExpression,
		consistent: in.ConsistentRead != nil && *in.ConsistentRead}
	// KeyConditions only counts as a legacy member next to a
	// KeyConditionExpression (it may be used with FilterExpression and
	// ProjectionExpression); an empty AttributesToGet is absent.
	if len(in.AttributesToGet) > 0 {
		p.legacyNames = append(p.legacyNames, "AttributesToGet")
	}
	if in.QueryFilter != nil {
		p.legacyNames = append(p.legacyNames, "QueryFilter")
	}
	if in.ConditionalOperator != nil {
		p.legacyNames = append(p.legacyNames, "ConditionalOperator")
	}
	if in.KeyConditions != nil && in.KeyConditionExpression != nil {
		p.legacyNames = append(p.legacyNames, "KeyConditions")
	}
	if in.ProjectionExpression != nil {
		p.exprNames = append(p.exprNames, "ProjectionExpression")
	}
	if in.FilterExpression != nil {
		p.exprNames = append(p.exprNames, "FilterExpression")
	}
	if in.KeyConditionExpression != nil {
		p.exprNames = append(p.exprNames, "KeyConditionExpression")
	}
	if err := p.mixing(); err != nil {
		return nil, nil, nil, err
	}
	if len(p.exprNames) == 0 && len(in.ExpressionAttributeNames) > 0 {
		return nil, nil, nil, validation(MsgNamesWithoutExpr)
	}
	if in.FilterExpression == nil && in.KeyConditionExpression == nil && len(in.ExpressionAttributeValues) > 0 {
		return nil, nil, nil, validation(MsgValuesWithoutQuery)
	}
	env := newEnv(in.ExpressionAttributeNames, in.ExpressionAttributeValues)
	if len(p.exprNames) > 0 {
		validate := env.Validate
		if pre {
			validate = env.ValidateKeys // names are checked after the values
		}
		if err := validate(); err != nil {
			return nil, nil, nil, clientError(err)
		}
		if env.ValuesSize() > expr.MaxValuesSize {
			return nil, nil, nil, validation(MsgValuesTooLarge)
		}
	}
	return p, ix, env, nil
}

func (e *Engine) prepareQuery(t *catalog.Table, in *api.QueryInput) (*readSpec, error) {
	p, ix, env, err := queryHead(t, false, in)
	if err != nil {
		return nil, err
	}
	var filter expr.Condition
	filterMember := "Filter Expression"
	if in.FilterExpression != nil {
		if filter, err = expr.ParseFilter(*in.FilterExpression, env); err != nil {
			return nil, clientError(err)
		}
		if env.ResolvedSize(*in.FilterExpression) > expr.MaxResolvedSize {
			return nil, validation(MsgFilterTooLarge)
		}
	} else {
		filterMember = "QueryFilter"
		if filter, err = legacyFilter(in.QueryFilter, in.ConditionalOperator); err != nil {
			return nil, err
		}
	}
	proj, projPaths, err := parseReadProjection(in.ProjectionExpression, in.AttributesToGet, env)
	if err != nil {
		return nil, err
	}
	var kcCond expr.Condition
	if in.KeyConditionExpression != nil {
		if kcCond, err = expr.ParseKeyCondition(*in.KeyConditionExpression, env); err != nil {
			return nil, clientError(err)
		}
	}
	var legacyKC map[string]expr.Condition
	if in.KeyConditions != nil {
		if legacyKC, err = legacyKeyConditions(in.KeyConditions); err != nil {
			return nil, err
		}
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	if in.KeyConditionExpression == nil && in.KeyConditions == nil {
		return nil, validation(MsgNoKeyCondition)
	}
	var ixKS []types.KeySchema
	if ix != nil {
		ixKS = indexKeySchemas(ix)
	}
	if in.FilterExpression != nil {
		if err := checkKeyPaths(filter, t, ixKS); err != nil {
			return nil, clientError(err)
		}
	}
	if in.ProjectionExpression != nil {
		if err := checkKeyPaths(&expr.Projection{Paths: projPaths}, t, ixKS); err != nil {
			return nil, clientError(err)
		}
	}
	if kcCond != nil {
		kcKS := ixKS
		if ix == nil {
			kcKS = allIndexKeySchemas(t)
		}
		if err := checkKeyPaths(kcCond, t, kcKS); err != nil {
			return nil, clientError(err)
		}
	}
	if ix != nil && ix.Global && p.consistent {
		return nil, validation(MsgConsistentGSI)
	}
	ks := readSchema(t, ix)
	var kc *expr.KeyCondition
	var mkc *expr.MultiKeyCondition // multi-attribute GSI key: kc stays nil
	keyNames := []string{ks.PartitionKey, ks.SortKey}
	switch {
	case ix != nil && ix.IsMulti():
		keyNames = ix.KeyNames()
		if kcCond != nil {
			mkc, err = expr.CheckMultiKeyCondition(kcCond, ix.HashAttrs(), ix.RangeAttrs())
			err = clientError(err)
		} else {
			mkc, err = legacyMultiKeyCondition(legacyKC, in.KeyConditions, ix)
		}
		if err == nil {
			err = checkMultiKeyConditionValues(mkc, ix)
		}
	case kcCond != nil:
		if kc, err = expr.CheckKeyCondition(kcCond, ks); err != nil {
			err = clientError(err)
		}
	default:
		kc, err = legacyKeyCondition(legacyKC, in.KeyConditions, ks)
	}
	if err != nil {
		return nil, err
	}
	if kc != nil {
		if err := checkKeyConditionValues(kc, ix); err != nil {
			return nil, err
		}
	}
	if in.ExclusiveStartKey != nil {
		if err := startKey(in.ExclusiveStartKey, t, ix); err != nil {
			return nil, err
		}
		reverse := in.ScanIndexForward != nil && !*in.ScanIndexForward
		if ix == nil && kc.Sort != nil && kc.Sort.Op != expr.KeyEQ && atFarBound(kc, reverse, in.ExclusiveStartKey) {
			// No later key in the scan direction can satisfy the condition.
			// With "sk = :v" at :v, DynamoDB Local answers an empty page
			// (Amazon DynamoDB: "The provided exclusive start key is
			// invalid"); we keep Local's answer.
			return nil, validation(MsgStartKeyPredicate)
		}
		match := false
		if mkc != nil {
			match = mkc.Match(in.ExclusiveStartKey)
		} else {
			match = kc.Match(in.ExclusiveStartKey)
		}
		if !match {
			return nil, validation(MsgStartKeyPredicate)
		}
	}
	if err := filterKeyAttr(filterMember, filter, keyNames); err != nil {
		return nil, err
	}
	if err := checkFilterProjected(t, ix, filter); err != nil {
		return nil, err
	}
	sel, err := p.checkSelect()
	if err != nil {
		return nil, err
	}
	projNames := projectionNames(projPaths)
	if err := checkProjected(t, ix, projNames); err != nil {
		return nil, err
	}
	s := &readSpec{t: t, ix: ix, consistent: p.consistent, filter: filter, proj: proj, count: sel == selectCount,
		reverse: in.ScanIndexForward != nil && !*in.ScanIndexForward, ixPaths: indexPaths(t, ix),
		fetch: lsiFetch(t, ix, sel, projNames)}
	if in.Limit != nil {
		s.limit = int(*in.Limit)
	}
	switch {
	case ix == nil && !t.KeySchema.HasSortKey():
		s.lastInRange = func(types.Item) bool { return true } // one item per partition
	case ix == nil:
		s.lastInRange = func(key types.Item) bool { return atFarBound(kc, s.reverse, key) }
	}
	if mkc != nil {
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

// checkKeyConditionValues refuses, after the key schema checks and before
// ExclusiveStartKey and the filter on key attributes, an empty string or
// binary key value (partition key first), then a sort key value over 1024
// bytes, a BETWEEN counting its larger bound (DynamoDB Local; the ExtendDB
// suite measured the same on Amazon DynamoDB). DynamoDB Local does not limit
// the partition key value here, Amazon DynamoDB does (2048 bytes, not
// reproduced). On an index (ix not nil) an empty value gets the index
// wording, with IndexName and IndexKey, even for the table's partition key
// on an LSI (DynamoDB Local).
func checkKeyConditionValues(kc *expr.KeyCondition, ix *catalog.Index) error {
	if err := emptyKeyValue(kc.PartitionKey, kc.PartitionValue, ix); err != nil {
		return err
	}
	if kc.Sort == nil {
		return nil
	}
	size := 0
	for _, v := range kc.Sort.Values {
		if err := emptyKeyValue(kc.Sort.Name, v, ix); err != nil {
			return err
		}
		size = max(size, types.ValueSize(v))
	}
	if size > types.MaxSortKeySize {
		return validation(MsgRangeKeysTooLarge)
	}
	return nil
}

// msgIndexKeyEmpty is the start of the message for an empty key value in
// a Query on an index, followed by "string" or "binary", then
// msgIndexKeyEmptyEnd and "IndexName: <index>, IndexKey: <attribute>".
const (
	msgIndexKeyEmpty    = "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty "
	msgIndexKeyEmptyEnd = " value. "
)

func emptyKeyValue(name string, v types.AV, ix *catalog.Index) error {
	err := types.CheckKeyNotEmpty(name, v)
	if err == nil || ix == nil {
		return clientError(err)
	}
	kind := "string"
	if v.Kind == types.KindB {
		kind = "binary"
	}
	return validation(msgIndexKeyEmpty + kind + msgIndexKeyEmptyEnd + "IndexName: " + ix.Name + ", IndexKey: " + name)
}

// atFarBound reports whether key is a table key after which no key in the
// scan direction can satisfy kc: when its sort key equals the inclusive far bound
// of the condition (=; <= and the BETWEEN upper bound forward; >= and the
// BETWEEN lower bound in reverse).
func atFarBound(kc *expr.KeyCondition, reverse bool, key types.Item) bool {
	if kc.Sort == nil {
		return false
	}
	sk, ok := key[kc.Sort.Name]
	if !ok {
		return false
	}
	v, v2 := kc.Sort.Bounds()
	switch kc.Sort.Op {
	case expr.KeyEQ:
		return types.Equal(sk, v)
	case expr.KeyLE:
		return !reverse && types.Equal(sk, v)
	case expr.KeyGE:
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

// legacyKeyConditions translates KeyConditions (argument checks only; the
// key schema is checked later, by legacyKeyCondition).
func legacyKeyConditions(kc map[string]api.Condition) (map[string]expr.Condition, error) {
	if len(kc) == 0 {
		return nil, validation(MsgConditionsEmpty)
	}
	out := make(map[string]expr.Condition, len(kc))
	for _, name := range sortedNames(kc) {
		c := kc[name]
		if c.ComparisonOperator == nil {
			return nil, validation("Comparison type does not exist in DynamoDB")
		}
		cond, err := expectedCondition(name, legacyExpected(c))
		if err != nil {
			return nil, err
		}
		out[name] = cond
	}
	return out, nil
}

// legacyKeyCondition checks translated KeyConditions against the key schema.
func legacyKeyCondition(conds map[string]expr.Condition, raw map[string]api.Condition, ks types.KeySchema) (*expr.KeyCondition, error) {
	if len(conds) > 2 {
		return nil, validation(msgKeyLength)
	}
	if len(conds) == 2 && !ks.HasSortKey() {
		return nil, validation(msgKeyNotSupported)
	}
	pk, ok := raw[ks.PartitionKey]
	if !ok {
		return nil, validation(msgKeyMissed)
	}
	for _, v := range pk.AttributeValueList {
		if v.Kind != ks.PartitionKind {
			return nil, validation(msgKeyTypeMismatch)
		}
	}
	if *pk.ComparisonOperator != api.ComparisonOperatorEq {
		return nil, validation(msgKeyNotSupported)
	}
	var sk api.Condition
	hasSort := false
	if len(conds) == 2 {
		if !ks.HasSortKey() {
			return nil, validation(msgKeyNotSupported)
		}
		if sk, hasSort = raw[ks.SortKey]; !hasSort {
			return nil, validation(msgKeyMissed)
		}
	}
	out := &expr.KeyCondition{PartitionKey: ks.PartitionKey, PartitionValue: pk.AttributeValueList[0]}
	if !hasSort {
		return out, nil
	}
	if len(sk.AttributeValueList) == 0 {
		return nil, validation(MsgRangeKeyScalar)
	}
	for _, v := range sk.AttributeValueList {
		if v.Kind != ks.SortKind {
			return nil, validation(msgKeyTypeMismatch)
		}
	}
	var op expr.KeyOp
	switch *sk.ComparisonOperator {
	case api.ComparisonOperatorEq:
		op = expr.KeyEQ
	case api.ComparisonOperatorLt:
		op = expr.KeyLT
	case api.ComparisonOperatorLe:
		op = expr.KeyLE
	case api.ComparisonOperatorGt:
		op = expr.KeyGT
	case api.ComparisonOperatorGe:
		op = expr.KeyGE
	case api.ComparisonOperatorBetween:
		op = expr.KeyBetween
	case api.ComparisonOperatorBeginsWith:
		op = expr.KeyBeginsWith
	default:
		return nil, validation(MsgNotIndexable)
	}
	out.Sort = &expr.SortKeyCondition{Name: ks.SortKey, Op: op, Values: sk.AttributeValueList}
	return out, nil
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
