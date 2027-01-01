package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Limits of the batch operations.
const (
	MaxBatchGetKeys = 100
	MaxBatchWrites  = 25
	// BatchGetBytes bounds the items a BatchGetItem returns: once the item
	// sizes read (whole items, whatever the projection, as DynamoDB Local
	// counts them) would exceed 16 MB, the remaining keys go to
	// UnprocessedKeys.
	BatchGetBytes = 16 << 20
	// batchTxBytes bounds the item bytes written by one transaction of
	// BatchWriteItem: hooks add their own writes (stream images, index
	// entries), and a transaction must stay below 10 MB.
	batchTxBytes = 2 << 20
)

// Messages of the batch operations (DynamoDB Local).
const (
	MsgBatchGetEmpty     = "BatchGetItem must have some requests set"
	MsgBatchGetTooMany   = "Too many items requested for the BatchGetItem call"
	MsgBatchWriteEmpty   = "BatchWriteItem cannot have a null or no requests set"
	MsgBatchWriteTooMany = "Too many items requested for the BatchWriteItem call"
	MsgBatchDuplicates   = "Provided list of item keys contains duplicates"
	msgBatchGetNoKeys    = "The list of keys in RequestItems for BatchGetItem is required: %s has empty list"
	msgBatchWriteNoList  = "The batch write request list for a table cannot be null or empty: %s"
)

// checkBatch checks what the service reads of a batch before its attribute
// values: the enums, the names of the tables, then the numbers of tables and
// of requests per table (faults). It returns the requests by table name.
func checkBatch[V any](e *Engine, m map[string]V, write bool, empty string, faults func(map[string]V) error, enums ...error) (map[string]V, error) {
	for _, err := range enums {
		if err != nil {
			return nil, err
		}
	}
	if len(m) == 0 {
		return nil, validation(empty)
	}
	items, err := resolveBatchNames(m, e.Catalog.Config().Account, write)
	if err != nil {
		return nil, err
	}
	return items, faults(m)
}

func (e *Engine) checkBatchGet(in *api.BatchGetItemInput) (map[string]api.KeysAndAttributes, error) {
	return checkBatch(e, in.RequestItems, false, MsgBatchGetEmpty, batchGetCounts, checkReturnConsumedCapacity(in.ReturnConsumedCapacity))
}

func (e *Engine) checkBatchWrite(in *api.BatchWriteItemInput) (map[string][]api.WriteRequest, error) {
	return checkBatch(e, in.RequestItems, true, MsgBatchWriteEmpty, batchWriteCounts,
		checkReturnConsumedCapacity(in.ReturnConsumedCapacity), checkReturnItemCollectionMetrics(in.ReturnItemCollectionMetrics))
}

// batchGetCounts refuses more than MaxBatchGetKeys tables, and a table with
// more keys than that or none; a missing list has its own message (ExtendDB
// suite, tests/python/test_batch.py).
func batchGetCounts(m map[string]api.KeysAndAttributes) error {
	var c protocol.Constraints
	if len(m) > MaxBatchGetKeys {
		c.At("RequestItems", protocol.MaxLength(MaxBatchGetKeys))
	}
	for _, name := range sortedNames(m) {
		switch n := len(m[name].Keys); {
		case n > MaxBatchGetKeys:
			c.At("RequestItems."+name+".member.Keys", protocol.MaxLength(MaxBatchGetKeys))
		case n == 0 && m[name].Keys != nil:
			c.At("RequestItems."+name+".member.Keys", protocol.MinLength(1))
		}
	}
	return c.Err()
}

// batchWriteCounts is batchGetCounts for the lists of a BatchWriteItem: the
// older form of the message, which gives the whole request.
func batchWriteCounts(m map[string][]api.WriteRequest) error {
	names := sortedNames(m)
	lists := false
	for _, name := range names {
		lists = lists || len(m[name]) > MaxBatchWrites || m[name] != nil && len(m[name]) == 0
	}
	if !lists && len(m) <= MaxBatchWrites {
		return nil
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(name + "=[")
		for j := range m[name] {
			if j > 0 {
				b.WriteString(", ")
			}
			b.WriteString("WriteRequest")
		}
		b.WriteByte(']')
	}
	b.WriteByte('}')
	var c protocol.Constraints
	if len(m) > MaxBatchWrites {
		c.Value(b.String(), "requestItems", protocol.MaxLength(MaxBatchWrites))
	}
	if lists {
		c.Value(b.String(), "requestItems", "Map value must satisfy constraint: ["+protocol.MaxLength(MaxBatchWrites)+", "+protocol.MinLength(1)+"]")
	}
	return c.Err()
}

// PrecheckBatchGet and PrecheckBatchWrite return the error of a batch whose
// attribute values do not all decode (PrecheckItem): a fault checkBatch
// finds, else invalid.
func (e *Engine) PrecheckBatchGet(in *api.BatchGetItemInput, invalid error) error {
	if _, err := e.checkBatchGet(in); err != nil {
		return err
	}
	return invalid
}

func (e *Engine) PrecheckBatchWrite(in *api.BatchWriteItemInput, invalid error) error {
	if _, err := e.checkBatchWrite(in); err != nil {
		return err
	}
	return invalid
}

type batchGetTable struct {
	name       string
	t          *catalog.Table
	req        api.KeysAndAttributes
	proj       *Projector
	keys       []types.Item
	consistent bool
}

// BatchGetItem implements the BatchGetItem operation: every key is read in
// one snapshot transaction (parallel reads); items beyond BatchGetBytes of
// response are returned in UnprocessedKeys.
func (e *Engine) BatchGetItem(ctx context.Context, in *api.BatchGetItemInput) (*api.BatchGetItemOutput, error) {
	items, err := e.checkBatchGet(in)
	if err != nil {
		return nil, err
	}
	in = &api.BatchGetItemInput{RequestItems: items, ReturnConsumedCapacity: in.ReturnConsumedCapacity}
	names := sortedNames(in.RequestItems)
	// In this order (ExtendDB suite, tests/test_batch_operations.py):
	// ExpressionAttributeNames without a ProjectionExpression in a table,
	// expression and legacy projections mixed across the tables, duplicate
	// keys as given, every projection, the number of keys in all, then what
	// needs the tables: their existence and each key against its schema.
	anyLegacy, anyExpr := false, false
	for _, name := range names {
		ka := in.RequestItems[name]
		if len(ka.ExpressionAttributeNames) > 0 && ka.ProjectionExpression == nil {
			return nil, validation(MsgNamesWithoutExpr)
		}
		anyLegacy = anyLegacy || len(ka.AttributesToGet) > 0
		anyExpr = anyExpr || ka.ProjectionExpression != nil
	}
	if anyLegacy && anyExpr {
		return nil, mixingError([]string{"AttributesToGet"}, []string{"ProjectionExpression"})
	}
	for _, name := range names {
		ka := in.RequestItems[name]
		if len(ka.Keys) == 0 {
			return nil, validation(fmt.Sprintf(msgBatchGetNoKeys, name))
		}
		for i := range ka.Keys {
			for j := 0; j < i; j++ {
				if types.EqualItems(ka.Keys[i], ka.Keys[j]) {
					return nil, validation(MsgBatchDuplicates)
				}
			}
		}
	}
	n := 0
	projs := make([]*Projector, len(names))
	for i, name := range names {
		ka := in.RequestItems[name]
		n += len(ka.Keys)
		if projs[i], err = ParseReadProjection(ka.ProjectionExpression, ka.AttributesToGet, ka.ExpressionAttributeNames); err != nil {
			return nil, err
		}
	}
	if n > MaxBatchGetKeys {
		return nil, validation(MsgBatchGetTooMany)
	}
	tables := make([]*batchGetTable, 0, len(names))
	for i, name := range names {
		ka := in.RequestItems[name]
		t, err := e.TableForRequest(ctx, &name)
		if err != nil {
			return nil, err
		}
		tables = append(tables, &batchGetTable{name: name, t: t, req: ka, proj: projs[i], consistent: ka.ConsistentRead != nil && *ka.ConsistentRead})
	}
	for _, bt := range tables {
		if err := bt.proj.CheckKeyPaths(bt.t); err != nil {
			return nil, err
		}
	}
	for _, bt := range tables {
		seen := map[string]bool{}
		for _, k := range bt.req.Keys {
			if err := checkKey(k, bt.t); err != nil {
				return nil, err
			}
			p, err := keys.ItemPrefix(bt.t.Prefix, bt.t.KeySchema, k)
			if err != nil {
				return nil, clientError(err)
			}
			if seen[string(p)] {
				return nil, validation(MsgBatchDuplicates)
			}
			seen[string(p)] = true
			bt.keys = append(bt.keys, types.KeyOf(k, bt.t.KeySchema))
		}
	}
	if ValidateOnly(ctx) { // placement.go
		return &api.BatchGetItemOutput{}, nil
	}
	gated, err := gateKeys(ctx, tables)
	if err != nil {
		return nil, err
	}
	stored, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) ([][]Stored, error) {
		fs := make([][]itemFuture, len(tables))
		for i, bt := range tables {
			cur, err := e.Catalog.Table(tr, bt.name)
			if err != nil {
				return nil, err
			}
			if cur.ID != bt.t.ID {
				return nil, catalog.NotFound()
			}
			for _, k := range bt.keys {
				f, err := startRead(tr.Snapshot(), cur, k)
				if err != nil {
					return nil, err
				}
				fs[i] = append(fs[i], f)
			}
		}
		out := make([][]Stored, len(tables))
		for i := range fs {
			for _, f := range fs[i] {
				s, err := f.get()
				if err != nil {
					return nil, err
				}
				out[i] = append(out[i], s)
			}
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	out := &api.BatchGetItemOutput{Responses: map[string][]types.Item{}, UnprocessedKeys: map[string]api.KeysAndAttributes{}}
	var tally capacity.Tally
	total := 0
	for i, bt := range tables {
		items := []types.Item{}
		unprocessed := gated[bt.name]
		c := tally.Table(bt.name)
		for j, s := range stored[i] {
			if s.Item == nil {
				// An absent key costs the minimum read (ExtendDB suite,
				// tests/test_legacy_condition_parity.py).
				c.AddTable(capacity.ReadUnits(0, bt.consistent))
				continue
			}
			if total+s.Size > BatchGetBytes {
				unprocessed = append(unprocessed, bt.keys[j])
				continue
			}
			total += s.Size
			items = append(items, bt.proj.Apply(s.Item))
			c.AddTable(capacity.ReadUnits(s.Size, bt.consistent))
		}
		out.Responses[bt.name] = items
		if len(unprocessed) > 0 {
			ka := bt.req
			ka.Keys = unprocessed
			out.UnprocessedKeys[bt.name] = ka
		}
	}
	capacity.RecordTally(ctx, capacity.Read, &tally)
	out.ConsumedCapacity = consumedList(&tally, in.ReturnConsumedCapacity)
	return out, nil
}

// consumedList is ConsumedCapacity for the batch and transaction
// operations: one entry per table.
func consumedList(t *capacity.Tally, mode *api.ReturnConsumedCapacity) []api.ConsumedCapacity {
	if mode == nil {
		return nil
	}
	m, ok := capacity.ParseMode(string(*mode))
	if !ok || m == capacity.ModeNone {
		return nil
	}
	var out []api.ConsumedCapacity
	for _, r := range t.Reports(m) {
		cc := &api.ConsumedCapacity{TableName: api.Ptr(r.TableName), CapacityUnits: api.Ptr(api.Double(r.CapacityUnits))}
		if r.Table != nil {
			cc.Table = &api.Capacity{CapacityUnits: api.Ptr(api.Double(r.Table.CapacityUnits))}
		}
		if len(r.GlobalSecondaryIndexes) > 0 {
			cc.GlobalSecondaryIndexes = map[string]api.Capacity{}
			for k, v := range r.GlobalSecondaryIndexes {
				cc.GlobalSecondaryIndexes[k] = api.Capacity{CapacityUnits: api.Ptr(api.Double(v.CapacityUnits))}
			}
		}
		if len(r.LocalSecondaryIndexes) > 0 {
			cc.LocalSecondaryIndexes = map[string]api.Capacity{}
			for k, v := range r.LocalSecondaryIndexes {
				cc.LocalSecondaryIndexes[k] = api.Capacity{CapacityUnits: api.Ptr(api.Double(v.CapacityUnits))}
			}
		}
		out = append(out, *cc)
	}
	return out
}

// batchWrite is one validated request of a BatchWriteItem.
type batchWrite struct {
	table  string
	req    api.WriteRequest
	parsed *writeRequest
	op     *WriteOp
	size   int
}

// parse is the request stage of w (request.go).
func (w *batchWrite) parse() (err error) {
	put, del := w.req.PutRequest, w.req.DeleteRequest
	switch {
	case (put == nil) == (del == nil):
		return validation(types.MsgMultipleTypes)
	case put != nil && put.Item == nil, del != nil && del.Key == nil:
		return validation(types.MsgNullValue)
	case put != nil && len(put.Item) == 0:
		return validation(MsgPutItemNull)
	case put != nil:
		w.parsed, err = parseWriteEntry(putMembers(w.put()))
	default:
		w.parsed, err = parseWriteEntry(deleteMembers(w.delete()))
	}
	return err
}

func (w *batchWrite) put() *api.PutItemInput {
	return &api.PutItemInput{TableName: &w.table, Item: w.req.PutRequest.Item}
}

func (w *batchWrite) delete() *api.DeleteItemInput {
	return &api.DeleteItemInput{TableName: &w.table, Key: w.req.DeleteRequest.Key}
}

// bind checks w against its table and sets its operation.
func (w *batchWrite) bind(e *Engine, t *catalog.Table) (err error) {
	if w.req.PutRequest == nil {
		if w.op, err = bindDelete(t, w.delete(), w.parsed); err == nil {
			w.size = types.ItemSize(w.op.Key)
		}
		return err
	}
	in := w.put()
	if types.ItemSize(in.Item) <= types.MaxItemSize { // bindPut refuses a larger item first
		if err := types.KeySchemaError(types.ValidateItemKey(in.Item, t.KeySchema)); err != nil {
			return clientError(err)
		}
	}
	if w.op, err = e.bindPut(t, in, w.parsed); err == nil {
		w.size = types.ItemSize(w.op.Item)
	}
	return err
}

// BatchWriteItem implements the BatchWriteItem operation. Every request is
// validated before anything is written; the writes then run in as many FDB
// transactions as their size needs (batchTxBytes of items each). Only a
// group known not to have committed (runGroup settles a group whose commit
// was attempted) goes to UnprocessedItems: a transaction that fails while
// another one committed, one that gave up on contention even when none
// committed (contended), and, once a group committed, one that finds its
// table gone (moved by package migrate, or dropped) with every group not
// run yet. A group settled as committed (its marker is there) is
// processed. A group whose outcome stays unknown fails the request: its
// requests may have been applied, so they are never reported unprocessed.
func (e *Engine) BatchWriteItem(ctx context.Context, in *api.BatchWriteItemInput) (*api.BatchWriteItemOutput, error) {
	items, err := e.checkBatchWrite(in)
	if err != nil {
		return nil, err
	}
	in = &api.BatchWriteItemInput{RequestItems: items, ReturnConsumedCapacity: in.ReturnConsumedCapacity, ReturnItemCollectionMetrics: in.ReturnItemCollectionMetrics}
	// The body of every request, their number, then the tables, and each
	// request against its table.
	names := sortedNames(in.RequestItems)
	var writes []batchWrite
	for _, name := range names {
		if len(in.RequestItems[name]) == 0 {
			return nil, validation(fmt.Sprintf(msgBatchWriteNoList, name))
		}
		for _, r := range in.RequestItems[name] {
			w := batchWrite{table: name, req: r}
			if err := w.parse(); err != nil {
				return nil, err
			}
			writes = append(writes, w)
		}
	}
	if len(writes) > MaxBatchWrites {
		return nil, validation(MsgBatchWriteTooMany)
	}
	tables := make(map[string]*catalog.Table, len(names))
	for _, name := range names {
		if tables[name], err = e.TableForRequest(ctx, &name); err != nil {
			return nil, err
		}
	}
	seen := map[string]map[string]bool{} // key prefixes by table
	for i := range writes {
		w := &writes[i]
		t := tables[w.table]
		if err := w.bind(e, t); err != nil {
			return nil, err
		}
		p, err := keys.ItemPrefix(t.Prefix, t.KeySchema, w.op.Key)
		if err != nil {
			return nil, clientError(err)
		}
		if seen[w.table][string(p)] {
			return nil, validation(MsgBatchDuplicates)
		}
		if seen[w.table] == nil {
			seen[w.table] = map[string]bool{}
		}
		seen[w.table][string(p)] = true
	}

	if ValidateOnly(ctx) { // placement.go
		return &api.BatchWriteItemOutput{}, nil
	}
	writes, gatedWrites, err := gateWrites(ctx, names, writes)
	if err != nil {
		return nil, err
	}

	origin := OriginFromContext(ctx, "BatchWriteItem")
	if origin.RequestID == "" {
		origin.RequestID = protocol.NewUUID()
	}
	now := e.Now()
	var (
		tally capacity.Tally
		done  int
		// collections of the committed writes
		collections = NewCollections(in.ReturnItemCollectionMetrics)
		failed      []batchWrite
		firstErr    error
		protoErr    error
		// unknown is the error of a group whose outcome could not be
		// settled: the request fails with it.
		unknown error
		// halted: a group failed with a client error (its table gone, an
		// item an index created since refuses) after another group of the
		// request committed.
		halted bool
	)
	stopped := func() bool { return protoErr != nil || unknown != nil || halted }
	var run func(ws []batchWrite)
	run = func(ws []batchWrite) {
		if stopped() { // second half of a split group
			failed = append(failed, ws...)
			return
		}
		consumed, maybe, err := e.runGroup(ctx, origin, now, ws)
		if err != nil && len(ws) > 1 && !maybe && fdbx.IsCode(err, fdbx.CodeTransactionTooLarge) {
			h := len(ws) / 2
			run(ws[:h])
			run(ws[h:])
			return
		}
		if err != nil {
			if maybe {
				unknown = err
				return
			}
			if _, ok := protocol.AsError(err); ok {
				// A client error after a group committed (the table went
				// away at a move's fence or DeleteTable, an index created
				// by UpdateTable refuses an item that the request's first
				// validation accepted): answering it would tell the client
				// that nothing was written, and make the client, or the
				// cells router (which replays the whole request in the
				// table's new cell on ResourceNotFoundException), apply the
				// committed groups again over writes made since. This
				// group and the rest go to UnprocessedItems; resent, they
				// get the error then, with nothing committed before.
				if done > 0 {
					halted = true
					failed = append(failed, ws...)
					return
				}
				if protoErr == nil {
					protoErr = err
				}
				return
			}
			if firstErr == nil && !contended(err) {
				firstErr = err
			}
			failed = append(failed, ws...)
			return
		}
		done += len(ws)
		for i, w := range ws {
			collections.Add(w.op.Table, w.op.Key)
			tally.Table(w.table).Merge(consumed[i])
		}
	}
	from, size := 0, 0 // first write of the next group, its item bytes
	for i, w := range writes {
		if size > 0 && size+w.size > batchTxBytes {
			run(writes[from:i])
			from, size = i, 0
			if stopped() {
				break
			}
		}
		size += w.size
	}
	if !stopped() {
		run(writes[from:])
		from = len(writes)
	}
	if unknown != nil {
		return nil, unknown
	}
	if protoErr != nil {
		return nil, protoErr
	}
	failed = append(failed, writes[from:]...) // not run: halted
	if done == 0 && firstErr != nil {
		return nil, firstErr
	}
	out := &api.BatchWriteItemOutput{UnprocessedItems: map[string][]api.WriteRequest{}}
	for _, w := range append(gatedWrites, failed...) {
		out.UnprocessedItems[w.table] = append(out.UnprocessedItems[w.table], w.req)
	}
	capacity.RecordTally(ctx, capacity.Write, &tally)
	out.ConsumedCapacity = consumedList(&tally, in.ReturnConsumedCapacity)
	if collections != nil {
		out.ItemCollectionMetrics = collections.Tables
	}
	return out, nil
}

// contended reports a group transaction that gave up on contention: the
// fdbx loop spent its retry budget (*fdbx.RetryError: conflicts, timeouts),
// or a conflict, timeout or too old read version surfaced otherwise. Its
// requests go to UnprocessedItems, also when no other group committed,
// rather than failing the request (found by test/differential's load test:
// 16 clients writing batches of 8 hot items). Only groups settled as not
// committed get here: a group whose retry budget ran out after a commit
// that did happen (commit_unknown_result, then the budget) is settled as
// committed by runGroup, and one that cannot be settled fails the request
// (UnprocessedItems are, for the client, requests not applied: its resend
// would land after writes made since and undo them).
func contended(err error) bool {
	var re *fdbx.RetryError
	return errors.As(err, &re) || fdbx.IsCode(err, fdbx.CodeNotCommitted) || fdbx.IsCode(err, fdbx.CodeTransactionTimedOut) || fdbx.IsCode(err, 1007)
}

// groupMarker is the idempotency marker of one group of BatchWriteItem
// (fdbx.RunIdempotent): replayed after commit_unknown_result, the group
// would undo the writes committed since (decision D20). It is a marker of
// the cell: in the space of one of its tables, it would go with that table,
// and the group be taken for not committed although it wrote the others. It
// stores the consumed capacity of each write.
func (e *Engine) groupMarker() fdbx.Marker[[]capacity.Consumed] {
	return fdbx.Marker[[]capacity.Consumed]{
		Key:    e.Catalog.CellMarkerKey(),
		Encode: func(c []capacity.Consumed) ([]byte, error) { return json.Marshal(c) },
		Decode: func(b []byte) ([]capacity.Consumed, error) {
			var c []capacity.Consumed
			return c, json.Unmarshal(b, &c)
		},
	}
}

// runGroup runs one group's transaction loop (writeGroup under
// groupMarker).
//
// When the loop fails after an attempt reached its commit (the outcome of
// a commit_unknown_result, or of a timeout while committing, is not known
// when the retry budget runs out), the group is settled (settleGroup),
// unless the loop's *fdbx.RetryError says no attempt may have committed
// (only conflicts): its marker says whether it committed (then the stored
// response is returned, without error), else the marker key is written so
// that no attempt still in flight can commit. maybe reports a group whose
// outcome could not be settled: the writes may have been applied, and err
// wraps the settling transaction's error (a spent budget: 503), never a
// client error.
func (e *Engine) runGroup(ctx context.Context, origin Origin, now time.Time, ws []batchWrite) (_ []capacity.Consumed, maybe bool, _ error) {
	if len(ws) == 0 { // every write gated (throttling)
		return nil, false, nil
	}
	m := e.groupMarker()
	committing := false // an attempt got as far as its commit
	res, err := fdbx.RunIdempotent(ctx, e.DB, m, func(tr fdb.Transaction) ([]capacity.Consumed, error) {
		res, err := e.writeGroup(ctx, origin, now, tr, ws)
		if err == nil {
			committing = true
		}
		return res, err
	})
	if err == nil || !committing {
		return res, false, err
	}
	if re := (*fdbx.RetryError)(nil); errors.As(err, &re) && !re.MaybeCommitted {
		// The budget ran out on commits that all failed as conflicts
		// (or were never sent): the group did not commit, nothing to
		// settle.
		return nil, false, err
	}
	c, committed, serr := e.settleGroup(ctx, m)
	switch {
	case serr != nil:
		// Not err: a ResourceNotFoundException (the table fenced after an
		// attempt that may have committed) would make the cells router
		// replay the whole request.
		return nil, true, fmt.Errorf("engine: batch write of unknown outcome (%v): %w", err, serr)
	case committed:
		return c, false, nil
	}
	return nil, false, err
}

// settleGroup decides the outcome of a group transaction that failed after
// reaching its commit, in one transaction: the marker present (a normal
// read) means the group committed, and its stored response is returned;
// absent, the marker key is cleared (a write that stores nothing), so that
// an attempt still in flight, which holds a read conflict on that key
// (fdbx.RunIdempotent), can no longer commit: the group did not and will
// not commit. A read-only check would not do: a commit still in flight
// could land after it. An error leaves the outcome unknown. It runs within
// the request's retry budget, often spent already: then it makes one
// attempt (a fdbx loop always makes one), which on a key no other request
// writes rarely fails but for an unavailable cluster.
func (e *Engine) settleGroup(ctx context.Context, m fdbx.Marker[[]capacity.Consumed]) ([]capacity.Consumed, bool, error) {
	type outcome struct {
		consumed  []capacity.Consumed
		committed bool
	}
	o, err := fdbx.Run(ctx, e.DB, func(tr fdb.Transaction) (outcome, error) {
		v, err := fdbx.ReadMarker(tr, m.Key)
		if err != nil {
			return outcome{}, err
		}
		if v == nil {
			tr.Clear(fdb.Key(m.Key))
			return outcome{}, nil
		}
		c, err := m.Decode(fdbx.MarkerPayload(v))
		if err != nil {
			return outcome{}, fmt.Errorf("engine: decode batch marker: %w", err)
		}
		return outcome{consumed: c, committed: true}, nil
	})
	return o.consumed, o.committed, err
}

// writeGroup applies writes in tr (unconditional puts and deletes
// returning nothing), one attempt of a group's transaction loop.
func (e *Engine) writeGroup(ctx context.Context, origin Origin, now time.Time, tr fdb.Transaction, ws []batchWrite) ([]capacity.Consumed, error) {
	tx := NewTx(tr, origin, now)
	res := make([]capacity.Consumed, len(ws))
	for i, w := range ws {
		ch, err := e.Check(ctx, tx, w.op)
		if err != nil {
			return nil, err
		}
		if ch.Failed {
			return nil, errors.New("engine: unconditional batch write failed its condition")
		}
		r, err := e.Apply(ctx, tx, ch)
		if err != nil {
			return nil, err
		}
		res[i] = r.Consumed
	}
	return res, nil
}

// MsgBatchAccounts refuses a BatchWriteItem over the tables of two accounts.
const MsgBatchAccounts = "Invalid request! All tables in the request must be from a single account."

// checkBatchNames checks the keys of RequestItems, table names or table
// ARNs. The service prints its own dump of the whole map as the value; ours
// names the key at fault. A write to a table ARN of another account is
// refused as such, a read is not.
func checkBatchNames(names []string, account string, write bool) error {
	for _, k := range names {
		var c protocol.Constraints
		if n := utf8.RuneCountInString(k); n >= 1 && n <= 1024 {
			continue
		}
		if write {
			c.Value("{"+k+"=...}", "requestItems", "Map keys must satisfy constraint: ["+protocol.MaxLength(1024)+", "+protocol.MinLength(1)+"]")
		} else {
			catalog.AddNameBounds(&c, k, "RequestItems."+k)
		}
		if err := c.Err(); err != nil {
			return err
		}
	}
	if write {
		accounts := map[string]bool{}
		for _, k := range names {
			if a, ok := catalog.ARNAccount(k); ok {
				accounts[a] = true
			} else {
				accounts[account] = true
			}
		}
		if len(accounts) > 1 {
			return validation(MsgBatchAccounts)
		}
	}
	for _, k := range names {
		if write && catalog.ForeignTableARN(k, account) {
			return protocol.NewAccessDeniedException(catalog.MsgAccessDenied)
		}
		if m := catalog.BatchKeyFault(k); m != "" {
			var c protocol.Constraints
			c.Value("{"+k+"=...}", "requestItems", m)
			return c.Err()
		}
	}
	return nil
}

// resolveBatchNames checks the keys of RequestItems and replaces table ARNs
// by table names: the request goes on, and is answered, under the names, as
// DynamoDB Local does ("Responses" keyed by the name). A table given twice,
// by its name and by its ARN, is refused (the service's answer is not
// known).
func resolveBatchNames[V any](m map[string]V, account string, write bool) (map[string]V, error) {
	names := sortedNames(m)
	if err := checkBatchNames(names, account, write); err != nil {
		return nil, err
	}
	out := make(map[string]V, len(m))
	for _, k := range names {
		name, err := catalog.ResolveTableName(&k)
		if err != nil {
			return nil, err
		}
		if _, dup := out[*name]; dup {
			var c protocol.Constraints
			c.Value("{"+k+"=...}", "requestItems", "Map keys must satisfy constraint: ["+catalog.MsgInvalidARN+"]")
			return nil, c.Err()
		}
		out[*name] = m[k]
	}
	return out, nil
}
