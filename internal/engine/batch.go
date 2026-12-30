package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	if err := checkReturnConsumedCapacity(in.ReturnConsumedCapacity); err != nil {
		return nil, err
	}
	if len(in.RequestItems) == 0 {
		return nil, validation(MsgBatchGetEmpty)
	}
	items, err := resolveBatchNames(in.RequestItems, e.Catalog.Config().Account, false)
	if err != nil {
		return nil, err
	}
	in = &api.BatchGetItemInput{RequestItems: items, ReturnConsumedCapacity: in.ReturnConsumedCapacity}
	// Every table's name, key list and duplicate keys (as given) first, then
	// the number of keys and every projection, then the tables' existence,
	// and each table's keys against its schema.
	names := sortedNames(in.RequestItems)
	// Before anything else: ExpressionAttributeNames without a
	// ProjectionExpression in a table, then expression and legacy
	// projections mixed across the tables (DynamoDB Local; ExtendDB suite,
	// tests/test_batch_operations.py).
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
	for _, ka := range in.RequestItems {
		n += len(ka.Keys)
	}
	if n > MaxBatchGetKeys {
		return nil, validation(MsgBatchGetTooMany)
	}
	projs := make([]*Projector, len(names))
	for i, name := range names {
		ka := in.RequestItems[name]
		if projs[i], err = ParseReadProjection(ka.ProjectionExpression, ka.AttributesToGet, ka.ExpressionAttributeNames); err != nil {
			return nil, err
		}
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
	table string
	req   api.WriteRequest
	op    *WriteOp
	size  int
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
	if err := checkReturnConsumedCapacity(in.ReturnConsumedCapacity); err != nil {
		return nil, err
	}
	if err := checkReturnItemCollectionMetrics(in.ReturnItemCollectionMetrics); err != nil {
		return nil, err
	}
	if len(in.RequestItems) == 0 {
		return nil, validation(MsgBatchWriteEmpty)
	}
	items, err := resolveBatchNames(in.RequestItems, e.Catalog.Config().Account, true)
	if err != nil {
		return nil, err
	}
	in = &api.BatchWriteItemInput{RequestItems: items, ReturnConsumedCapacity: in.ReturnConsumedCapacity, ReturnItemCollectionMetrics: in.ReturnItemCollectionMetrics}
	n := 0
	for _, l := range in.RequestItems {
		n += len(l)
	}
	if n > MaxBatchWrites {
		return nil, validation(MsgBatchWriteTooMany)
	}
	names := sortedNames(in.RequestItems)
	tables := make(map[string]*catalog.Table, len(names))
	for _, name := range names {
		if len(in.RequestItems[name]) == 0 {
			return nil, validation(fmt.Sprintf(msgBatchWriteNoList, name))
		}
		t, err := e.TableForRequest(ctx, &name)
		if err != nil {
			return nil, err
		}
		tables[name] = t
	}
	var writes []batchWrite
	for _, name := range names {
		t := tables[name]
		seen := map[string]bool{}
		for _, r := range in.RequestItems[name] {
			w := batchWrite{table: name, req: r}
			switch {
			case (r.PutRequest == nil) == (r.DeleteRequest == nil):
				return nil, validation(types.MsgMultipleTypes)
			case r.PutRequest != nil:
				if r.PutRequest.Item == nil {
					return nil, validation(types.MsgNullValue)
				}
				if len(r.PutRequest.Item) == 0 {
					return nil, validation(MsgPutItemNull)
				}
				item := r.PutRequest.Item
				if types.ItemSize(item) <= types.MaxItemSize { // PreparePut refuses a larger item first
					if err := types.KeySchemaError(types.ValidateItemKey(item, t.KeySchema)); err != nil {
						return nil, clientError(err)
					}
				}
				op, err := e.PreparePut(t, &api.PutItemInput{TableName: &name, Item: item})
				if err != nil {
					return nil, err
				}
				w.op, w.size = op, types.ItemSize(op.Item)
			default:
				if r.DeleteRequest.Key == nil {
					return nil, validation(types.MsgNullValue)
				}
				op, err := e.PrepareDelete(t, &api.DeleteItemInput{TableName: &name, Key: r.DeleteRequest.Key})
				if err != nil {
					return nil, err
				}
				w.op, w.size = op, types.ItemSize(op.Key)
			}
			p, err := keys.ItemPrefix(t.Prefix, t.KeySchema, w.op.Key)
			if err != nil {
				return nil, clientError(err)
			}
			if seen[string(p)] {
				return nil, validation(MsgBatchDuplicates)
			}
			seen[string(p)] = true
			writes = append(writes, w)
		}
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
// (fdbx.RunIdempotent), in the space of the first write's table: replayed
// after commit_unknown_result, the group would undo the writes committed
// since (decision D20). It stores the consumed capacity of each write.
func groupMarker(ws []batchWrite) fdbx.Marker[[]capacity.Consumed] {
	return fdbx.Marker[[]capacity.Consumed]{
		Key:    keys.MarkerKey(ws[0].op.Table.Prefix, []byte(MarkerID(time.Now()))),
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
	m := groupMarker(ws)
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
