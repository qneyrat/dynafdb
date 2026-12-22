package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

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
	if len(in.RequestItems) == 0 {
		return nil, validation(MsgBatchGetEmpty)
	}
	items, err := resolveBatchNames(in.RequestItems)
	if err != nil {
		return nil, err
	}
	in = &api.BatchGetItemInput{RequestItems: items, ReturnConsumedCapacity: in.ReturnConsumedCapacity}
	// DynamoDB Local checks every table's name, key list and duplicate keys
	// (as given) first, then the number of keys, the tables' existence, and
	// each table's keys against its schema and its projection.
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
		if err := catalog.CheckTableName(&name); err != nil {
			return nil, err
		}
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
	tables := make([]*batchGetTable, 0, len(names))
	for _, name := range names {
		ka := in.RequestItems[name]
		t, err := e.TableForRequest(ctx, &name)
		if err != nil {
			return nil, err
		}
		tables = append(tables, &batchGetTable{name: name, t: t, req: ka, consistent: ka.ConsistentRead != nil && *ka.ConsistentRead})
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
		proj, err := PrepareProjection(bt.t, bt.req.ProjectionExpression, bt.req.AttributesToGet, bt.req.ExpressionAttributeNames)
		if err != nil {
			return nil, err
		}
		bt.proj = proj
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
// transactions as their size needs (batchTxBytes of items each). A
// transaction that fails while another one committed leaves its requests in
// UnprocessedItems, and so does a transaction that gave up on contention
// even when none committed (contended). A transaction whose loop failed
// after it did commit (its marker is there) is processed.
func (e *Engine) BatchWriteItem(ctx context.Context, in *api.BatchWriteItemInput) (*api.BatchWriteItemOutput, error) {
	if len(in.RequestItems) == 0 {
		return nil, validation(MsgBatchWriteEmpty)
	}
	items, err := resolveBatchNames(in.RequestItems)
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
		if err := catalog.CheckTableName(&name); err != nil {
			return nil, err
		}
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
				op, err := e.PreparePut(t, &api.PutItemInput{TableName: &name, Item: r.PutRequest.Item})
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
		tally     capacity.Tally
		done      int
		failed    []batchWrite
		firstErr  error
		protoErr  error
		fatalErr  error // a group of unknown outcome (marker unreadable)
		groupFrom = 0
		groupSize = 0
	)
	var run func(ws []batchWrite)
	run = func(ws []batchWrite) {
		if len(ws) == 0 { // every write gated (throttling)
			return
		}
		m := groupMarker(ws)
		consumed, err := fdbx.RunIdempotent(ctx, e.DB, m, func(tr fdb.Transaction) ([]capacity.Consumed, error) {
			return e.writeGroup(ctx, origin, now, tr, ws)
		})
		if err != nil && len(ws) > 1 && fdbx.IsCode(err, fdbx.CodeTransactionTooLarge) {
			h := len(ws) / 2
			run(ws[:h])
			run(ws[h:])
			return
		}
		_, client := protocol.AsError(err)
		if err != nil && !client && mayHaveCommitted(err) {
			// The loop may have given up after a commit that did happen
			// (commit_unknown_result, then a spent retry budget), or with
			// an attempt still committing (transaction_timed_out): the
			// group's marker tells, once groupCommitted has made sure no
			// attempt can land later. Such a group is processed, never
			// unprocessed: the client's resend would apply it again, after
			// the writes made since (an acknowledged write lost). When the
			// marker cannot be settled, the outcome stays unknown and the
			// request fails, as a single-item write does.
			c, committed, rerr := groupCommitted(ctx, e.DB, m)
			switch {
			case rerr != nil:
				if fatalErr == nil {
					fatalErr = err
				}
			case committed:
				consumed, err = c, nil
			}
		}
		if err != nil {
			if client && protoErr == nil {
				protoErr = err
			}
			if firstErr == nil && !contended(err) {
				firstErr = err
			}
			failed = append(failed, ws...)
			return
		}
		done += len(ws)
		for i, w := range ws {
			tally.Table(w.table).Merge(consumed[i])
		}
	}
	for i, w := range writes {
		if groupSize > 0 && groupSize+w.size > batchTxBytes {
			run(writes[groupFrom:i])
			if protoErr != nil {
				return nil, protoErr
			}
			if fatalErr != nil {
				return nil, fatalErr
			}
			groupFrom, groupSize = i, 0
		}
		groupSize += w.size
	}
	run(writes[groupFrom:])
	if protoErr != nil {
		return nil, protoErr
	}
	if fatalErr != nil {
		return nil, fatalErr
	}
	if done == 0 && firstErr != nil {
		return nil, firstErr
	}
	out := &api.BatchWriteItemOutput{UnprocessedItems: map[string][]api.WriteRequest{}}
	for _, w := range append(gatedWrites, failed...) {
		out.UnprocessedItems[w.table] = append(out.UnprocessedItems[w.table], w.req)
	}
	capacity.RecordTally(ctx, capacity.Write, &tally)
	out.ConsumedCapacity = consumedList(&tally, in.ReturnConsumedCapacity)
	return out, nil
}

// contended reports a group transaction that gave up on contention: the
// fdbx loop spent its retry budget (*fdbx.RetryError: conflicts, timeouts),
// or a conflict, timeout or too old read version surfaced otherwise. Its
// requests go to UnprocessedItems, also when no other group committed,
// rather than failing the request (found by test/differential's load test:
// 16 clients writing batches of 8 hot items). A group whose retry budget
// ran out after a commit that did happen (commit_unknown_result, then a
// spent budget) is not one of them: BatchWriteItem finds its marker
// (groupCommitted) and counts it as processed.
func contended(err error) bool {
	var re *fdbx.RetryError
	return errors.As(err, &re) || fdbx.IsCode(err, fdbx.CodeNotCommitted) || fdbx.IsCode(err, fdbx.CodeTransactionTimedOut) || fdbx.IsCode(err, 1007)
}

// mayHaveCommitted reports whether a failed group loop may have left a
// commit behind: false only for a spent retry budget whose attempts all
// failed before or at commit with a conflict (fdbx.RetryError.MaybeCommitted
// false), the common case under contention, which then costs no further
// transaction. Any other error is settled by groupCommitted.
func mayHaveCommitted(err error) bool {
	var re *fdbx.RetryError
	return !errors.As(err, &re) || re.MaybeCommitted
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

// abandonedGroup is the marker payload groupCommitted writes for a group
// that did not commit. It is not JSON, so no Encode of a group yields it.
var abandonedGroup = []byte("abandoned")

// groupCommitted settles a group whose transaction loop failed: ok when one
// of its attempts committed (the loop gave up after commit_unknown_result
// or transaction_timed_out), with the stored consumed capacity.
//
// The marker is read first, without committing. Its absence is not enough:
// an attempt whose loop gave up may still be committing, and land after
// the read. So when it is absent, a transaction reads it again and, still
// absent, writes it with the abandonedGroup payload and commits. Every attempt holds a read conflict on the marker key from
// a read version older than this transaction's, so one still in flight
// either committed before this read version (the marker is seen), or
// commits between it and this commit (this transaction conflicts and reads
// again), or is refused for that conflict. The transaction touches only
// the group's own marker key: it does not contend with other writers.
func groupCommitted(ctx context.Context, d *fdbx.DB, m fdbx.Marker[[]capacity.Consumed]) ([]capacity.Consumed, bool, error) {
	v, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) {
		return fdbx.ReadMarker(tr, m.Key)
	})
	if err != nil {
		return nil, false, err
	}
	if v != nil {
		return decodeGroup(m, v)
	}
	v, err = fdbx.Run(ctx, d, func(tr fdb.Transaction) ([]byte, error) {
		v, err := fdbx.ReadMarker(tr, m.Key)
		if err != nil || v != nil {
			return v, err
		}
		tr.Set(fdb.Key(m.Key), fdbx.MarkerValue(time.Now(), abandonedGroup))
		return nil, nil
	})
	if err != nil || v == nil {
		return nil, false, err
	}
	return decodeGroup(m, v)
}

// decodeGroup decodes a group's marker value: not committed when it holds
// the abandonedGroup payload (written by groupCommitted).
func decodeGroup(m fdbx.Marker[[]capacity.Consumed], v []byte) ([]capacity.Consumed, bool, error) {
	p := fdbx.MarkerPayload(v)
	if bytes.Equal(p, abandonedGroup) {
		return nil, false, nil
	}
	c, err := m.Decode(p)
	if err != nil {
		return nil, false, fmt.Errorf("engine: decode batch marker: %w", err)
	}
	return c, true, nil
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

// resolveBatchNames accepts table ARNs as RequestItems keys
// (catalog.ResolveTableName): the request then goes on, and is answered,
// under the bare table names, as DynamoDB Local does ("Responses" keyed by
// the name). When an ARN and the bare name of one table are both given,
// the keys are kept as sent (the ARN then fails the name check).
func resolveBatchNames[V any](m map[string]V) (map[string]V, error) {
	arn := false
	for k := range m {
		if strings.HasPrefix(k, "arn:") {
			arn = true
			break
		}
	}
	if !arn {
		return m, nil
	}
	out := make(map[string]V, len(m))
	for k, v := range m {
		name, err := catalog.ResolveTableName(&k)
		if err != nil {
			return nil, err
		}
		if _, dup := out[*name]; dup {
			return m, nil
		}
		out[*name] = v
	}
	return out, nil
}
