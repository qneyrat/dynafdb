package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"time"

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

// WriteOp is a validated item write, independent of the stored state
// (phase 1, Prepare*). It can be checked and applied in any transaction.
type WriteOp struct {
	Kind WriteKind
	// Table is the descriptor the request was validated against. Check
	// re-reads the descriptor in its transaction and refuses a table that
	// was deleted and recreated meanwhile (other ID).
	Table *catalog.Table
	// Key is the primary key (key attributes only).
	Key types.Item
	// Item is the item a Put writes.
	Item types.Item
	// Update is the parsed UpdateExpression (or the AttributeUpdates
	// translated to one); nil for an UpdateItem without update, which
	// creates the item from its key.
	Update *expr.Update
	// Cond is the ConditionExpression (or the translated Expected); nil
	// when unconditional.
	Cond expr.Condition
	// ReturnValues is NONE, ALL_OLD, UPDATED_OLD, ALL_NEW or UPDATED_NEW.
	ReturnValues api.ReturnValue
	// ReturnOldOnFailure is ReturnValuesOnConditionCheckFailure=ALL_OLD.
	ReturnOldOnFailure bool
	// Legacy is true when Update comes from AttributeUpdates (run-time
	// type errors then use the legacy message).
	Legacy bool
	// TooDeep is true when Item nests past types.MaxNesting: only a PartiQL
	// INSERT gets here with one, refused once its condition holds.
	TooDeep bool
}

// Idempotent reports whether replaying the write after an unknown commit
// result yields the same item and response when nothing else writes the
// item meanwhile: an unconditional Put or Delete returning nothing. Write
// still gives such writes a marker: a replay after another client's write
// would undo that write (an acknowledged write lost, found by
// test/linearizability; decision D20).
func (op *WriteOp) Idempotent() bool {
	return op.Cond == nil && (op.ReturnValues == "" || op.ReturnValues == api.ReturnValueNone) &&
		(op.Kind == WritePut || op.Kind == WriteDelete)
}

// Checked is a WriteOp after phase 2 (Check): the stored item was read in
// the transaction, the condition evaluated and the new item computed.
type Checked struct {
	Op    *WriteOp
	Table *catalog.Table // descriptor read in this transaction
	Old   Stored
	// New is the item after the write (nil for Delete, ConditionCheck and an
	// Update that only removes, on a key without item: expr.Update.OnlyRemoves).
	New     types.Item
	NewSize int
	// Failed is true when the condition is false; nothing must be applied.
	Failed bool
}

// WriteResult is the outcome of an applied write.
type WriteResult struct {
	// Attributes is what ReturnValues asks for (nil: no Attributes member).
	Attributes types.Item
	// Consumed holds the table units and the index units the hooks charged.
	Consumed capacity.Consumed
	Old, New types.Item
}

// Check is phase 2 of a write, in tx: read the current item (a normal read,
// so a concurrent writer of the same item makes the transaction retry),
// evaluate the condition and compute the new item. A false condition is
// not an error: Checked.Failed is set (TransactWriteItems turns it into a
// cancellation reason, single-item operations into
// ConditionalCheckFailedException). An error met once the item is read (an
// operand's type, a path the item does not have) comes with a Checked that
// only holds the old item.
func (e *Engine) Check(ctx context.Context, tx *Tx, op *WriteOp) (*Checked, error) {
	t, err := e.Catalog.Table(tx.Tr, op.Table.Name)
	if err != nil {
		return nil, err
	}
	if t.ID != op.Table.ID {
		return nil, catalog.NotFound()
	}
	if op.Kind == WritePut && t.Version != op.Table.Version {
		// PreparePut validated the item against op.Table: an index
		// created since (UpdateTable) must refuse it too, as it refuses an
		// UpdateItem's new item below.
		if err := e.validateItem(t, WritePut, op.Item); err != nil {
			return nil, err
		}
	}
	e.prefetch(tx, t, op.Key) // prefetch.go
	old, err := ReadItem(tx.Tr, t, op.Key)
	if err != nil {
		return nil, err
	}
	ch := &Checked{Op: op, Table: t, Old: old}
	if op.Cond != nil && !expr.Eval(op.Cond, old.Item) {
		ch.Failed = true
		return ch, nil
	}
	switch op.Kind {
	case WritePut:
		if op.TooDeep {
			return ch, validation(types.MsgNestingShort)
		}
		ch.New = op.Item
	case WriteUpdate:
		base := old.Item
		if base == nil {
			base = op.Key
		}
		switch {
		case op.Update == nil:
			ch.New = types.CloneItem(base)
		case old.Item == nil && op.Update.OnlyRemoves():
			// Nothing to remove, and the item is not created.
			return ch, nil
		default:
			n, err := op.Update.ApplyUpdate(base, t.KeySchema)
			if err != nil {
				var ee *expr.Error
				if op.Legacy && errors.As(err, &ee) && ee.Message == expr.MsgUpdateBadType {
					return ch, validation(MsgLegacyTypeMismatch)
				}
				return ch, clientError(err)
			}
			ch.New = n
		}
		if err := e.validateItem(t, WriteUpdate, ch.New); err != nil {
			return ch, err
		}
	}
	if ch.New != nil {
		ch.NewSize = types.ItemSize(ch.New)
	}
	return ch, nil
}

// validateItem runs the hooks' ItemValidator on the item a write of kind
// stores in t.
func (e *Engine) validateItem(t *catalog.Table, kind WriteKind, item types.Item) error {
	for _, h := range e.hooks {
		if v, ok := h.(ItemValidator); ok {
			if err := v.ValidateItem(t, kind, item); err != nil {
				return clientError(err)
			}
		}
	}
	return nil
}

// Apply is phase 3 of a write, in tx: write or delete the item chunks,
// charge the table units, run the mutation hooks and compute the returned
// attributes. ch must not be Failed. A ConditionCheck applies nothing and
// costs one write unit.
func (e *Engine) Apply(ctx context.Context, tx *Tx, ch *Checked) (*WriteResult, error) {
	op, t := ch.Op, ch.Table
	res := &WriteResult{Consumed: capacity.Consumed{TableName: t.Name}, Old: ch.Old.Item, New: ch.New}
	switch op.Kind {
	case WriteCheck:
		res.Consumed.AddTable(capacity.WriteUnits(0))
		return res, nil
	case WritePut, WriteUpdate:
		if ch.New == nil { // expr.Update.OnlyRemoves, no item
			res.Consumed.AddTable(capacity.WriteUnits(0))
			break
		}
		if err := putItem(tx.Tr, t, op.Key, ch.New); err != nil {
			return nil, err
		}
		if ch.Old.Item != nil {
			res.Consumed.AddTable(capacity.ReplaceUnits(ch.Old.Size, ch.NewSize))
		} else {
			res.Consumed.AddTable(capacity.WriteUnits(ch.NewSize))
		}
	case WriteDelete:
		if ch.Old.Item != nil {
			if err := deleteItem(tx.Tr, t, op.Key); err != nil {
				return nil, err
			}
		}
		res.Consumed.AddTable(capacity.WriteUnits(ch.Old.Size))
	}
	if ch.Old.Item != nil || ch.New != nil {
		m := &Mutation{Tx: tx, Table: t, Kind: op.Kind, Key: op.Key, Old: ch.Old.Item, New: ch.New,
			OldSize: ch.Old.Size, NewSize: ch.NewSize, Consumed: &res.Consumed}
		for _, h := range e.hooks {
			if err := h.OnMutation(ctx, m); err != nil {
				return nil, err
			}
		}
		if err := tx.Err(); err != nil {
			return nil, err
		}
	}
	res.Attributes = returned(op, ch)
	return res, nil
}

func returned(op *WriteOp, ch *Checked) types.Item {
	var out types.Item
	switch op.ReturnValues {
	case api.ReturnValueAllOld:
		out = ch.Old.Item
	case api.ReturnValueAllNew:
		out = ch.New
	case api.ReturnValueUpdatedOld:
		if ch.Old.Item != nil && op.Update != nil {
			out = op.Update.ReturnedAttributes(ch.Old.Item)
		}
	case api.ReturnValueUpdatedNew:
		if op.Update != nil {
			out = op.Update.ReturnedAttributes(ch.New)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ConditionFailed returns the ConditionalCheckFailedException of a failed
// single-item write, with the old item when ReturnValuesOnConditionCheckFailure
// is ALL_OLD and the item exists.
func ConditionFailed(ch *Checked) error {
	if ch.Op.ReturnOldOnFailure && ch.Old.Item != nil {
		return protocol.NewConditionalCheckFailedException("", ch.Old.Item)
	}
	return protocol.NewConditionalCheckFailedException("", nil)
}

// encodeMarker stores the response of a write, not the item (decision
// D11): uvarint(len(consumed JSON)), the consumed capacity as JSON, then
// the returned attributes in the item codec (absent when none).
func encodeMarker(r *WriteResult) ([]byte, error) {
	cj, err := json.Marshal(r.Consumed)
	if err != nil {
		return nil, err
	}
	out := binary.AppendUvarint(nil, uint64(len(cj)))
	out = append(out, cj...)
	if r.Attributes != nil {
		out = types.AppendItem(out, r.Attributes)
	}
	return out, nil
}

func decodeMarker(b []byte) (*WriteResult, error) {
	n, k := binary.Uvarint(b)
	if k <= 0 || uint64(len(b)-k) < n {
		return nil, errors.New("engine: corrupt marker")
	}
	r := &WriteResult{}
	if err := json.Unmarshal(b[k:k+int(n)], &r.Consumed); err != nil {
		return nil, err
	}
	if rest := b[k+int(n):]; len(rest) > 0 {
		it, err := types.DecodeItem(rest)
		if err != nil {
			return nil, err
		}
		r.Attributes = it
	}
	return r, nil
}

// Write runs one item write in its own transaction (Check then Apply),
// with an idempotency marker when the write is not idempotent. An error of a
// write that failed on its item comes with a result that only holds its
// consumed capacity.
func (e *Engine) Write(ctx context.Context, origin Origin, op *WriteOp) (*WriteResult, error) {
	if origin.RequestID == "" {
		origin.RequestID = protocol.NewUUID()
	}
	// The marker gets its own ID, chosen once before the retry loop: two
	// writes of one request (or a client reusing a request ID) never share
	// a marker.
	now := e.Now()
	markerID := MarkerID(time.Now()) // the GC's clock, not e.Now (tests)
	failedSize := -1                 // size of the item of a write that failed on it
	fn := func(tr fdb.Transaction) (*WriteResult, error) {
		failedSize = -1
		tx := NewTx(tr, origin, now)
		ch, err := e.Check(ctx, tx, op)
		if err != nil {
			if _, refused := protocol.AsError(err); refused && ch != nil {
				failedSize = ch.Old.Size
			}
			return nil, err
		}
		if ch.Failed {
			failedSize = ch.Old.Size
			return nil, ConditionFailed(ch)
		}
		return e.Apply(ctx, tx, ch)
	}
	// Every write has a marker, idempotent ones too (decision D20): an
	// unconditional Put replayed after commit_unknown_result would
	// overwrite the writes committed since its first commit.
	m := fdbx.Marker[*WriteResult]{
		Key:    keys.MarkerKey(op.Table.Prefix, []byte(markerID)),
		Encode: encodeMarker,
		Decode: decodeMarker,
	}
	res, err := fdbx.RunIdempotent(ctx, e.DB, m, fn)
	switch {
	case err == nil:
		capacity.Record(ctx, capacity.Write, res.Consumed)
	case failedSize >= 0:
		// A write that fails on its item, by its condition or its update,
		// consumes write units on the table, for the size of the existing
		// item, at least one (ExtendDB suite, measured on Amazon DynamoDB).
		// The recorder sees them (throttling, metrics) and
		// BatchExecuteStatement answers them; the operations on one item
		// do not.
		c := capacity.Consumed{TableName: op.Table.Name}
		c.AddTable(capacity.WriteUnits(failedSize))
		capacity.Record(ctx, capacity.Write, c)
		return &WriteResult{Consumed: c}, err
	}
	return res, err
}
