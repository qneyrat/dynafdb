package txn

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// action is one TransactItems entry after validation.
type action struct {
	i      int
	member string // "put", "update", "delete" or "conditionCheck" (message paths)
	kind   engine.WriteKind

	tableName *string
	key       types.Item // Key, or Item for a Put
	item      types.Item
	cond      *string
	update    *string
	names     map[string]string
	values    types.Values
	onFail    *api.ReturnValuesOnConditionCheckFailure

	t  *catalog.Table
	op *engine.WriteOp
	// reason, when set, is the message of a ValidationError cancellation
	// reason known before any read: a key attribute of the wrong scalar
	// type or too large (op is nil), or an update of a key attribute (op then only
	// checks the item's condition, which DynamoDB evaluates first).
	reason string
	// dup makes a failed condition a DuplicateItem reason (a PartiQL
	// INSERT of ExecuteTransaction, partiql.go).
	dup bool
}

// keyUpdateCheck builds the op of an Update that sets a key attribute: a
// ConditionCheck of its condition, if any.
func keyUpdateCheck(a *action) (*engine.WriteOp, error) {
	op := &engine.WriteOp{Kind: engine.WriteCheck, Table: a.t, Key: types.KeyOf(a.key, a.t.KeySchema),
		ReturnOldOnFailure: a.onFail != nil && *a.onFail == api.ReturnValuesOnConditionCheckFailureAllOld}
	if a.cond != nil {
		cond, err := expr.ParseCondition(*a.cond, &expr.Env{Names: a.names, Values: a.values})
		if err != nil {
			return nil, exprError(err)
		}
		op.Cond = cond
	}
	return op, nil
}

func newAction(i int, it api.TransactWriteItem) (*action, error) {
	n := 0
	a := &action{i: i}
	if p := it.Put; p != nil {
		n++
		*a = action{i: i, member: "put", kind: engine.WritePut, tableName: p.TableName, item: p.Item, key: p.Item,
			cond: p.ConditionExpression, names: p.ExpressionAttributeNames, values: p.ExpressionAttributeValues, onFail: p.ReturnValuesOnConditionCheckFailure}
	}
	if u := it.Update; u != nil {
		n++
		*a = action{i: i, member: "update", kind: engine.WriteUpdate, tableName: u.TableName, key: u.Key, update: u.UpdateExpression,
			cond: u.ConditionExpression, names: u.ExpressionAttributeNames, values: u.ExpressionAttributeValues, onFail: u.ReturnValuesOnConditionCheckFailure}
	}
	if d := it.Delete; d != nil {
		n++
		*a = action{i: i, member: "delete", kind: engine.WriteDelete, tableName: d.TableName, key: d.Key,
			cond: d.ConditionExpression, names: d.ExpressionAttributeNames, values: d.ExpressionAttributeValues, onFail: d.ReturnValuesOnConditionCheckFailure}
	}
	if c := it.ConditionCheck; c != nil {
		n++
		*a = action{i: i, member: "conditionCheck", kind: engine.WriteCheck, tableName: c.TableName, key: c.Key,
			cond: c.ConditionExpression, names: c.ExpressionAttributeNames, values: c.ExpressionAttributeValues, onFail: c.ReturnValuesOnConditionCheckFailure}
	}
	switch {
	case n == 0:
		return nil, validation(MsgNoAction)
	case n > 1:
		return nil, validation(MsgSeveralActions)
	}
	return a, nil
}

// parseExpressions checks the expressions of an action without its table
// (placeholder maps, the size of the values, syntax, the resolved size of
// each expression, unused placeholders): DynamoDB reports these
// before missing members, sizes, tables and keys. The engine parses them
// again, with the table, in prepare.
func (a *action) parseExpressions() error {
	if a.cond == nil && a.update == nil {
		return nil
	}
	env := &expr.Env{Names: a.names, Values: a.values}
	if err := env.Validate(); err != nil {
		return exprError(err)
	}
	if err := engine.CheckValuesSize(env); err != nil {
		return err
	}
	if a.update != nil {
		if _, err := expr.ParseUpdate(*a.update, env); err != nil {
			return exprError(err)
		}
		if err := engine.CheckResolvedSize(env, *a.update, engine.MsgUpdateTooLarge); err != nil {
			return err
		}
	}
	if a.cond != nil {
		if _, err := expr.ParseCondition(*a.cond, env); err != nil {
			return exprError(err)
		}
		if err := engine.CheckResolvedSize(env, *a.cond, engine.MsgConditionTooLarge); err != nil {
			return err
		}
	}
	return exprError(env.CheckUnused())
}

func exprError(err error) error {
	var ee *expr.Error
	if errors.As(err, &ee) {
		return validation(ee.Message)
	}
	return err
}

// nullMembers reports the first required member left out (after tableName).
func (a *action) nullMembers() error {
	switch a.kind {
	case engine.WritePut:
		if a.item == nil {
			return nullMember(a.i, a.member, "item")
		}
	default:
		if a.key == nil {
			return nullMember(a.i, a.member, "key")
		}
	}
	switch {
	case a.kind == engine.WriteCheck && a.cond == nil:
		return nullMember(a.i, a.member, "conditionExpression")
	case a.kind == engine.WriteUpdate && a.update == nil && len(a.values) > 0:
		// DynamoDB Local accepts an Update without UpdateExpression (it
		// creates the item from its key) unless values are given.
		return nullMember(a.i, a.member, "updateExpression")
	}
	return nil
}

// payload is the size DynamoDB counts against the 4 MB limit (observed on
// DynamoDB Local): the item of a Put or the key of the others, plus the
// expressions, the names they substitute and the values.
func (a *action) payload() int {
	n := types.ItemSize(a.key)
	if a.kind == engine.WritePut {
		n = types.ItemSize(a.item)
	}
	if a.cond != nil {
		n += len(*a.cond)
	}
	if a.update != nil {
		n += len(*a.update)
	}
	for _, v := range a.names {
		n += len(v)
	}
	for _, v := range a.values {
		n += types.ValueSize(v)
	}
	return n
}

// prepare runs the engine's phase 1 for the action against its table.
func (x *Executor) prepare(a *action) (*engine.WriteOp, error) {
	e := x.Engine
	switch a.kind {
	case engine.WritePut:
		return e.PreparePut(a.t, &api.PutItemInput{TableName: a.tableName, Item: a.item, ConditionExpression: a.cond,
			ExpressionAttributeNames: a.names, ExpressionAttributeValues: a.values, ReturnValuesOnConditionCheckFailure: a.onFail})
	case engine.WriteUpdate:
		return e.PrepareUpdate(a.t, &api.UpdateItemInput{TableName: a.tableName, Key: a.key, UpdateExpression: a.update, ConditionExpression: a.cond,
			ExpressionAttributeNames: a.names, ExpressionAttributeValues: a.values, ReturnValuesOnConditionCheckFailure: a.onFail})
	default: // Delete, ConditionCheck
		op, err := e.PrepareDelete(a.t, &api.DeleteItemInput{TableName: a.tableName, Key: a.key, ConditionExpression: a.cond,
			ExpressionAttributeNames: a.names, ExpressionAttributeValues: a.values, ReturnValuesOnConditionCheckFailure: a.onFail})
		if err != nil {
			return nil, err
		}
		op.Kind = a.kind
		return op, nil
	}
}

// itemID identifies an item across the transaction (table and encoded
// primary key: numbers are canonical, so 1 and 1.0 are the same item).
func itemID(t *catalog.Table, key types.Item) (string, error) {
	p, err := keys.ItemPrefix(t.Prefix, t.KeySchema, key)
	if err != nil {
		return "", err
	}
	return t.ID + "\x00" + string(p), nil
}

// prepareWrite validates a TransactWriteItems request in DynamoDB's order
// (observed on DynamoDB Local) and prepares every action. No item is read.
// DynamoDB Local checks a ClientRequestToken bound to another request
// between the size checks and the required members: when a later check
// fails, the token record is read (checkToken) and a mismatch wins. A
// request that passes every check reads the token in its write
// transaction anyway (runWrite), so the success path costs no extra read.
func (x *Executor) prepareWrite(ctx context.Context, in *api.TransactWriteItemsInput, hash []byte, faults []MemberFault) ([]*action, error) {
	items := in.TransactItems
	switch {
	case items == nil:
		return nil, validation(MsgItemsNull)
	case len(items) == 0:
		return nil, validation(MsgItemsEmpty)
	case len(items) > MaxItems:
		return nil, validation(MsgItemsTooMany)
	}
	if in.ClientRequestToken != nil && utf8.RuneCountInString(*in.ClientRequestToken) > MaxTokenLength {
		return nil, tokenTooLong(*in.ClientRequestToken)
	}
	// One action at a time: its shape, its expressions, then the 400 KB of
	// a Put (DynamoDB Local: a syntax error of the first action wins over a
	// second action with no operation and over a null TableName in any
	// action; an oversized Put wins over the next action's expressions,
	// ExtendDB suite, tests/test_transact_validation_order.py).
	acts := make([]*action, len(items))
	for i, it := range items {
		a, err := newAction(i, it)
		if err != nil {
			return nil, err
		}
		var f MemberFault
		if i < len(faults) {
			f = faults[i]
		}
		if f.Values != nil && (a.cond != nil || a.update != nil) {
			return nil, f.Values
		}
		if err := a.parseExpressions(); err != nil {
			return nil, err
		}
		if f.Data != nil {
			return nil, f.Data
		}
		if a.kind == engine.WritePut {
			if err := types.ValidateItemSize(a.item); err != nil {
				return nil, validation(types.MsgItemTooLarge)
			}
		}
		acts[i] = a
	}
	for _, a := range acts {
		if a.tableName == nil {
			return nil, nullMember(a.i, a.member, "tableName")
		}
	}
	size := 0
	for _, a := range acts {
		size += a.payload()
	}
	if size > MaxPayload {
		return nil, validationf(MsgPayloadTooLarge, size)
	}
	if err := x.prepareActions(ctx, acts); err != nil {
		if in.ClientRequestToken != nil {
			if terr := x.checkToken(ctx, *in.ClientRequestToken, hash); terr != nil {
				return nil, terr
			}
		}
		return nil, err
	}
	return acts, nil
}

// prepareActions runs the checks that come after the token: required
// members, tables, ReturnValuesOnConditionCheckFailure, keys, the engine's
// Prepare* and duplicate items.
func (x *Executor) prepareActions(ctx context.Context, acts []*action) error {
	for _, a := range acts {
		if err := a.nullMembers(); err != nil {
			return err
		}
	}
	seen := make(map[string]bool, len(acts))
	tables := map[string]*catalog.Table{}
	for _, a := range acts {
		t, ok := tables[*a.tableName]
		if !ok {
			if strings.HasPrefix(*a.tableName, "arn:") {
				// DynamoDB Local looks a table ARN up as a name here (the
				// single-item operations accept it): not found.
				return catalog.NotFound()
			}
			var err error
			if t, err = x.Engine.TableForRequest(ctx, a.tableName); err != nil {
				return err
			}
			tables[*a.tableName] = t
		}
		a.t = t
		if v := a.onFail; v != nil && *v != api.ReturnValuesOnConditionCheckFailureAllOld && *v != api.ReturnValuesOnConditionCheckFailureNone {
			return badOnFailure(a.i, a.member, string(*v))
		}
		var kerr error
		if a.kind == engine.WritePut {
			kerr = types.ValidateItemKey(a.item, t.KeySchema)
		} else {
			kerr = types.ValidateKey(a.key, t.KeySchema)
		}
		var te *types.Error
		if errors.As(kerr, &te) && (te.Reason == types.ReasonKeyTypeMismatch || te.Reason == types.ReasonKeyTooLarge) {
			// A key attribute of the wrong type or too large is a
			// ValidationError reason: the other actions are still checked,
			// and the item takes no part in the duplicate check (DynamoDB
			// Local).
			a.reason = te.Message
			continue
		}
		op, err := x.prepare(a)
		if err != nil {
			if msg, ok := isKeyUpdateError(err); ok {
				// An update of a key attribute is a ValidationError reason,
				// after the item's own condition (DynamoDB Local).
				if op, err = keyUpdateCheck(a); err != nil {
					return err
				}
				a.reason = msg
			} else if msg, ok := indexKeyReason(err); ok && a.kind == engine.WritePut {
				// A secondary index key of the wrong type or too large in
				// a Put is a ValidationError reason (DynamoDB Local).
				a.reason = msg
				id, err := itemID(t, types.KeyOf(a.item, t.KeySchema))
				if err != nil {
					return err
				}
				if seen[id] {
					return validation(MsgDuplicateItem)
				}
				seen[id] = true
				continue
			} else {
				return err
			}
		}
		a.op = op
		id, err := itemID(t, op.Key)
		if err != nil {
			return err
		}
		if seen[id] {
			return validation(MsgDuplicateItem)
		}
		seen[id] = true
	}
	return nil
}

// checkToken answers IdempotentParameterMismatchException when the token
// is bound to another request: DynamoDB Local checks it after the
// expressions and the sizes, before the required members, the tables, the
// keys and the "multiple operations on one item" rule. runWrite checks the
// token again in the write transaction (this read is only the early
// answer).
func (x *Executor) checkToken(ctx context.Context, token string, hash []byte) error {
	key := x.TokenKey(token)
	now := x.now()
	mismatch, err := fdbx.Read(ctx, x.DB(), func(tr fdb.ReadTransaction) (bool, error) {
		v, err := fdbx.ReadMarker(tr, key)
		if err != nil || v == nil {
			return false, err
		}
		rec, err := decodeOutcome(fdbx.MarkerPayload(v))
		if err != nil || rec.Err != nil || now.Sub(rec.time()) >= TokenTTL {
			return false, nil
		}
		return string(rec.Hash) != string(hash), nil
	})
	if err != nil {
		return err
	}
	if mismatch {
		return protocol.NewIdempotentParameterMismatchException("")
	}
	return nil
}

func noneReasons(n int) []protocol.CancellationReason {
	r := make([]protocol.CancellationReason, n)
	for i := range r {
		r[i].Code = CodeNone
	}
	return r
}

// errReplay carries the answer to a request whose ClientRequestToken was
// already used by an identical request: nothing is written.
type errReplay struct{ out *outcome }

func (errReplay) Error() string { return "txn: token replay" }

// errRerun asks for a new transaction loop: after commit_unknown_result,
// the token held a record of another request.
var errRerun = errors.New("txn: rerun")

// TransactWriteItems runs a TransactWriteItems request in one FoundationDB
// transaction. hash identifies the request content for ClientRequestToken
// (RequestHash of the raw body); nil computes it from in.
func (x *Executor) TransactWriteItems(ctx context.Context, in *api.TransactWriteItemsInput, hash []byte) (*api.TransactWriteItemsOutput, error) {
	return x.TransactWriteItemsFaults(ctx, in, hash, nil, nil)
}

// TransactWriteItemsFaults is TransactWriteItems for a body whose decoding
// failed on invalid attribute values (decodeErr, a ValidationException):
// in is the rest of the decoded body and faults the errors of each entry
// (MemberFaults). Each fault is reported at its entry's turn; decodeErr
// is returned if no check reports anything before the items are read.
func (x *Executor) TransactWriteItemsFaults(ctx context.Context, in *api.TransactWriteItemsInput, hash []byte, faults []MemberFault, decodeErr error) (*api.TransactWriteItemsOutput, error) {
	var err error
	if hash == nil {
		if hash, err = HashInput(in); err != nil {
			return nil, err
		}
	}
	acts, err := x.prepareWrite(ctx, in, hash, faults)
	if err != nil {
		return nil, err
	}
	if decodeErr != nil {
		return nil, decodeErr
	}
	token := ""
	if in.ClientRequestToken != nil {
		token = *in.ClientRequestToken
	}
	origin := engine.OriginFromContext(ctx, "TransactWriteItems")
	if origin.RequestID == "" {
		origin.RequestID = protocol.NewUUID()
	}
	var out *outcome
	for rerun := 0; ; rerun++ {
		out, err = x.runWrite(ctx, acts, token, hash, origin)
		if errors.Is(err, errRerun) && rerun < 3 {
			continue
		}
		break
	}
	var rp errReplay
	kind := capacity.Write
	if errors.As(err, &rp) {
		// A ClientRequestToken replay reads the items: read units.
		out, err, kind = rp.out, nil, capacity.Read
	}
	if err != nil {
		if pe, ok := protocol.AsError(err); ok {
			return nil, pe
		}
		return nil, err
	}
	if out.Err != nil {
		return nil, out.Err.protocolError()
	}
	for _, c := range out.Consumed {
		capacity.Record(ctx, kind, c)
	}
	return x.writeOutput(in, acts, out), nil
}

// runWrite is runWriteOnce, run once more when its transaction was too
// large for FoundationDB and a mutation hook could lighten it
// (engine.LargeWriteHook: the backup journal writes the old images of an
// on-demand backup beforehand, in transactions of their own). The loop
// that failed did not commit its last attempt (transaction_too_large is
// final); the rerun is a new loop with its own marker.
func (x *Executor) runWrite(ctx context.Context, acts []*action, token string, hash []byte, origin engine.Origin) (*outcome, error) {
	out, err := x.runWriteOnce(ctx, acts, token, hash, origin)
	if !fdbx.IsCode(err, fdbx.CodeTransactionTooLarge) {
		return out, err
	}
	var targets []engine.WriteTarget
	for _, a := range acts {
		if a.op != nil && a.op.Kind != engine.WriteCheck {
			targets = append(targets, engine.WriteTarget{Table: a.t, Key: a.op.Key})
		}
	}
	next, did, perr := x.Engine.PrepareLargeWrite(ctx, targets)
	if perr != nil {
		return nil, perr
	}
	if !did {
		return out, err
	}
	return x.runWriteOnce(next, acts, token, hash, origin)
}

// runWriteOnce is one transaction loop (fdbx.RunIdempotent). The marker is
// the token record when the request has a ClientRequestToken, an anonymous
// marker of the txn directory otherwise.
func (x *Executor) runWriteOnce(ctx context.Context, acts []*action, token string, hash []byte, origin engine.Origin) (*outcome, error) {
	id := protocol.NewUUID() // this loop's records
	now := x.now()
	var key []byte
	if token != "" {
		key = x.TokenKey(token)
	} else {
		key = x.MarkerKey(id)
	}
	m := fdbx.Marker[*outcome]{
		Key:    key,
		Encode: encodeOutcome,
		Decode: func(b []byte) (*outcome, error) {
			o, err := decodeOutcome(b)
			if err != nil {
				return nil, err
			}
			if o.ID != id {
				// After commit_unknown_result: the token still holds the
				// record of another request, so ours did not commit.
				return nil, errRerun
			}
			return o, nil
		},
	}
	attempt := 0
	out, err := fdbx.RunIdempotent(ctx, x.DB(), m, func(tr fdb.Transaction) (*outcome, error) {
		attempt++
		if token != "" {
			v, err := fdbx.ReadMarker(tr, key)
			if err != nil {
				return nil, err
			}
			if v != nil {
				rec, err := decodeOutcome(fdbx.MarkerPayload(v))
				if err == nil && rec.Err == nil && now.Sub(rec.time()) < TokenTTL {
					if string(rec.Hash) != string(hash) {
						return nil, protocol.NewIdempotentParameterMismatchException("")
					}
					for _, a := range acts {
						// The request succeeded, so its keys fitted: a
						// table recreated since with another key schema.
						// DynamoDB Local then answers the key error.
						if a.op == nil && (a.reason == types.MsgKeyTypeMismatch || a.reason == types.MsgKeyTooLarge) {
							return nil, validation(a.reason)
						}
					}
					rp, err := x.replay(tr, acts)
					if err != nil {
						return nil, err
					}
					return nil, errReplay{rp}
				}
				// Expired, a committed failure or unreadable: the token is
				// free. Clear every piece of the old record, so that a
				// shorter new record does not leave stale pieces behind.
				mb, me := fdbx.MarkerRange(key)
				tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(mb), End: fdb.Key(me)})
			}
		}
		o := &outcome{ID: id, Hash: hash, T: now.UnixMilli()}
		if attempt > x.maxAttempts() {
			reasons := make([]protocol.CancellationReason, len(acts))
			for i := range reasons {
				reasons[i] = protocol.CancellationReason{Code: CodeTransactionConflict, Message: MsgTransactionOngoing}
			}
			return o.fail(canceled(reasons)), nil
		}
		consumed, err := x.execute(ctx, tr, acts, origin, now)
		if err != nil {
			pe, ok := protocol.AsError(err)
			if !ok {
				return nil, err // FoundationDB error (retried) or internal error
			}
			if attempt == 1 {
				return nil, pe
			}
			// A previous attempt may have committed later than reported
			// (commit_unknown_result): commit the failure as the request's
			// record, so that such a late commit conflicts and fails.
			return o.fail(pe), nil
		}
		o.Consumed = consumed
		return o, nil
	})
	if err != nil {
		if errors.Is(err, errRerun) {
			return nil, errRerun
		}
		return nil, err
	}
	return out, nil
}

// execute checks every action, then applies them all, in tr. A failed
// condition, a key of the wrong type or an item growing past 400 KB is a
// cancellation reason; other client errors fail the whole request.
func (x *Executor) execute(ctx context.Context, tr fdb.Transaction, acts []*action, origin engine.Origin, now time.Time) ([]capacity.Consumed, error) {
	e := x.Engine
	tx := engine.NewTx(tr, origin, now)
	checked := make([]*engine.Checked, len(acts))
	var reasons []protocol.CancellationReason
	fail := func(i int, r protocol.CancellationReason) {
		if reasons == nil {
			reasons = noneReasons(len(acts))
		}
		reasons[i] = r
	}
	for i, a := range acts {
		if a.op == nil { // key of the wrong type
			fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: a.reason})
			continue
		}
		ch, err := e.Check(ctx, tx, a.op)
		if err != nil {
			if pe, ok := protocol.AsError(err); ok && pe.Name() == "ValidationException" && pe.Message == types.MsgUpdateItemTooLarge {
				fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: pe.Message})
				continue
			}
			if msg, ok := indexKeyReason(err); ok {
				fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: msg})
				continue
			}
			return nil, err
		}
		if ch.Failed {
			r := protocol.CancellationReason{Code: CodeConditionalCheckFailed, Message: MsgConditionFailed}
			if a.kind == engine.WriteCheck {
				r.Message = MsgCheckFailed
			}
			if a.dup {
				r = protocol.CancellationReason{Code: CodeDuplicateItem, Message: MsgDuplicateItemExists}
			}
			if a.op.ReturnOldOnFailure && ch.Old.Item != nil {
				r.Item = ch.Old.Item
			}
			fail(i, r)
			continue
		}
		if a.reason != "" { // update of a key attribute
			fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: a.reason})
			continue
		}
		checked[i] = ch
	}
	if reasons != nil {
		return nil, canceled(reasons)
	}
	var out []capacity.Consumed
	pos := map[string]int{}
	for _, ch := range checked {
		res, err := e.Apply(ctx, tx, ch)
		if err != nil {
			return nil, err
		}
		c := res.Consumed
		c.Scale(capacity.TransactionMultiplier)
		j, ok := pos[c.TableName]
		if !ok {
			j = len(out)
			pos[c.TableName] = j
			out = append(out, capacity.Consumed{TableName: c.TableName})
		}
		out[j].Merge(c)
	}
	return out, nil
}

// replay answers a request whose token was already used: DynamoDB reports
// the read units of reading the items as they are now (observed on
// DynamoDB Local), and applies nothing.
func (x *Executor) replay(tr fdb.ReadTransaction, acts []*action) (*outcome, error) {
	sizes, err := readSizes(tr, acts)
	if err != nil {
		return nil, err
	}
	var out []capacity.Consumed
	pos := map[string]int{}
	for i, a := range acts {
		j, ok := pos[a.t.Name]
		if !ok {
			j = len(out)
			pos[a.t.Name] = j
			out = append(out, capacity.Consumed{TableName: a.t.Name})
		}
		out[j].AddTable(capacity.Transactional(capacity.ReadUnits(sizes[i], true)))
	}
	return &outcome{Consumed: out}, nil
}

// readSizes reads the items of the actions (in parallel per table) and
// returns their sizes (0 when absent). A key that does not fit the table's
// key schema counts as absent: a token replay can name a table deleted and
// recreated with another schema since the first request (found by
// test/differential; it used to fail with an internal error).
func readSizes(tr fdb.ReadTransaction, acts []*action) ([]int, error) {
	byTable := map[string][]int{}
	var order []string
	for i, a := range acts {
		if types.ValidateKey(types.KeyOf(a.key, a.t.KeySchema), a.t.KeySchema) != nil {
			continue
		}
		if _, ok := byTable[a.t.ID]; !ok {
			order = append(order, a.t.ID)
		}
		byTable[a.t.ID] = append(byTable[a.t.ID], i)
	}
	sizes := make([]int, len(acts))
	for _, id := range order {
		idx := byTable[id]
		t := acts[idx[0]].t
		ks := make([]types.Item, len(idx))
		for j, i := range idx {
			ks[j] = types.KeyOf(acts[i].key, t.KeySchema)
		}
		st, err := engine.ReadItems(tr, t, ks)
		if err != nil {
			return nil, err
		}
		for j, i := range idx {
			sizes[i] = st[j].Size
		}
	}
	return sizes, nil
}

// writeOutput builds the response: ConsumedCapacity per table in the
// requested mode, oldest table first, ItemCollectionMetrics for tables with local secondary
// indexes when SIZE is requested.
func (x *Executor) writeOutput(in *api.TransactWriteItemsInput, acts []*action, o *outcome) *api.TransactWriteItemsOutput {
	out := &api.TransactWriteItemsOutput{}
	created := make(map[string]time.Time, len(acts))
	for _, a := range acts {
		created[a.t.Name] = a.t.CreatedAt
	}
	cs := append([]capacity.Consumed(nil), o.Consumed...)
	oldestFirst(cs, created)
	for _, c := range cs {
		if cc := engine.ConsumedCapacity(c, in.ReturnConsumedCapacity); cc != nil {
			out.ConsumedCapacity = append(out.ConsumedCapacity, *cc)
		}
	}
	if in.ReturnItemCollectionMetrics != nil && *in.ReturnItemCollectionMetrics == api.ReturnItemCollectionMetricsSize {
		out.ItemCollectionMetrics = itemCollectionMetrics(acts)
	}
	return out
}

// itemCollectionMetrics lists, per table with local secondary indexes, the
// item collections (partition keys) written by the transaction. The size
// is not measured: the estimate is always [0, 1] GB.
func itemCollectionMetrics(acts []*action) map[string][]api.ItemCollectionMetrics {
	var out map[string][]api.ItemCollectionMetrics
	seen := map[string]bool{}
	for _, a := range acts {
		if a.kind == engine.WriteCheck || len(a.t.LSIs) == 0 || a.op == nil {
			continue
		}
		pk := a.t.KeySchema.PartitionKey
		v, ok := a.op.Key[pk]
		if !ok {
			continue
		}
		enc, err := keys.AppendKeyValue(nil, v)
		if err != nil {
			continue
		}
		id := a.t.Name + "\x00" + string(enc)
		if seen[id] {
			continue
		}
		seen[id] = true
		if out == nil {
			out = map[string][]api.ItemCollectionMetrics{}
		}
		out[a.t.Name] = append(out[a.t.Name], api.ItemCollectionMetrics{
			ItemCollectionKey:   types.Item{pk: v},
			SizeEstimateRangeGB: []api.Double{0, 1},
		})
	}
	return out
}
