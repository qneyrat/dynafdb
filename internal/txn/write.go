package txn

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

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
	// condTree and updateTree are the parsed cond and update.
	condTree   expr.Condition
	updateTree *expr.Update
	// fault is the message of a ValidationError cancellation reason found
	// by the key pass (checkKeys): it is the only reason of the answer. It waits for the write transaction, where the
	// ClientRequestToken of a request that succeeded comes first (try).
	fault string
	// badKey is set when fault is about the primary key.
	badKey bool
	// reason is a ValidationError reason of a PartiQL member known before
	// any read; op, when set, then only checks the member's condition.
	reason string
	// dup makes a failed condition a DuplicateItem reason (a PartiQL
	// INSERT of ExecuteTransaction, partiql.go).
	dup bool
	// partiql is true for a member of ExecuteTransaction: a failed EXISTS
	// has the message of a write, without ConditionCheck's period.
	partiql bool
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
// (placeholder maps, the size of the values, the syntax and the resolved
// size of the ConditionExpression then of the UpdateExpression, unused
// placeholders): DynamoDB reports these
// before missing members, sizes, tables and keys. The engine parses them
// again, with the table, in prepare.
func (a *action) parseExpressions() error {
	if a.cond == nil && a.update == nil {
		return nil
	}
	env := &expr.Env{Names: a.names, Values: a.values, ReportSize: true}
	if err := env.Validate(); err != nil {
		return exprError(err)
	}
	if err := engine.CheckValuesSize(env); err != nil {
		return err
	}
	var err error
	if a.cond != nil {
		if a.condTree, err = expr.ParseCondition(*a.cond, env); err != nil {
			return exprError(err)
		}
		if err := engine.CheckResolvedSize(env, *a.cond, engine.MsgConditionTooLarge); err != nil {
			return err
		}
	}
	if a.update != nil {
		if a.updateTree, err = expr.ParseUpdate(*a.update, env); err != nil {
			return exprError(err)
		}
		if err := engine.CheckResolvedSize(env, *a.update, engine.MsgUpdateTooLarge); err != nil {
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
// The placeholders of an action without an expression are ignored (ExtendDB
// suite, tests/test_transact_expression_validation.py).
func (x *Executor) prepare(a *action) (*engine.WriteOp, error) {
	e := x.Engine
	if a.cond == nil && a.update == nil {
		a.names, a.values = nil, nil
	}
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
	if err := checkRequestMembers(in); err != nil {
		return nil, err
	}
	if err := checkWriteNames(items); err != nil {
		return nil, err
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
		if err := a.checkEarlyFaults(f); err != nil {
			return nil, err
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
	if err := x.prepareActions(ctx, acts); err != nil {
		var large errPayload
		if errors.As(err, &large) {
			return nil, validationf(MsgPayloadTooLarge, int(large))
		}
		if in.ClientRequestToken != nil {
			if terr := x.checkToken(ctx, *in.ClientRequestToken, writeIdentity(hash, in, acts)); terr != nil {
				return nil, terr
			}
		}
		return nil, err
	}
	return acts, nil
}

// errPayload is the size of a request past MaxPayload: it is reported
// whatever the ClientRequestToken.
type errPayload int

func (errPayload) Error() string { return "txn: payload too large" }

// checkEarlyFaults reports the invalid values that come before the
// expressions of an action (ExtendDB suite,
// tests/test_transact_write_phase_order.py,
// test_attribute_name_limit_on_update.py): names that are too long, in the
// values, in the names, in the Item; an Item nested too deep; then the other
// values. The placeholders of an action without an expression are not read.
func (a *action) checkEarlyFaults(f MemberFault) error {
	hasExpr := a.cond != nil || a.update != nil
	if hasExpr {
		if f.Values != nil && strings.Contains(f.Values.Error(), types.MsgNameTooLarge) {
			return f.Values
		}
		if err := (&expr.Env{Names: a.names}).ValidateNameValues(); err != nil {
			return exprError(err)
		}
	}
	if pe, ok := protocol.AsError(f.Data); ok && a.kind == engine.WritePut &&
		(pe.Message == types.MsgNesting || pe.Message == types.MsgNameTooLarge) {
		return f.Data
	}
	if hasExpr {
		return f.Values
	}
	return nil
}

// onlyUnread reports that the invalid values of a request, one at least, are
// all in the ExpressionAttributeValues of actions without an expression. It
// is false when faults misses an error of the body (that of a member the body
// repeats), or when an action with an expression has a value that was not
// read.
func onlyUnread(acts []*action, faults []MemberFault, decodeErr error) bool {
	if len(faults) != len(acts) {
		return false
	}
	found := 0
	for i, a := range acts {
		f := faults[i]
		if f.Data != nil {
			return false
		}
		if a.cond == nil && a.update == nil {
			if f.Values != nil {
				found++
			}
			continue
		}
		if f.Values != nil {
			return false
		}
		for _, v := range a.values {
			if v.Kind == types.KindInvalid {
				return false
			}
		}
	}
	return found > 0 && found == protocol.InvalidCount(decodeErr)
}

// prepareActions runs the checks that follow the expressions, each on every
// action before the next (ExtendDB suite,
// tests/test_transact_validation_order.py): required members,
// ReturnValuesOnConditionCheckFailure, tables, the 4 MB total, the key pass
// (checkKeys), then the engine's Prepare* and duplicate items.
func (x *Executor) prepareActions(ctx context.Context, acts []*action) error {
	for _, a := range acts {
		if err := a.nullMembers(); err != nil {
			return err
		}
	}
	for _, a := range acts {
		if v := a.onFail; v != nil && *v != api.ReturnValuesOnConditionCheckFailureAllOld && *v != api.ReturnValuesOnConditionCheckFailureNone {
			return badOnFailure(a.i, a.member, string(*v))
		}
	}
	tables := map[string]*catalog.Table{}
	size := 0
	for _, a := range acts {
		t, ok := tables[*a.tableName]
		if !ok {
			var err error
			if t, err = x.Engine.TableForRequest(ctx, a.tableName); err != nil {
				return err
			}
			tables[*a.tableName] = t
		}
		a.t = t
		size += a.payload()
	}
	if size > MaxPayload {
		return errPayload(size)
	}
	if faulty, err := x.checkKeys(acts); faulty || err != nil {
		return err
	}
	seen := make(map[string]bool, len(acts))
	for _, a := range acts {
		if a.op == nil { // a Put is prepared by the key pass
			var err error
			if a.op, err = x.prepare(a); err != nil {
				return err
			}
		}
		id, err := itemID(a.t, a.op.Key)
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

// checkKeys is the key pass: the actions in order, up to the first fault,
// which is an error or the fault of its action (faulty). The index keys of
// a Put come with those of its action; an empty one waits for prepare: a
// wrong type in any action wins over it.
func (x *Executor) checkKeys(acts []*action) (faulty bool, _ error) {
	for _, a := range acts {
		reason, err := x.Engine.TransactKeyFault(a.t, a.kind, a.key, a.condTree, a.updateTree)
		if err == nil && a.kind == engine.WritePut {
			a.op, err = x.prepare(a)
			if _, reason = indexKeyReason(err); !reason {
				err = nil
			}
		}
		if err == nil {
			continue
		}
		pe, ok := protocol.AsError(err)
		if !ok || !reason {
			return false, err
		}
		a.fault = pe.Message
		a.badKey = types.TransactKeyError(a.key, a.t.KeySchema, a.kind == engine.WritePut) != nil
		return true, nil
	}
	return false, nil
}

// checkToken answers IdempotentParameterMismatchException when the token
// is bound to another request: DynamoDB Local checks it after the
// expressions and the sizes, before the required members, the tables, the
// keys and the "multiple operations on one item" rule. runWrite checks the
// token again in the write transaction (this read is only the early
// answer).
func (x *Executor) checkToken(ctx context.Context, token string, req identity) error {
	key := x.TokenKey(token)
	now := x.now()
	other, err := fdbx.Read(ctx, x.DB(), func(tr fdb.ReadTransaction) (bool, error) {
		v, err := fdbx.ReadMarker(tr, key)
		if err != nil || v == nil {
			return false, err
		}
		rec, err := decodeOutcome(fdbx.MarkerPayload(v))
		if err != nil || rec.Err != nil || now.Sub(rec.time()) >= TokenTTL {
			return false, nil
		}
		return !req.matches(rec), nil
	})
	if err != nil {
		return err
	}
	if other {
		return mismatch()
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
	if decodeErr != nil && !onlyUnread(acts, faults, decodeErr) {
		return nil, decodeErr
	}
	token, req := "", identity{raw: hash}
	if in.ClientRequestToken != nil {
		token, req = *in.ClientRequestToken, writeIdentity(hash, in, acts)
	}
	origin := engine.OriginFromContext(ctx, "TransactWriteItems")
	if origin.RequestID == "" {
		origin.RequestID = protocol.NewUUID()
	}
	var out *outcome
	for rerun := 0; ; rerun++ {
		out, err = x.runWrite(ctx, acts, token, req, origin)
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
	res := x.writeOutput(in, acts, out, kind)
	if rp.out != nil {
		// A replay lists the collections of the first answer, without the
		// tables created since, and leaves the empty map out (ExtendDB suite,
		// tests/test_transact_token_return_fields.py).
		for _, a := range acts {
			if a.t.CreatedAt.After(rp.out.time()) {
				delete(res.ItemCollectionMetrics, a.t.Name)
			}
		}
		if len(res.ItemCollectionMetrics) == 0 {
			res.ItemCollectionMetrics = nil
		}
	}
	return res, nil
}

// runWrite is runWriteOnce, run once more when its transaction was too
// large for FoundationDB and a mutation hook could lighten it
// (engine.LargeWriteHook: the backup journal writes the old images of an
// on-demand backup beforehand, in transactions of their own). Only a loop
// known to have applied nothing, and whose attempts can no longer commit,
// is run again (errTooLarge): its first attempt's commit was refused as
// too large (transaction_too_large is final), or a later attempt past
// fdbx.TxSizeLimit committed the failure record alone. The rerun is a new
// loop with its own marker. A transaction still too large answers
// ValidationException MsgPayloadTooLarge with its approximate size.
func (x *Executor) runWrite(ctx context.Context, acts []*action, token string, req identity, origin engine.Origin) (*outcome, error) {
	out, err := x.runWriteOnce(ctx, acts, token, req, origin)
	var tl errTooLarge
	if !errors.As(err, &tl) {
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
	if did {
		out, err = x.runWriteOnce(next, acts, token, req, origin)
		if !errors.As(err, &tl) {
			return out, err
		}
	}
	// What the request writes beyond its payload makes the difference:
	// stream records with old and new images, the journal records of a
	// backup in progress, the whole items small Updates rewrite.
	return nil, validationf(MsgPayloadTooLarge, tl.size)
}

// errTooLarge ends a loop whose transaction is too large for FoundationDB
// (past fdbx.TxSizeLimit) and that applied nothing: no attempt committed
// the request's writes, and none still can. size is the transaction's
// approximate size (the payload when it could not be read).
type errTooLarge struct{ size int64 }

func (e errTooLarge) Error() string {
	return fmt.Sprintf("txn: transaction too large (%d bytes)", e.size)
}

// runWriteOnce is one transaction loop (fdbx.RunIdempotent). The marker is
// the token record when the request has a ClientRequestToken, an anonymous
// marker of the txn directory otherwise.
func (x *Executor) runWriteOnce(ctx context.Context, acts []*action, token string, req identity, origin engine.Origin) (*outcome, error) {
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
	w := &writeLoop{x: x, acts: acts, token: token, req: req, id: id, key: key, origin: origin, now: now}
	out, err := fdbx.RunIdempotent(ctx, x.DB(), m, func(tr fdb.Transaction) (*outcome, error) {
		w.attempt++
		w.size = 0
		w.tooLarge = false
		return w.run(ctx, tr)
	})
	if err != nil {
		var c errCommitted
		_, client := protocol.AsError(err)
		switch {
		case client:
			return nil, err
		case errors.Is(err, errRerun):
			return nil, errRerun
		case errors.As(err, &c):
			return c.out, nil
		case w.attempt == 1 && fdbx.IsCode(err, fdbx.CodeTransactionTooLarge):
			// The first attempt's commit was refused as too large: no
			// attempt committed, none will. A later attempt records the
			// failure instead when its approximate size is past the limit
			// (try); its transaction_too_large stays an error otherwise:
			// an earlier attempt may still commit after
			// commit_unknown_result.
			size := w.size
			if size == 0 {
				for _, a := range acts {
					size += int64(a.payload())
				}
			}
			return nil, errTooLarge{size}
		}
		return nil, err
	}
	if w.tooLarge && out.Err != nil {
		// The size failure was committed as the request's record (try):
		// earlier attempts can no longer commit.
		return nil, errTooLarge{w.size}
	}
	return out, nil
}

// writeLoop is the state of one runWriteOnce loop.
type writeLoop struct {
	x      *Executor
	acts   []*action
	token  string
	req    identity
	id     string // the loop's records
	key    []byte // the marker
	origin engine.Origin
	now    time.Time

	attempt  int   // calls of run
	size     int64 // approximate size of the attempt's transaction, once every action is applied
	tooLarge bool  // the attempt records the failure of a transaction past fdbx.TxSizeLimit
}

// errCommitted ends an attempt that found, after a reset, the record of an
// earlier attempt of the same loop: that attempt committed, and its record
// is the answer.
type errCommitted struct{ out *outcome }

func (errCommitted) Error() string { return "txn: committed by an earlier attempt" }

// run is one attempt in tr.
func (w *writeLoop) run(ctx context.Context, tr fdb.Transaction) (*outcome, error) {
	o, pe, err := w.try(ctx, tr, nil)
	if pe == nil {
		return o, err
	}
	// The failure came after some actions were applied (a mutation hook's
	// client error, or a transaction past the size limit): committing the
	// failure record in this transaction would commit those writes too.
	// Start the attempt over at a new read version and record only the
	// failure. The marker is read again first: an earlier attempt may have
	// committed since this one read it.
	if err := fdbx.Reset(tr); err != nil {
		return nil, err
	}
	v, err := fdbx.ReadMarker(tr, w.key)
	if err != nil {
		return nil, err
	}
	if v != nil {
		if rec, err := decodeOutcome(fdbx.MarkerPayload(v)); err == nil && rec.ID == w.id {
			return nil, errCommitted{rec}
		}
	}
	o, _, err = w.try(ctx, tr, pe)
	return o, err
}

// try runs the attempt: the token record, then the actions (execute),
// unless failed is set (after a reset): then the token record, then
// failed as the request's record. reset is a failure decided after some
// actions were applied in tr, by an attempt after the first (an error of
// a mutation hook, or a transaction already past fdbx.TxSizeLimit); run
// records it in a reset transaction.
func (w *writeLoop) try(ctx context.Context, tr fdb.Transaction, failed *protocol.Error) (_ *outcome, reset *protocol.Error, _ error) {
	x, acts, key, now := w.x, w.acts, w.key, w.now
	if w.token != "" {
		v, err := fdbx.ReadMarker(tr, key)
		if err != nil {
			return nil, nil, err
		}
		if v != nil {
			rec, err := decodeOutcome(fdbx.MarkerPayload(v))
			if err == nil && rec.Err == nil && now.Sub(rec.time()) < TokenTTL {
				if !w.req.matches(rec) {
					return nil, nil, mismatch()
				}
				for _, a := range acts {
					// The request succeeded, so its keys fitted: a
					// table recreated since with another key schema.
					// DynamoDB Local then answers the key error.
					if a.badKey {
						return nil, nil, validation(a.fault)
					}
				}
				rp, err := x.replay(tr, acts)
				if err != nil {
					return nil, nil, err
				}
				rp.T = rec.T
				return nil, nil, errReplay{rp}
			}
			// Expired, a committed failure or unreadable: the token is
			// free. Clear every piece of the old record, so that a
			// shorter new record does not leave stale pieces behind.
			mb, me := fdbx.MarkerRange(key)
			tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(mb), End: fdb.Key(me)})
		}
	}
	o := &outcome{ID: w.id, Hash: w.req.raw, Meaning: w.req.meaning, T: now.UnixMilli()}
	if failed != nil {
		return o.fail(failed), nil, nil
	}
	if w.attempt > x.maxAttempts() {
		reasons := make([]protocol.CancellationReason, len(acts))
		for i := range reasons {
			reasons[i] = protocol.CancellationReason{Code: CodeTransactionConflict, Message: MsgTransactionOngoing}
		}
		return o.fail(canceled(reasons)), nil, nil
	}
	consumed, applied, err := x.execute(ctx, tr, acts, w.origin, now)
	if err != nil {
		pe, ok := protocol.AsError(err)
		if !ok {
			return nil, nil, err // FoundationDB error (retried) or internal error
		}
		if w.attempt == 1 {
			return nil, nil, pe
		}
		if applied {
			return nil, pe, nil
		}
		// A previous attempt may have committed later than reported
		// (commit_unknown_result): commit the failure as the request's
		// record, so that such a late commit conflicts and fails.
		return o.fail(pe), nil, nil
	}
	if n, err := tr.GetApproximateSize().Get(); err == nil {
		w.size = n
	}
	if w.attempt > 1 && w.size > fdbx.TxSizeLimit {
		// Its commit would fail with transaction_too_large, which
		// runWriteOnce cannot take as final after a first attempt (that
		// one may still commit after commit_unknown_result): record the
		// failure instead, in a reset transaction; runWrite then sees
		// errTooLarge.
		w.tooLarge = true
		pe, _ := protocol.AsError(validationf(MsgPayloadTooLarge, w.size))
		return nil, pe, nil
	}
	o.Consumed = consumed
	return o, nil, nil
}

// execute checks every action, then applies them all, in tr. The fault of
// the key pass is the only reason of its answer. Then a failed condition and
// an update that cannot apply to its item are the reasons of their actions;
// an empty index key fails the whole request, whatever the other actions.
// applied reports that an error came after the first engine.Apply: tr
// then holds writes of the request.
func (x *Executor) execute(ctx context.Context, tr fdb.Transaction, acts []*action, origin engine.Origin, now time.Time) (_ []capacity.Consumed, applied bool, _ error) {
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
		if a.fault != "" {
			fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: a.fault})
			return nil, false, canceled(reasons)
		}
	}
	for i, a := range acts {
		if a.op == nil { // a PartiQL member
			fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: a.reason})
			continue
		}
		ch, err := e.Check(ctx, tx, a.op)
		if err != nil {
			if pe, ok := protocol.AsError(err); ok && pe.Name() == "ValidationException" && !strings.HasPrefix(pe.Message, msgEmptyKeyPrefix) {
				fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: pe.Message})
				continue
			}
			return nil, false, err
		}
		if ch.Failed {
			r := protocol.CancellationReason{Code: CodeConditionalCheckFailed, Message: MsgConditionFailed}
			if a.kind == engine.WriteCheck && !a.partiql {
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
		if a.reason != "" { // a PartiQL member that updates a key attribute
			fail(i, protocol.CancellationReason{Code: CodeValidationError, Message: a.reason})
			continue
		}
		checked[i] = ch
	}
	if reasons != nil {
		return nil, false, canceled(reasons)
	}
	var out []capacity.Consumed
	pos := map[string]int{}
	for _, ch := range checked {
		res, err := e.Apply(ctx, tx, ch)
		if err != nil {
			return nil, true, err
		}
		c := res.Consumed
		c.ScaleTable(capacity.TransactionMultiplier)
		j, ok := pos[c.TableName]
		if !ok {
			j = len(out)
			pos[c.TableName] = j
			out = append(out, capacity.Consumed{TableName: c.TableName})
		}
		out[j].Merge(c)
	}
	return out, false, nil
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
func (x *Executor) writeOutput(in *api.TransactWriteItemsInput, acts []*action, o *outcome, kind capacity.Kind) *api.TransactWriteItemsOutput {
	out := &api.TransactWriteItemsOutput{}
	created := make(map[string]time.Time, len(acts))
	for _, a := range acts {
		created[a.t.Name] = a.t.CreatedAt
	}
	cs := append([]capacity.Consumed(nil), o.Consumed...)
	oldestFirst(cs, created)
	for _, c := range cs {
		if cc := engine.TransactionCapacity(c, in.ReturnConsumedCapacity, kind); cc != nil {
			out.ConsumedCapacity = append(out.ConsumedCapacity, *cc)
		}
	}
	if c := engine.NewCollections(in.ReturnItemCollectionMetrics); c != nil {
		for _, a := range acts {
			if a.kind != engine.WriteCheck && a.op != nil {
				c.Add(a.t, a.op.Key)
			}
		}
		out.ItemCollectionMetrics = c.Tables
	}
	return out
}
