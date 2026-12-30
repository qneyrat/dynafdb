package txn

import (
	"context"
	"errors"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Codes and messages of PartiQL transaction members (DynamoDB Local).
const (
	CodeDuplicateItem      = "DuplicateItem"
	MsgDuplicateItemExists = "Duplicate primary key exists in table"
)

// Prepared is one write member of a PartiQL ExecuteTransaction, prepared by
// package partiql/exec: the engine operation, or a ValidationError reason
// known before any read.
type Prepared struct {
	Op *engine.WriteOp
	// Duplicate makes a failed condition a DuplicateItem reason (INSERT).
	Duplicate bool
	// Reason is a ValidationError cancellation reason; Op, when set, then
	// only checks the member's condition.
	Reason string
	// Table is the member's table when Op is nil (a token replay reads it).
	Table *catalog.Table
	// Where is the condition a ClientRequestToken compares, nested as the
	// statement writes it, when it is not Op.Cond (nil).
	Where expr.Condition
	// Written returns, for a condition compared with TRUE or FALSE in the
	// statement, the condition and the comparisons as written ("" for the
	// others): the service compares them, although Op.Cond has the condition
	// or its negation alone.
	Written func(expr.Condition) (inner expr.Condition, comparisons string)
}

// statementIdentity is the identity of the write members of an
// ExecuteTransaction. It compares with a TransactWriteItems request that has
// the same members: an INSERT is a Put, an EXISTS a ConditionCheck.
func statementIdentity(raw []byte, ps []Prepared, mode *api.ReturnConsumedCapacity) identity {
	var m meaning
	m.left = true
	m.returns(mode, nil)
	for _, p := range ps {
		if p.Op == nil {
			return identity{raw: raw}
		}
		key := p.Op.Key
		if p.Op.Kind == engine.WritePut {
			key = p.Op.Item
		}
		where := p.Where
		if where == nil {
			where = p.Op.Cond
		}
		m.written = p.Written
		m.member(p.Op.Kind, p.Op.Table.Name, key, where, p.Op.Update, p.Op.ReturnOldOnFailure && p.Op.Kind != engine.WriteCheck)
	}
	return identity{raw: raw, meaning: m.sum()}
}

// RunPrepared runs the write members of an ExecuteTransaction in one
// FoundationDB transaction, with the token, marker and cancellation logic
// of TransactWriteItems. hash is that of the request as written (the
// statements and parameters) and mode its ReturnConsumedCapacity: token
// binds them. It returns the consumed capacity per table, doubled per item,
// in the order tables are first written, and its kind: read units for the
// replay of a token.
func (x *Executor) RunPrepared(ctx context.Context, ps []Prepared, token string, hash []byte, mode *api.ReturnConsumedCapacity) (_ []capacity.Consumed, kind capacity.Kind, _ error) {
	acts := make([]*action, len(ps))
	seen := map[string]bool{}
	for i, p := range ps {
		a := &action{i: i, op: p.Op, reason: p.Reason, dup: p.Duplicate, t: p.Table, partiql: true}
		if p.Op != nil {
			a.kind, a.t, a.key = p.Op.Kind, p.Op.Table, p.Op.Key
			id, err := itemID(a.t, p.Op.Key)
			if err != nil {
				return nil, 0, err
			}
			if seen[id] {
				return nil, 0, validation(MsgDuplicateItem)
			}
			seen[id] = true
		}
		acts[i] = a
	}
	req := identity{raw: hash}
	if token != "" {
		req = statementIdentity(hash, ps, mode)
		if err := x.checkToken(ctx, token, req); err != nil {
			return nil, 0, err
		}
	}
	origin := engine.OriginFromContext(ctx, "ExecuteTransaction")
	if origin.RequestID == "" {
		origin.RequestID = protocol.NewUUID()
	}
	var out *outcome
	var err error
	for rerun := 0; ; rerun++ {
		out, err = x.runWrite(ctx, acts, token, req, origin)
		if errors.Is(err, errRerun) && rerun < 3 {
			continue
		}
		break
	}
	var rp errReplay
	kind = capacity.Write
	if errors.As(err, &rp) {
		out, err, kind = rp.out, nil, capacity.Read
	}
	if err != nil {
		if pe, ok := protocol.AsError(err); ok {
			return nil, 0, pe
		}
		return nil, 0, err
	}
	if out.Err != nil {
		return nil, 0, out.Err.protocolError()
	}
	for _, c := range out.Consumed {
		capacity.Record(ctx, kind, c)
	}
	return out.Consumed, kind, nil
}
