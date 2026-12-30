package txn

import (
	"context"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// responseOverhead is what DynamoDB Local adds per Get to the response
// size it checks against 4 MB (a missing item counts this alone).
const responseOverhead = 4

type getAction struct {
	t    *catalog.Table
	key  types.Item
	proj *engine.Projector
}

// prepareGet validates a TransactGetItems request: the list, the members and
// the projection of every Get, then each Get in turn against its table
// (nested key paths, key, duplicates).
func (x *Executor) prepareGet(ctx context.Context, in *api.TransactGetItemsInput) ([]getAction, error) {
	switch {
	case len(in.TransactItems) == 0:
		return nil, validation(MsgItemsNull)
	case len(in.TransactItems) > MaxItems:
		return nil, validation(MsgItemsTooMany)
	}
	if err := checkGetNames(in.TransactItems); err != nil {
		return nil, err
	}
	acts := make([]getAction, len(in.TransactItems))
	seen := make(map[string]bool, len(acts))
	for i, it := range in.TransactItems {
		g := it.Get
		switch {
		case g == nil:
			return nil, validation(MsgItemsNull)
		case g.TableName == nil:
			return nil, validation(MsgGetTableNameNull)
		case g.Key == nil:
			return nil, validation(MsgGetKeyNull)
		}
		var err error
		if acts[i].proj, err = engine.ParseReadProjection(g.ProjectionExpression, nil, g.ExpressionAttributeNames); err != nil {
			return nil, err
		}
	}
	for i, it := range in.TransactItems {
		g := it.Get
		t, err := x.Engine.TableForRequest(ctx, g.TableName)
		if err != nil {
			return nil, err
		}
		if err := acts[i].proj.CheckKeyPaths(t); err != nil {
			return nil, err
		}
		if err := types.ValidateKey(g.Key, t.KeySchema); err != nil {
			// DynamoDB Local answers TransactionCanceledException with the
			// key message and no reasons; we keep its type with a
			// well-formed list. A key value of a non-key type, an empty
			// string or binary, or an oversized value is a plain
			// ValidationException there (found by test/differential).
			reasons := noneReasons(len(acts))
			msg := err.Error()
			if te, ok := err.(*types.Error); ok {
				msg = te.ClientMessage()
				if te.Reason == types.ReasonKeyInvalidType || te.Reason == types.ReasonKeyTooLarge || te.Reason == types.ReasonKeyEmpty {
					return nil, validation(msg)
				}
			}
			reasons[i] = protocol.CancellationReason{Code: CodeValidationError, Message: msg}
			return nil, canceled(reasons)
		}
		key := types.KeyOf(g.Key, t.KeySchema)
		id, err := itemID(t, key)
		if err != nil {
			return nil, err
		}
		if seen[id] {
			return nil, validation(MsgDuplicateItem)
		}
		seen[id] = true
		acts[i].t, acts[i].key = t, key
	}
	return acts, nil
}

// TransactGetItems reads up to 100 items of one or more tables in one
// FoundationDB read transaction: every item is read at the same version.
func (x *Executor) TransactGetItems(ctx context.Context, in *api.TransactGetItemsInput) (*api.TransactGetItemsOutput, error) {
	acts, err := x.prepareGet(ctx, in)
	if err != nil {
		return nil, err
	}
	stored, err := fdbx.Read(ctx, x.DB(), func(tr fdb.ReadTransaction) ([]engine.Stored, error) {
		byTable := map[string][]int{}
		var order []string
		for i, a := range acts {
			if _, ok := byTable[a.t.Name]; !ok {
				order = append(order, a.t.Name)
			}
			byTable[a.t.Name] = append(byTable[a.t.Name], i)
		}
		out := make([]engine.Stored, len(acts))
		snap := tr.Snapshot()
		for _, name := range order {
			idx := byTable[name]
			cur, err := x.Engine.Catalog.Table(tr, name)
			if err != nil {
				return nil, err
			}
			if cur.ID != acts[idx[0]].t.ID {
				return nil, catalog.NotFound()
			}
			ks := make([]types.Item, len(idx))
			for j, i := range idx {
				ks[j] = acts[i].key
			}
			st, err := engine.ReadItems(snap, cur, ks)
			if err != nil {
				return nil, err
			}
			for j, i := range idx {
				out[i] = st[j]
			}
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	resp := &api.TransactGetItemsOutput{Responses: make([]api.ItemResponse, len(acts))}
	var consumed []capacity.Consumed
	pos := map[string]int{}
	size := 0
	for i, a := range acts {
		s := stored[i]
		size += responseOverhead
		if s.Item != nil {
			it := a.proj.Apply(s.Item)
			if it == nil {
				it = types.Item{}
			}
			resp.Responses[i].Item = it
			size += types.ItemSize(it)
		}
		j, ok := pos[a.t.Name]
		if !ok {
			j = len(consumed)
			pos[a.t.Name] = j
			consumed = append(consumed, capacity.Consumed{TableName: a.t.Name})
		}
		consumed[j].AddTable(capacity.Transactional(capacity.ReadUnits(s.Size, true)))
	}
	if size > MaxPayload {
		return nil, validationf(MsgResponseTooLarge, size)
	}
	created := make(map[string]time.Time, len(consumed))
	for _, a := range acts {
		created[a.t.Name] = a.t.CreatedAt
	}
	oldestFirst(consumed, created)
	for _, c := range consumed {
		capacity.Record(ctx, capacity.Read, c)
		if cc := engine.ConsumedCapacity(c, in.ReturnConsumedCapacity); cc != nil {
			resp.ConsumedCapacity = append(resp.ConsumedCapacity, *cc)
		}
	}
	return resp, nil
}
