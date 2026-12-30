package txn

import (
	"context"
	"errors"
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
// the projection of every Get, every table, then the Gets in order against
// their key schema (a key that does not fit it, a nested path into the key,
// an empty key), and last the duplicates.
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
		names := g.ExpressionAttributeNames
		if g.ProjectionExpression == nil {
			names = nil // ignored, as in TransactWriteItems
		}
		var err error
		if acts[i].proj, err = engine.ParseReadProjection(g.ProjectionExpression, nil, names); err != nil {
			return nil, err
		}
	}
	for i, it := range in.TransactItems {
		g := it.Get
		t, err := x.Engine.TableForRequest(ctx, g.TableName)
		if err != nil {
			return nil, err
		}
		acts[i].t = t
	}
	for i, it := range in.TransactItems {
		t := acts[i].t
		// The first fault is the only reason, except an empty key, a plain
		// ValidationException.
		err := types.TransactKeyError(it.Get.Key, t.KeySchema, false)
		var te *types.Error
		if !types.IsKeySchemaFault(err) {
			if perr := acts[i].proj.CheckKeyPaths(t); perr != nil {
				err = perr
			} else if errors.As(err, &te) && te.Reason == types.ReasonKeyEmpty {
				return nil, validation(te.ClientMessage())
			}
		}
		if err != nil {
			reasons := noneReasons(len(acts))
			reasons[i] = protocol.CancellationReason{Code: CodeValidationError, Message: clientMessage(err)}
			return nil, canceled(reasons)
		}
		acts[i].key = types.KeyOf(it.Get.Key, t.KeySchema)
	}
	seen := make(map[string]bool, len(acts))
	for _, a := range acts {
		id, err := itemID(a.t, a.key)
		if err != nil {
			return nil, err
		}
		if seen[id] {
			return nil, validation(MsgDuplicateItem)
		}
		seen[id] = true
	}
	return acts, nil
}

// TransactGetItems reads up to 100 items of one or more tables in one
// FoundationDB read transaction: every item is read at the same version.
// An item of which the projection keeps nothing is left out, as an absent one
// (ExtendDB suite, tests/test_transaction_operations.py).
func (x *Executor) TransactGetItems(ctx context.Context, in *api.TransactGetItemsInput) (*api.TransactGetItemsOutput, error) {
	out, err := x.ReadPartiQL(ctx, in)
	if err != nil {
		return nil, err
	}
	for i, r := range out.Responses {
		if len(r.Item) == 0 {
			out.Responses[i].Item = nil
		}
	}
	return out, nil
}

// ReadPartiQL is TransactGetItems for the SELECT members of an
// ExecuteTransaction: an item of which the projection keeps nothing is an
// empty Item.
func (x *Executor) ReadPartiQL(ctx context.Context, in *api.TransactGetItemsInput) (*api.TransactGetItemsOutput, error) {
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
		if cc := engine.TransactionCapacity(c, in.ReturnConsumedCapacity, capacity.Read); cc != nil {
			resp.ConsumedCapacity = append(resp.ConsumedCapacity, *cc)
		}
	}
	return resp, nil
}
