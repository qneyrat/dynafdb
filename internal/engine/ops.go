package engine

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// OriginFromContext builds the Origin of an API request served by package
// protocol (request ID and principal).
func OriginFromContext(ctx context.Context, op string) Origin {
	o := Origin{Op: op}
	if r, ok := protocol.RequestFromContext(ctx); ok {
		o.RequestID = r.RequestID
		o.Principal = r.Principal
	}
	return o
}

// TableForRequest checks TableName (a table name or a table ARN,
// catalog.ResolveTableName) and returns the active table (or the
// ValidationException / ResourceNotFoundException the service sends). It
// reads the catalog through its cache in a short read transaction. The
// single-table operations check the rest of the request between the two
// (request.go).
func (e *Engine) TableForRequest(ctx context.Context, name *string) (*catalog.Table, error) {
	n, err := requestTableName(name)
	if err != nil {
		return nil, err
	}
	return e.Catalog.Get(ctx, n)
}

// ConsumedCapacity converts accumulated units to the response member for
// the requested mode (nil for NONE or absent; an unknown one is refused
// before, checkReturnConsumedCapacity).
func ConsumedCapacity(c capacity.Consumed, mode *api.ReturnConsumedCapacity) *api.ConsumedCapacity {
	if mode == nil {
		return nil
	}
	m, ok := capacity.ParseMode(string(*mode))
	if !ok {
		return nil
	}
	r := c.Report(m)
	if r == nil {
		return nil
	}
	out := &api.ConsumedCapacity{TableName: api.Ptr(r.TableName), CapacityUnits: api.Ptr(api.Double(r.CapacityUnits))}
	if r.Table != nil {
		out.Table = &api.Capacity{CapacityUnits: api.Ptr(api.Double(r.Table.CapacityUnits))}
	}
	conv := func(m map[string]capacity.Units) map[string]api.Capacity {
		if len(m) == 0 {
			return nil
		}
		o := make(map[string]api.Capacity, len(m))
		for k, v := range m {
			o[k] = api.Capacity{CapacityUnits: api.Ptr(api.Double(v.CapacityUnits))}
		}
		return o
	}
	out.GlobalSecondaryIndexes = conv(r.GlobalSecondaryIndexes)
	out.LocalSecondaryIndexes = conv(r.LocalSecondaryIndexes)
	return out
}

// TransactionCapacity is ConsumedCapacity for a transaction, whose answers
// also name the units: read units for a transaction of reads and for the
// replay of a ClientRequestToken, write units otherwise (ExtendDB suite).
func TransactionCapacity(c capacity.Consumed, mode *api.ReturnConsumedCapacity, kind capacity.Kind) *api.ConsumedCapacity {
	out := ConsumedCapacity(c, mode)
	if out == nil {
		return nil
	}
	name := func(u *api.Capacity) {
		if kind == capacity.Read {
			u.ReadCapacityUnits = u.CapacityUnits
		} else {
			u.WriteCapacityUnits = u.CapacityUnits
		}
	}
	total := api.Capacity{CapacityUnits: out.CapacityUnits}
	name(&total)
	out.ReadCapacityUnits, out.WriteCapacityUnits = total.ReadCapacityUnits, total.WriteCapacityUnits
	if out.Table != nil {
		name(out.Table)
	}
	for _, m := range []map[string]api.Capacity{out.GlobalSecondaryIndexes, out.LocalSecondaryIndexes} {
		for k, u := range m {
			name(&u)
			m[k] = u
		}
	}
	return out
}

func checkOnFailure(v *api.ReturnValuesOnConditionCheckFailure) (bool, error) {
	if err := checkEnum("returnValuesOnConditionCheckFailure", v, "ALL_OLD", "NONE"); err != nil {
		return false, err
	}
	return v != nil && *v == api.ReturnValuesOnConditionCheckFailureAllOld, nil
}

// checkReturnValues validates ReturnValues: a value outside the enum, whose
// message names neither the member nor the value and lists UPDATE_NEW (sic),
// then, but for UpdateItem, a value other than ALL_OLD and NONE.
func checkReturnValues(v *api.ReturnValue, isUpdate bool) (api.ReturnValue, error) {
	if v == nil {
		return api.ReturnValueNone, nil
	}
	switch *v {
	case api.ReturnValueNone, api.ReturnValueAllOld:
		return *v, nil
	case api.ReturnValueUpdatedOld, api.ReturnValueAllNew, api.ReturnValueUpdatedNew:
		if isUpdate {
			return *v, nil
		}
		return "", validation(MsgReturnValuesPut)
	}
	return "", validation(MsgReturnValuesEnum)
}

func newEnv(names map[string]string, values types.Values) *expr.Env {
	return &expr.Env{Names: names, Values: values}
}

// PreparePut validates an entry of a batch or a transaction against t: the
// request stage and the table's checks of a PutItem (phase 1).
func (e *Engine) PreparePut(t *catalog.Table, in *api.PutItemInput) (*WriteOp, error) {
	r, err := parseWriteEntry(putMembers(in))
	if err != nil {
		return nil, err
	}
	return e.bindPut(t, in, r)
}

// bindPut checks a parsed PutItem against its table: item size, key, index
// keys, then nested paths into keys.
func (e *Engine) bindPut(t *catalog.Table, in *api.PutItemInput, r *writeRequest) (*WriteOp, error) {
	if in.Item == nil {
		return nil, validation(MsgPutItemNull)
	}
	if err := types.ValidateItemSize(in.Item); err != nil {
		return nil, clientError(err)
	}
	if err := types.ValidateItemKey(in.Item, t.KeySchema); err != nil {
		return nil, clientError(err)
	}
	if err := e.validateItem(t, WritePut, in.Item); err != nil { // again in Check if t changes
		return nil, err
	}
	if err := r.checkSizes(); err != nil {
		return nil, err
	}
	if err := r.checkConditionPaths(t); err != nil {
		return nil, err
	}
	return &WriteOp{Kind: WritePut, Table: t, Key: types.KeyOf(in.Item, t.KeySchema), Item: in.Item, Cond: r.cond,
		ReturnValues: r.rv, ReturnOldOnFailure: r.onFail}, nil
}

func checkKey(key types.Item, t *catalog.Table) error {
	if key == nil {
		return validation(MsgNullKey)
	}
	return clientError(types.ValidateKey(key, t.KeySchema))
}

// PrepareDelete is PreparePut for a DeleteItem.
func (e *Engine) PrepareDelete(t *catalog.Table, in *api.DeleteItemInput) (*WriteOp, error) {
	r, err := parseWriteEntry(deleteMembers(in))
	if err != nil {
		return nil, err
	}
	return bindDelete(t, in, r)
}

func bindDelete(t *catalog.Table, in *api.DeleteItemInput, r *writeRequest) (*WriteOp, error) {
	if err := checkKey(in.Key, t); err != nil {
		return nil, err
	}
	if err := r.checkSizes(); err != nil {
		return nil, err
	}
	if err := r.checkConditionPaths(t); err != nil {
		return nil, err
	}
	return &WriteOp{Kind: WriteDelete, Table: t, Key: types.KeyOf(in.Key, t.KeySchema), Cond: r.cond, ReturnValues: r.rv, ReturnOldOnFailure: r.onFail}, nil
}

// PrepareUpdate is PreparePut for an UpdateItem.
func (e *Engine) PrepareUpdate(t *catalog.Table, in *api.UpdateItemInput) (*WriteOp, error) {
	r, err := parseWriteEntry(updateMembers(in))
	if err != nil {
		return nil, err
	}
	return bindUpdate(t, in, r)
}

// bindUpdate checks a parsed UpdateItem against its table. Order: the key,
// the sizes, an update of a key attribute, the type of an index key, the
// paths into keys of the condition, then of the update.
func bindUpdate(t *catalog.Table, in *api.UpdateItemInput, r *writeRequest) (*WriteOp, error) {
	if err := checkKey(in.Key, t); err != nil {
		return nil, err
	}
	op := &WriteOp{Kind: WriteUpdate, Table: t, Key: types.KeyOf(in.Key, t.KeySchema), Cond: r.cond, Update: r.update,
		Legacy: r.legacy && r.update != nil, ReturnValues: r.rv, ReturnOldOnFailure: r.onFail}
	if r.legacy {
		if err := legacyKeyUpdate(in.AttributeUpdates, t.KeySchema); err != nil {
			return nil, err
		}
	}
	if err := r.checkSizes(); err != nil {
		return nil, err
	}
	if op.Update == nil {
		return op, r.checkConditionPaths(t)
	}
	if err := expr.CheckUpdateKeys(op.Update, t.KeySchema); err != nil {
		return nil, clientError(err)
	}
	if err := checkIndexKeyTypes(op.Update, t); err != nil {
		return nil, err
	}
	if err := r.checkConditionPaths(t); err != nil {
		return nil, err
	}
	return op, checkUpdatePaths(op.Update, t)
}

// requestTable is the table lookup between the two stages of a write:
// TableName, the request stage, then the table.
func (e *Engine) requestTable(ctx context.Context, name *string, m *writeMembers) (*catalog.Table, *writeRequest, error) {
	n, err := requestTableName(name)
	if err != nil {
		return nil, nil, err
	}
	if req, ok := protocol.RequestFromContext(ctx); ok {
		m.order = func(member string) []string { return protocol.BodyKeys(req.Body, member) }
	}
	r, err := parseWrite(m, invalidValues{})
	if err != nil {
		return nil, nil, err
	}
	t, err := e.Catalog.Get(ctx, n)
	return t, r, err
}

// PutItem implements the PutItem operation.
func (e *Engine) PutItem(ctx context.Context, in *api.PutItemInput) (*api.PutItemOutput, error) {
	t, r, err := e.requestTable(ctx, in.TableName, putMembers(in))
	if err != nil {
		return nil, err
	}
	op, err := e.bindPut(t, in, r)
	if err == nil {
		err = r.checkValueDepth()
	}
	if err != nil {
		return nil, err
	}
	res, err := e.Write(ctx, OriginFromContext(ctx, "PutItem"), op)
	if err != nil {
		return nil, err
	}
	return &api.PutItemOutput{Attributes: res.Attributes, ConsumedCapacity: ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity),
		ItemCollectionMetrics: itemCollection(in.ReturnItemCollectionMetrics, op)}, nil
}

// DeleteItem implements the DeleteItem operation.
func (e *Engine) DeleteItem(ctx context.Context, in *api.DeleteItemInput) (*api.DeleteItemOutput, error) {
	t, r, err := e.requestTable(ctx, in.TableName, deleteMembers(in))
	if err != nil {
		return nil, err
	}
	op, err := bindDelete(t, in, r)
	if err == nil {
		err = r.checkValueDepth()
	}
	if err != nil {
		return nil, err
	}
	res, err := e.Write(ctx, OriginFromContext(ctx, "DeleteItem"), op)
	if err != nil {
		return nil, err
	}
	return &api.DeleteItemOutput{Attributes: res.Attributes, ConsumedCapacity: ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity),
		ItemCollectionMetrics: itemCollection(in.ReturnItemCollectionMetrics, op)}, nil
}

// UpdateItem implements the UpdateItem operation.
func (e *Engine) UpdateItem(ctx context.Context, in *api.UpdateItemInput) (*api.UpdateItemOutput, error) {
	t, r, err := e.requestTable(ctx, in.TableName, updateMembers(in))
	if err != nil {
		return nil, err
	}
	op, err := bindUpdate(t, in, r)
	if err == nil {
		err = r.checkValueDepth()
	}
	if err != nil {
		return nil, err
	}
	res, err := e.Write(ctx, OriginFromContext(ctx, "UpdateItem"), op)
	if err != nil {
		return nil, err
	}
	return &api.UpdateItemOutput{Attributes: res.Attributes, ConsumedCapacity: ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity),
		ItemCollectionMetrics: itemCollection(in.ReturnItemCollectionMetrics, op)}, nil
}

// Projector selects the attributes a read returns: a ProjectionExpression,
// AttributesToGet, or everything (nil Projector).
type Projector struct {
	paths []expr.Path
	// parsed is set for a ProjectionExpression (CheckKeyPaths).
	parsed bool
}

// Apply returns the projected item (item itself for a nil Projector).
func (p *Projector) Apply(item types.Item) types.Item {
	if p == nil || item == nil {
		return item
	}
	return expr.Project(item, p.paths)
}

// GetItem implements the GetItem operation. Strongly and eventually
// consistent reads both read the latest committed version; only the
// capacity differs.
func (e *Engine) GetItem(ctx context.Context, in *api.GetItemInput) (*api.GetItemOutput, error) {
	name, err := requestTableName(in.TableName)
	if err != nil {
		return nil, err
	}
	proj, err := parseGetItem(in, invalidValues{})
	if err != nil {
		return nil, err
	}
	t, err := e.Catalog.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	if err := checkKey(in.Key, t); err != nil {
		return nil, err
	}
	if err := proj.CheckKeyPaths(t); err != nil {
		return nil, err
	}
	key := types.KeyOf(in.Key, t.KeySchema)
	s, err := fdbx.Read(ctx, e.DB, func(tr fdb.ReadTransaction) (Stored, error) {
		cur, err := e.Catalog.Table(tr, t.Name)
		if err != nil {
			return Stored{}, err
		}
		if cur.ID != t.ID {
			return Stored{}, catalog.NotFound()
		}
		return ReadItem(tr.Snapshot(), cur, key)
	})
	if err != nil {
		return nil, err
	}
	consistent := in.ConsistentRead != nil && *in.ConsistentRead
	c := capacity.Consumed{TableName: t.Name}
	c.AddTable(capacity.ReadUnits(s.Size, consistent))
	capacity.Record(ctx, capacity.Read, c)
	return &api.GetItemOutput{Item: proj.Apply(s.Item), ConsumedCapacity: ConsumedCapacity(c, in.ReturnConsumedCapacity)}, nil
}
