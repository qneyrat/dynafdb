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
// ValidationException / ResourceNotFoundException DynamoDB sends). It reads
// the catalog through its cache in a short read transaction.
func (e *Engine) TableForRequest(ctx context.Context, name *string) (*catalog.Table, error) {
	name, err := catalog.ResolveTableName(name)
	if err != nil {
		return nil, err
	}
	if err := catalog.CheckTableName(name); err != nil {
		return nil, err
	}
	return e.Catalog.Get(ctx, *name)
}

// ConsumedCapacity converts accumulated units to the response member for
// the requested mode (nil for NONE, absent or unknown: DynamoDB Local
// ignores an unknown ReturnConsumedCapacity).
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

func checkOnFailure(v *api.ReturnValuesOnConditionCheckFailure) (bool, error) {
	if v == nil {
		return false, nil
	}
	switch *v {
	case api.ReturnValuesOnConditionCheckFailureAllOld:
		return true, nil
	case api.ReturnValuesOnConditionCheckFailureNone:
		return false, nil
	}
	return false, validation("1 validation error detected: Value '" + string(*v) + "' at 'returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]")
}

func checkReturnValues(v *api.ReturnValue, allowed ...api.ReturnValue) (api.ReturnValue, error) {
	if v == nil {
		return api.ReturnValueNone, nil
	}
	if *v == api.ReturnValueNone {
		return *v, nil
	}
	for _, a := range allowed {
		if *v == a {
			return *v, nil
		}
	}
	return "", validation(MsgInvalidReturnValues)
}

// CheckReturnValues validates ReturnValues for an operation ("PutItem",
// "DeleteItem", "UpdateItem"); the server's pre-check uses it.
func CheckReturnValues(op string, v *api.ReturnValue) error {
	var err error
	switch op {
	case "UpdateItem":
		_, err = checkReturnValues(v, api.ReturnValueAllOld, api.ReturnValueUpdatedOld, api.ReturnValueAllNew, api.ReturnValueUpdatedNew)
	default:
		_, err = checkReturnValues(v, api.ReturnValueAllOld)
	}
	return err
}

func newEnv(names map[string]string, values types.Values) *expr.Env {
	return &expr.Env{Names: names, Values: values}
}

// PreparePut validates a PutItem request against t (phase 1).
func (e *Engine) PreparePut(t *catalog.Table, in *api.PutItemInput) (*WriteOp, error) {
	rv, err := checkReturnValues(in.ReturnValues, api.ReturnValueAllOld)
	if err != nil {
		return nil, err
	}
	onFail, err := checkOnFailure(in.ReturnValuesOnConditionCheckFailure)
	if err != nil {
		return nil, err
	}
	if in.Item == nil {
		return nil, validation(MsgPutItemNull)
	}
	if err := types.ValidateItemSize(in.Item); err != nil {
		return nil, clientError(err)
	}
	if err := types.ValidateItemKey(in.Item, t.KeySchema); err != nil {
		return nil, clientError(err)
	}
	for _, h := range e.hooks {
		if v, ok := h.(ItemValidator); ok {
			if err := v.ValidateItem(t, WritePut, in.Item); err != nil {
				return nil, clientError(err)
			}
		}
	}
	cond, err := e.condition(t, in.ConditionExpression, in.Expected, in.ConditionalOperator, in.ExpressionAttributeNames, in.ExpressionAttributeValues, MsgValuesWithoutCond)
	if err != nil {
		return nil, err
	}
	return &WriteOp{Kind: WritePut, Table: t, Key: types.KeyOf(in.Item, t.KeySchema), Item: in.Item, Cond: cond,
		ReturnValues: rv, ReturnOldOnFailure: onFail}, nil
}

// condition parses the ConditionExpression (or translates Expected) of a
// PutItem or DeleteItem, with DynamoDB's checks in order.
func (e *Engine) condition(t *catalog.Table, ce *string, expected map[string]api.ExpectedAttributeValue, condOp *api.ConditionalOperator,
	names map[string]string, values types.Values, valuesMsg string) (expr.Condition, error) {
	if ce != nil {
		var legacy []string
		if expected != nil {
			legacy = append(legacy, "Expected")
		}
		if condOp != nil {
			legacy = append(legacy, "ConditionalOperator")
		}
		if len(legacy) > 0 {
			return nil, mixingError(legacy, []string{"ConditionExpression"})
		}
	}
	if ce == nil {
		if len(names) > 0 {
			return nil, validation(MsgNamesWithoutExpr)
		}
		if len(values) > 0 {
			return nil, validation(valuesMsg)
		}
		if err := checkExpectedSize(expected); err != nil {
			return nil, err
		}
		return legacyCondition(expected, condOp)
	}
	env := newEnv(names, values)
	if err := env.Validate(); err != nil {
		return nil, clientError(err)
	}
	if err := CheckValuesSize(env); err != nil {
		return nil, err
	}
	cond, err := expr.ParseCondition(*ce, env)
	if err != nil {
		return nil, clientError(err)
	}
	if err := CheckResolvedSize(env, *ce, MsgConditionTooLarge); err != nil {
		return nil, err
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	// Table keys, then index keys (DynamoDB Local).
	if err := checkKeyPaths(cond, t, allIndexKeySchemas(t)); err != nil {
		return nil, clientError(err)
	}
	return cond, nil
}

func checkKey(key types.Item, t *catalog.Table) error {
	if key == nil {
		return validation(MsgNullKey)
	}
	return clientError(types.ValidateKey(key, t.KeySchema))
}

// PrepareDelete validates a DeleteItem request against t (phase 1).
func (e *Engine) PrepareDelete(t *catalog.Table, in *api.DeleteItemInput) (*WriteOp, error) {
	rv, err := checkReturnValues(in.ReturnValues, api.ReturnValueAllOld)
	if err != nil {
		return nil, err
	}
	onFail, err := checkOnFailure(in.ReturnValuesOnConditionCheckFailure)
	if err != nil {
		return nil, err
	}
	if err := checkKey(in.Key, t); err != nil {
		return nil, err
	}
	cond, err := e.condition(t, in.ConditionExpression, in.Expected, in.ConditionalOperator, in.ExpressionAttributeNames, in.ExpressionAttributeValues, MsgValuesWithoutCond)
	if err != nil {
		return nil, err
	}
	return &WriteOp{Kind: WriteDelete, Table: t, Key: types.KeyOf(in.Key, t.KeySchema), Cond: cond, ReturnValues: rv, ReturnOldOnFailure: onFail}, nil
}

// PrepareUpdate validates an UpdateItem request against t (phase 1).
func (e *Engine) PrepareUpdate(t *catalog.Table, in *api.UpdateItemInput) (*WriteOp, error) {
	return e.prepareUpdate(t, in, false)
}

// prepareUpdate is PrepareUpdate; with deferKey, an update of a key
// attribute does not fail here but in Check, after the condition
// (WriteOp.KeyUpdateErr), as DynamoDB Local does for UpdateItem.
// TransactWriteItems keeps the error (package txn makes it a cancellation
// reason, also after the item's condition).
func (e *Engine) prepareUpdate(t *catalog.Table, in *api.UpdateItemInput, deferKey bool) (*WriteOp, error) {
	rv, err := checkReturnValues(in.ReturnValues, api.ReturnValueAllOld, api.ReturnValueUpdatedOld, api.ReturnValueAllNew, api.ReturnValueUpdatedNew)
	if err != nil {
		return nil, err
	}
	onFail, err := checkOnFailure(in.ReturnValuesOnConditionCheckFailure)
	if err != nil {
		return nil, err
	}
	if err := checkKey(in.Key, t); err != nil {
		return nil, err
	}
	op := &WriteOp{Kind: WriteUpdate, Table: t, Key: types.KeyOf(in.Key, t.KeySchema), ReturnValues: rv, ReturnOldOnFailure: onFail}

	var legacy, exprs []string
	if in.AttributeUpdates != nil {
		legacy = append(legacy, "AttributeUpdates")
	}
	if in.Expected != nil {
		legacy = append(legacy, "Expected")
	}
	if in.ConditionalOperator != nil {
		legacy = append(legacy, "ConditionalOperator")
	}
	if in.UpdateExpression != nil {
		exprs = append(exprs, "UpdateExpression")
	}
	if in.ConditionExpression != nil {
		exprs = append(exprs, "ConditionExpression")
	}
	if len(legacy) > 0 && len(exprs) > 0 {
		return nil, mixingError(legacy, exprs)
	}
	if len(exprs) == 0 {
		if len(in.ExpressionAttributeNames) > 0 {
			return nil, validation(MsgNamesWithoutExpr)
		}
		if len(in.ExpressionAttributeValues) > 0 {
			return nil, validation(MsgValuesWithoutUpdate)
		}
		if op.Update, op.KeyUpdateErr, err = legacyUpdate(in.AttributeUpdates, t.KeySchema, deferKey); err != nil {
			return nil, err
		}
		if legacyStatementSize(in.AttributeUpdates) > types.MaxItemSize {
			return nil, validation(types.MsgUpdateItemTooLarge)
		}
		op.Legacy = op.Update != nil
		if err := checkExpectedSize(in.Expected); err != nil {
			return nil, err
		}
		if op.Cond, err = legacyCondition(in.Expected, in.ConditionalOperator); err != nil {
			return nil, err
		}
		return op, nil
	}
	env := newEnv(in.ExpressionAttributeNames, in.ExpressionAttributeValues)
	if err := env.Validate(); err != nil {
		return nil, clientError(err)
	}
	if err := CheckValuesSize(env); err != nil {
		return nil, err
	}
	if in.UpdateExpression != nil {
		if op.Update, err = expr.ParseUpdate(*in.UpdateExpression, env); err != nil {
			return nil, clientError(err)
		}
		if err := CheckResolvedSize(env, *in.UpdateExpression, MsgUpdateTooLarge); err != nil {
			return nil, err
		}
		// The statement limit comes before the condition is parsed.
		if op.Update.StatementSize() > types.MaxItemSize {
			return nil, validation(types.MsgUpdateItemTooLarge)
		}
	}
	if in.ConditionExpression != nil {
		if op.Cond, err = expr.ParseCondition(*in.ConditionExpression, env); err != nil {
			return nil, clientError(err)
		}
		if err := CheckResolvedSize(env, *in.ConditionExpression, MsgConditionTooLarge); err != nil {
			return nil, err
		}
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	if op.Cond != nil {
		// Table keys, then index keys (DynamoDB Local).
		if err := checkKeyPaths(op.Cond, t, allIndexKeySchemas(t)); err != nil {
			return nil, clientError(err)
		}
	}
	if op.Update != nil {
		if err := expr.CheckUpdateKeys(op.Update, t.KeySchema); err != nil {
			if !deferKey {
				return nil, clientError(err)
			}
			op.KeyUpdateErr = clientError(err)
		}
		if err := expr.CheckKeyPaths(op.Update, t.KeySchema); err != nil {
			return nil, clientError(err)
		}
		// A SET operand read through a nested path of a secondary index
		// key: local index keys first, then global ones ("IndexKey: x",
		// DynamoDB Local; ExtendDB suite, tests/test_key_attribute_paths.py).
		if err := checkKeyPaths(op.Update, t, allIndexKeySchemas(t)); err != nil {
			return nil, clientError(err)
		}
	}
	return op, nil
}

// PutItem implements the PutItem operation.
func (e *Engine) PutItem(ctx context.Context, in *api.PutItemInput) (*api.PutItemOutput, error) {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return nil, err
	}
	op, err := e.PreparePut(t, in)
	if err != nil {
		return nil, err
	}
	res, err := e.Write(ctx, OriginFromContext(ctx, "PutItem"), op)
	if err != nil {
		return nil, err
	}
	return &api.PutItemOutput{Attributes: res.Attributes, ConsumedCapacity: ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity)}, nil
}

// DeleteItem implements the DeleteItem operation.
func (e *Engine) DeleteItem(ctx context.Context, in *api.DeleteItemInput) (*api.DeleteItemOutput, error) {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return nil, err
	}
	op, err := e.PrepareDelete(t, in)
	if err != nil {
		return nil, err
	}
	res, err := e.Write(ctx, OriginFromContext(ctx, "DeleteItem"), op)
	if err != nil {
		return nil, err
	}
	return &api.DeleteItemOutput{Attributes: res.Attributes, ConsumedCapacity: ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity)}, nil
}

// UpdateItem implements the UpdateItem operation.
func (e *Engine) UpdateItem(ctx context.Context, in *api.UpdateItemInput) (*api.UpdateItemOutput, error) {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return nil, err
	}
	op, err := e.prepareUpdate(t, in, true)
	if err != nil {
		return nil, err
	}
	res, err := e.Write(ctx, OriginFromContext(ctx, "UpdateItem"), op)
	if err != nil {
		return nil, err
	}
	return &api.UpdateItemOutput{Attributes: res.Attributes, ConsumedCapacity: ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity)}, nil
}

// Projector selects the attributes a read returns: a ProjectionExpression,
// AttributesToGet, or everything (nil Projector).
type Projector struct {
	paths []expr.Path
}

// Apply returns the projected item (item itself for a nil Projector).
func (p *Projector) Apply(item types.Item) types.Item {
	if p == nil || item == nil {
		return item
	}
	return expr.Project(item, p.paths)
}

// PrepareProjection validates ProjectionExpression or AttributesToGet with
// their placeholders, in DynamoDB's order for GetItem (also usable by
// BatchGetItem and TransactGetItems).
func PrepareProjection(t *catalog.Table, pe *string, attrs []string, names map[string]string) (*Projector, error) {
	if pe != nil && attrs != nil {
		return nil, mixingError([]string{"AttributesToGet"}, []string{"ProjectionExpression"})
	}
	if pe == nil {
		if len(names) > 0 {
			return nil, validation(MsgNamesWithoutExpr)
		}
		if len(attrs) == 0 {
			return nil, nil
		}
		seen := map[string]bool{}
		p := &Projector{}
		for _, a := range attrs {
			if seen[a] {
				return nil, validation(MsgDuplicateAttr)
			}
			seen[a] = true
			p.paths = append(p.paths, expr.Path{{Name: a}})
		}
		return p, nil
	}
	env := newEnv(names, nil)
	if err := env.Validate(); err != nil {
		return nil, clientError(err)
	}
	proj, err := expr.ParseProjection(*pe, env)
	if err != nil {
		return nil, clientError(err)
	}
	if err := env.CheckUnused(); err != nil {
		return nil, clientError(err)
	}
	if err := expr.CheckKeyPaths(proj, t.KeySchema); err != nil {
		return nil, clientError(err)
	}
	return &Projector{paths: proj.Paths}, nil
}

// GetItem implements the GetItem operation. Strongly and eventually
// consistent reads both read the latest committed version; only the
// capacity differs.
func (e *Engine) GetItem(ctx context.Context, in *api.GetItemInput) (*api.GetItemOutput, error) {
	t, err := e.TableForRequest(ctx, in.TableName)
	if err != nil {
		return nil, err
	}
	proj, err := PrepareProjection(t, in.ProjectionExpression, in.AttributesToGet, in.ExpressionAttributeNames)
	if err != nil {
		return nil, err
	}
	if err := checkKey(in.Key, t); err != nil {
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

// PrecheckItem runs the checks of an item operation (PutItem, GetItem,
// UpdateItem, DeleteItem input) that DynamoDB makes before it rejects an
// invalid attribute value, after the table and ReturnValues (server
// precheck, protocol.TypedPrecheck): legacy and expression parameters
// mixed, placeholder maps without an expression, then, for GetItem or when
// the Item or Key decoded (the invalid value is elsewhere), the keys of the
// placeholder maps (expr.Env.ValidateKeys; empty names come after values). Observed on DynamoDB Local.
func PrecheckItem(in any) error {
	var (
		legacy, exprs []string
		names         map[string]string
		values        types.Values
		valuesMsg     = MsgValuesWithoutCond
		validate      bool
		expected      map[string]api.ExpectedAttributeValue
	)
	switch in := in.(type) {
	case *api.PutItemInput:
		if in.Expected != nil {
			legacy = append(legacy, "Expected")
		}
		if in.ConditionalOperator != nil {
			legacy = append(legacy, "ConditionalOperator")
		}
		if in.ConditionExpression != nil {
			exprs = append(exprs, "ConditionExpression")
		}
		names, values, validate, expected = in.ExpressionAttributeNames, in.ExpressionAttributeValues, in.Item != nil, in.Expected
	case *api.DeleteItemInput:
		if in.Expected != nil {
			legacy = append(legacy, "Expected")
		}
		if in.ConditionalOperator != nil {
			legacy = append(legacy, "ConditionalOperator")
		}
		if in.ConditionExpression != nil {
			exprs = append(exprs, "ConditionExpression")
		}
		names, values, validate, expected = in.ExpressionAttributeNames, in.ExpressionAttributeValues, in.Key != nil, in.Expected
	case *api.UpdateItemInput:
		if in.AttributeUpdates != nil {
			legacy = append(legacy, "AttributeUpdates")
		}
		if in.Expected != nil {
			legacy = append(legacy, "Expected")
		}
		if in.ConditionalOperator != nil {
			legacy = append(legacy, "ConditionalOperator")
		}
		if in.UpdateExpression != nil {
			exprs = append(exprs, "UpdateExpression")
		}
		if in.ConditionExpression != nil {
			exprs = append(exprs, "ConditionExpression")
		}
		names, values, validate, expected = in.ExpressionAttributeNames, in.ExpressionAttributeValues, in.Key != nil, in.Expected
		valuesMsg = MsgValuesWithoutUpdate
	case *api.GetItemInput:
		if in.ProjectionExpression != nil && in.AttributesToGet != nil {
			return mixingError([]string{"AttributesToGet"}, []string{"ProjectionExpression"})
		}
		if in.ProjectionExpression == nil {
			if len(in.ExpressionAttributeNames) > 0 {
				return validation(MsgNamesWithoutExpr)
			}
			return nil
		}
		return clientError(newEnv(in.ExpressionAttributeNames, nil).ValidateKeys())
	default:
		return nil
	}
	if len(legacy) > 0 && len(exprs) > 0 {
		return mixingError(legacy, exprs)
	}
	if len(exprs) == 0 {
		if len(names) > 0 {
			return validation(MsgNamesWithoutExpr)
		}
		if len(values) > 0 {
			return validation(valuesMsg)
		}
		// An AttributeValueList beside a Value or without a
		// ComparisonOperator, even in a value nested too deep.
		for _, name := range sortedNames(expected) {
			e := expected[name]
			switch {
			case e.Value != nil && e.AttributeValueList != nil:
				return validation(msgInvalidParams + "Value and AttributeValueList cannot be used together for Attribute: " + name)
			case e.AttributeValueList != nil && e.ComparisonOperator == nil:
				return validation(msgInvalidParams + "AttributeValueList can only be used with a ComparisonOperator for Attribute: " + name)
			}
		}
		return nil
	}
	if validate {
		return clientError(newEnv(names, values).ValidateKeys())
	}
	return nil
}
