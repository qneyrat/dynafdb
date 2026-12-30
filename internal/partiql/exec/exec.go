package exec

import (
	"context"
	"errors"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Limits of the PartiQL operations.
const (
	MaxStatementLength = 8192
	MaxBatch           = 25
	MaxTransaction     = 100
)

// Messages of the request members (DynamoDB Local's, except MsgSingleSelect,
// msgNoIndex and the ExecuteTransaction ones: the real service's, ExtendDB
// suite, not verified).
const (
	MsgStatementEmpty  = "The statement was empty."
	MsgBatchMixed      = "Read and write requests together in the same batch is not supported."
	MsgBatchDuplicates = "Provided list of item keys contains duplicates"
	MsgTxnMixed        = "ExecuteTransaction API does not support both read and write operations in the same request."
	MsgSingleSelect    = "Select statements within BatchExecuteStatement must specify the primary key in the where clause."
	MsgTxnSelectKey    = "Select statements within ExecuteTransaction must specify the primary key in the where clause."
	MsgTxnReturning    = "RETURNING clause is not supported in ExecuteTransaction."
	MsgExistsSingle    = "EXISTS() must contain a single item read with additional condition"
	MsgNotOnIndex      = "This operation is not supported on an index"
	MsgTxnIndexRead    = "Reads on indices are not supported within transactions."
	MsgTxnIndexOp      = "Operations on indices are not supported in transactions"
	MsgInvalidToken    = "Invalid NextToken"
	// MsgTokenRequest refuses the NextToken of another statement or of
	// other parameters (ExtendDB suite, measured on Amazon DynamoDB).
	MsgTokenRequest  = "NextToken does not match request"
	MsgDuplicateItem = "Duplicate primary key exists in table"
	// msgNoIndex: without the index name (ExtendDB suite, measured on
	// Amazon DynamoDB; DynamoDB Local appends ": <name>").
	msgNoIndex       = "The table does not have the specified index"
	msgGSIConsistent = "Strongly consistent read is not supported on Global Secondary Indexes"
	// msgMultiKey refuses a read of an index with more than one HASH or
	// RANGE attribute, ahead of the select list (ExtendDB suite).
	msgMultiKey = "PartiQL statements cannot be executed on tables with multi-attribute HASH keys or multi-attribute RANGE keys."
)

// Executor runs PartiQL statements.
type Executor struct {
	Engine *engine.Engine
	Txn    *txn.Executor
}

func validation(msg string) error { return protocol.NewValidationException(msg) }

// clientError turns an error of package partiql into a ValidationException.
func clientError(err error) error {
	var pe *partiql.Error
	if errors.As(err, &pe) {
		return validation(pe.Message)
	}
	var se *partiql.SyntaxError
	if errors.As(err, &se) {
		return validation(se.Error())
	}
	return err
}

// duplicateItem is the error of an INSERT of an existing key.
func duplicateItem() *protocol.Error {
	return &protocol.Error{Type: protocol.NSDynamoDB + "DuplicateItemException", Message: MsgDuplicateItem, Status: 400}
}

// compiled is a statement parsed, analyzed and bound to its table.
type compiled struct {
	plan *partiql.Plan
	t    *catalog.Table
	ix   *catalog.Index
}

// refused returns the refusal of the first parameter the decoder refused for
// its content (types.Refused). It comes before the statement is read, after a
// blank statement (ExtendDB suite, measured on Amazon DynamoDB; DynamoDB
// Local refuses the whole request).
func refused(params []types.AV) error {
	for _, v := range params {
		if v.Kind == types.KindRefused {
			return validation(v.S)
		}
	}
	return nil
}

// compile parses and analyzes a statement, then looks up its table.
func (x *Executor) compile(ctx context.Context, stmt string, params []types.AV, inTxn bool) (*compiled, error) {
	st, err := partiql.Parse(stmt)
	if err != nil {
		return nil, clientError(err)
	}
	plan, err := partiql.Analyze(st, params, partiql.Options{Transaction: inTxn})
	if err != nil {
		return nil, clientError(err)
	}
	return x.bind(ctx, plan)
}

func (x *Executor) bind(ctx context.Context, plan *partiql.Plan) (*compiled, error) {
	name := plan.Table
	t, err := x.Engine.TableForRequest(ctx, &name)
	if err != nil {
		if plan.ListErr != nil {
			return nil, clientError(plan.ListErr)
		}
		return nil, err
	}
	c := &compiled{plan: plan, t: t}
	if plan.HasIndex {
		if plan.Kind != partiql.StmtSelect {
			return nil, validation(MsgNotOnIndex)
		}
		ix := t.Index(plan.Index)
		if ix == nil || ix.Status == catalog.StatusDeleting {
			if plan.ListErr != nil {
				return nil, clientError(plan.ListErr)
			}
			return nil, validation(msgNoIndex)
		}
		if len(ix.HashAttrs()) > 1 || len(ix.RangeAttrs()) > 1 {
			return nil, validation(msgMultiKey)
		}
		c.ix = ix
	}
	if plan.ListErr != nil {
		return nil, clientError(plan.ListErr)
	}
	return c, nil
}

// ExecuteStatement implements the ExecuteStatement operation.
func (x *Executor) ExecuteStatement(ctx context.Context, in *api.ExecuteStatementInput) (*api.ExecuteStatementOutput, error) {
	if err := statementConstraints(in); err != nil {
		return nil, err
	}
	if err := refused(in.Parameters); err != nil {
		return nil, err
	}
	c, err := x.compile(ctx, *in.Statement, in.Parameters, false)
	if err != nil {
		return nil, err
	}
	if c.plan.Kind == partiql.StmtSelect {
		limit := 0
		if in.Limit != nil {
			limit = int(*in.Limit)
		}
		consistent := in.ConsistentRead != nil && *in.ConsistentRead
		pg, err := x.selectPage(ctx, c, consistent, limit, in.NextToken, requestID(*in.Statement, in.Parameters))
		if err != nil {
			return nil, err
		}
		return &api.ExecuteStatementOutput{Items: pg.items, NextToken: pg.next, LastEvaluatedKey: pg.last,
			ConsumedCapacity: engine.ConsumedCapacity(pg.consumed, in.ReturnConsumedCapacity)}, nil
	}
	op, dup, err := x.writeOp(c, in.ReturnValuesOnConditionCheckFailure)
	if err != nil {
		return nil, err
	}
	res, err := x.Engine.Write(ctx, engine.OriginFromContext(ctx, "ExecuteStatement"), op)
	if err != nil {
		if dup && protocol.IsError(err, "ConditionalCheckFailedException") {
			return nil, duplicateItem()
		}
		return nil, err
	}
	out := &api.ExecuteStatementOutput{Items: []types.Item{}, ConsumedCapacity: engine.ConsumedCapacity(res.Consumed, in.ReturnConsumedCapacity)}
	if c.plan.Returning != "" && len(res.Attributes) > 0 {
		out.Items = append(out.Items, res.Attributes)
	}
	return out, nil
}

// returnValues maps a RETURNING clause to ReturnValues.
func returnValues(r string) *api.ReturnValue {
	var v api.ReturnValue
	switch r {
	case "ALL OLD":
		v = api.ReturnValueAllOld
	case "MODIFIED OLD":
		v = api.ReturnValueUpdatedOld
	case "ALL NEW":
		v = api.ReturnValueAllNew
	case "MODIFIED NEW":
		v = api.ReturnValueUpdatedNew
	default:
		return nil
	}
	return &v
}

func pathOp(name string) *expr.PathOperand { return &expr.PathOperand{Path: expr.Path{{Name: name}}} }

func andCond(a, b expr.Condition) expr.Condition {
	if b == nil {
		return a
	}
	return &expr.AndCondition{Left: a, Right: b}
}

// writeOp prepares the engine write of an INSERT, UPDATE, DELETE or EXISTS.
// dup is true for an INSERT (a failed condition is a duplicate key).
func (x *Executor) writeOp(c *compiled, onFail *api.ReturnValuesOnConditionCheckFailure) (*engine.WriteOp, bool, error) {
	e, t, p := x.Engine, c.t, c.plan
	ks := t.KeySchema
	exists := &expr.FuncCondition{Func: expr.FuncAttributeExists, Args: []expr.Operand{pathOp(ks.PartitionKey)}}
	notExists := &expr.FuncCondition{Func: expr.FuncAttributeNotExists, Args: []expr.Operand{pathOp(ks.PartitionKey)}}
	switch p.Kind {
	case partiql.StmtInsert:
		if err := partiql.InsertKey(p.Item, ks); err != nil {
			return nil, false, clientError(err)
		}
		op, err := e.PreparePut(t, &api.PutItemInput{TableName: &t.Name, Item: p.Item, ReturnValuesOnConditionCheckFailure: onFail})
		if err != nil {
			return nil, false, err
		}
		op.Cond = notExists
		// A parameter holds one level more than an attribute.
		for _, v := range p.Item {
			op.TooDeep = op.TooDeep || types.TooDeep(v)
		}
		return op, true, nil
	case partiql.StmtUpdate:
		key, rest, err := partiql.WriteKey(p.Cond, ks, false, p.Folded)
		if err != nil {
			return nil, false, clientError(err)
		}
		op, err := e.PrepareUpdate(t, &api.UpdateItemInput{TableName: &t.Name, Key: key, ReturnValues: returnValues(p.Returning), ReturnValuesOnConditionCheckFailure: onFail})
		if err != nil {
			return nil, false, err
		}
		op.Update = p.Update
		op.Cond = andCond(exists, rest)
		if err := engine.CheckTrees(t, op, partiql.UpdateSize(op.Update)); err != nil {
			return nil, false, err
		}
		return op, false, nil
	case partiql.StmtDelete:
		key, rest, err := partiql.WriteKey(p.Cond, ks, false, p.Folded)
		if err != nil {
			return nil, false, clientError(err)
		}
		var rv *api.ReturnValue
		if p.Returning == "ALL OLD" {
			rv = returnValues(p.Returning)
		}
		op, err := e.PrepareDelete(t, &api.DeleteItemInput{TableName: &t.Name, Key: key, ReturnValues: rv, ReturnValuesOnConditionCheckFailure: onFail})
		if err != nil {
			return nil, false, err
		}
		if rest != nil {
			op.Cond = &expr.OrCondition{Left: notExists, Right: rest}
			if err := engine.CheckTrees(t, op, partiql.UpdateSize(op.Update)); err != nil {
				return nil, false, err
			}
		}
		return op, false, nil
	case partiql.StmtExists:
		key, rest, err := partiql.WriteKey(p.Cond, ks, true, p.Folded)
		if err != nil {
			return nil, false, clientError(err)
		}
		op, err := e.PrepareDelete(t, &api.DeleteItemInput{TableName: &t.Name, Key: key})
		if err != nil {
			return nil, false, err
		}
		// The condition alone decides: it can hold on a missing item, and a
		// failed one never returns the item (ExtendDB suite).
		op.Kind = engine.WriteCheck
		op.Cond = rest
		if err := engine.CheckTrees(t, op, partiql.UpdateSize(op.Update)); err != nil {
			return nil, false, err
		}
		return op, false, nil
	}
	return nil, false, validation("Unsupported operation")
}

// sumConsumed adds b into a (same table).
func sumConsumed(a *capacity.Consumed, b capacity.Consumed) {
	if a.TableName == "" {
		a.TableName = b.TableName
	}
	a.Merge(b)
}
