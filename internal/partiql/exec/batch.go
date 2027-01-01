package exec

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// statementError is the Error member of a BatchStatementResponse for err.
func statementError(err error) *api.BatchStatementError {
	pe, ok := protocol.AsError(clientError(err))
	if !ok {
		code := api.BatchStatementErrorCodeEnum("InternalServerError")
		msg := "Internal server error"
		return &api.BatchStatementError{Code: &code, Message: &msg}
	}
	var code string
	switch pe.Name() {
	case "ValidationException":
		code = "ValidationError"
	case "ResourceNotFoundException":
		code = "ResourceNotFound"
	case "ConditionalCheckFailedException":
		code = "ConditionalCheckFailed"
	case "DuplicateItemException":
		code = "DuplicateItem"
	case "TransactionConflictException":
		code = "TransactionConflict"
	case "ProvisionedThroughputExceededException":
		code = "ProvisionedThroughputExceeded"
	case "ThrottlingException":
		code = "ThrottlingError"
	case "RequestLimitExceeded":
		code = "RequestLimitExceeded"
	case "AccessDeniedException":
		code = "AccessDenied"
	default:
		code = "InternalServerError"
	}
	c := api.BatchStatementErrorCodeEnum(code)
	msg := pe.Message
	out := &api.BatchStatementError{Code: &c, Message: &msg}
	if item, ok := pe.Extra["Item"].(types.Item); ok {
		out.Item = item
	}
	return out
}

// pointKey returns the key of a SELECT that reads one item of a table by
// its full primary key, and the filter of its other terms.
func pointKey(c *compiled) (types.Item, *partiql.Disjunct, bool, error) {
	if c.ix != nil || c.plan.Cond == nil {
		return nil, nil, false, nil
	}
	rp, err := partiql.PlanRead(c.plan.Cond, readKeys(c.t, nil), nil, c.plan.Folded)
	if err != nil {
		return nil, nil, false, clientError(err)
	}
	if rp.Scan || len(rp.Disjuncts) != 1 {
		return nil, nil, false, nil
	}
	d := rp.Disjuncts[0]
	if err := keySizeError(d.Key); err != nil {
		return nil, nil, false, err
	}
	if d.FilterKey != "" {
		return nil, nil, false, clientError(partiql.FilterKeyError(d.FilterKey))
	}
	key := pointOf(c.t, nil, d.Key)
	if key == nil {
		return nil, nil, false, nil
	}
	return key, &d, true, nil
}

// itemID identifies a table item for the duplicate checks.
func itemID(t *catalog.Table, key types.Item) string {
	b, _ := key.MarshalJSON()
	return t.ID + "\x00" + string(b)
}

type batchEntry struct {
	c    *compiled
	err  error
	read bool
	key  types.Item
	filt *partiql.Disjunct
	op   *engine.WriteOp
	dup  bool
	// named: the error entry carries the TableName.
	named bool
	// counted: the statement counts as a read or a write for the mix.
	counted bool
}

// writeKeyFound reports whether a write's key is found in its statement: the
// INSERT item's key attributes, the WHERE key of an UPDATE or a DELETE.
func writeKeyFound(c *compiled) bool {
	p, ks := c.plan, c.t.KeySchema
	switch p.Kind {
	case partiql.StmtInsert:
		return partiql.InsertKey(p.Item, ks) == nil
	case partiql.StmtUpdate, partiql.StmtDelete:
		_, _, err := partiql.WriteKey(p.Cond, ks, false, p.Folded)
		return err == nil
	}
	return false
}

// BatchExecuteStatement implements the BatchExecuteStatement operation.
func (x *Executor) BatchExecuteStatement(ctx context.Context, in *api.BatchExecuteStatementInput) (*api.BatchExecuteStatementOutput, error) {
	if err := batchConstraints(in, requestBody(ctx)); err != nil {
		return nil, err
	}
	ents := make([]*batchEntry, len(in.Statements))
	for i, s := range in.Statements {
		en := &batchEntry{}
		ents[i] = en
		if isBlank(*s.Statement) {
			// ExtendDB suite, measured on Amazon DynamoDB.
			en.err = validation(MsgStatementEmpty)
			continue
		}
		if en.err = refused(s.Parameters); en.err != nil {
			continue
		}
		st, err := partiql.Parse(*s.Statement)
		if err != nil {
			en.err = clientError(err)
			continue
		}
		en.read = st.Kind == partiql.StmtSelect
		plan, err := partiql.Analyze(st, s.Parameters, partiql.Options{})
		if err != nil {
			en.err = clientError(err)
			continue
		}
		if en.c, en.err = x.bind(ctx, plan); en.err != nil {
			continue
		}
	}
	// Only the statements that translate count as reads or writes for the
	// mix: a read whose key values fit, a write whose key is found; later
	// refusals (a partial key read, an index read, an update of a key
	// attribute...) still count (ExtendDB suite, measured on Amazon
	// DynamoDB; DynamoDB Local counts every statement that parses).
	for i, en := range ents {
		if en.err != nil {
			continue
		}
		if en.read {
			key, d, ok, err := pointKey(en.c)
			if err != nil {
				en.err = err
				en.named = isKeySizeError(err)
				continue
			}
			en.counted = true
			if !ok {
				en.err = validation(MsgSingleSelect)
				continue
			}
			en.key, en.filt = key, d
		} else {
			en.counted = writeKeyFound(en.c)
			op, dup, err := x.writeOp(en.c, in.Statements[i].ReturnValuesOnConditionCheckFailure)
			if err != nil {
				// Once the key is found, an error names the table.
				en.err, en.named = err, en.counted
				continue
			}
			en.op, en.dup, en.key = op, dup, op.Key
		}
	}
	reads, writes := 0, 0
	for _, en := range ents {
		if !en.counted {
			continue
		}
		if en.read {
			reads++
		} else {
			writes++
		}
	}
	if reads > 0 && writes > 0 {
		return nil, validation(MsgBatchMixed)
	}
	seen := map[string]bool{}
	for _, en := range ents {
		if en.err != nil {
			continue
		}
		id := itemID(en.c.t, en.key)
		if seen[id] {
			return nil, validation(MsgBatchDuplicates)
		}
		seen[id] = true
	}
	out := &api.BatchExecuteStatementOutput{Responses: make([]api.BatchStatementResponse, len(ents))}
	var consumed []capacity.Consumed
	pos := map[string]int{}
	// The units of the writes that failed on their item count in the total
	// of a table another statement of the batch succeeds on, not in its
	// Table member (ExtendDB suite, measured on Amazon DynamoDB).
	failed := map[string]float64{}
	add := func(c capacity.Consumed) {
		j, ok := pos[c.TableName]
		if !ok {
			j = len(consumed)
			pos[c.TableName] = j
			consumed = append(consumed, capacity.Consumed{TableName: c.TableName})
		}
		consumed[j].Merge(c)
	}
	consistent := func(i int) bool {
		c := in.Statements[i].ConsistentRead
		return c != nil && *c
	}
	gate := capacity.GateFrom(ctx) // throttling, as for BatchGetItem and BatchWriteItem
	// Once a statement has written, the request no longer fails as a whole:
	// the SDKs send a request answered 5xx again, and the operation has no
	// token, so that write would land twice. The statement at fault and
	// those after it, which do not run, get the error instead.
	wrote := false
	var broken error
	for i, en := range ents {
		r := &out.Responses[i]
		if en.err == nil && broken != nil {
			en.err, en.named = broken, true
		}
		if en.err == nil && gate != nil {
			kind, units := capacity.Read, 0.5
			if consistent(i) {
				units = 1
			}
			if !en.read {
				kind, units = capacity.Write, 1
			}
			if n, err := gate.Admit(en.c.t.Name, kind, []float64{units}); n == 0 && err != nil {
				en.err, en.named = err, true // ProvisionedThroughputExceeded or ThrottlingError (not verified)
			}
		}
		if en.err != nil {
			r.Error = statementError(en.err)
			if en.named {
				name := en.c.t.Name
				r.TableName = &name
			}
			continue
		}
		name := en.c.t.Name
		r.TableName = &name
		if en.read {
			st, c, err := x.Engine.PointReads(ctx, en.c.t, []types.Item{en.key}, consistent(i), 0)
			if err != nil {
				if _, ok := protocol.AsError(err); !ok {
					if !wrote {
						return nil, err
					}
					broken = err
				}
				r.Error = statementError(err)
				continue
			}
			add(c)
			it := st[0].Item
			if it != nil && (en.filt.Filter == nil || evalFilter(en.filt, it)) {
				r.Item = project(it, en.c.plan.Projection)
			}
			continue
		}
		res, err := x.Engine.Write(ctx, engine.OriginFromContext(ctx, "BatchExecuteStatement"), en.op)
		if err != nil {
			if _, ok := protocol.AsError(err); !ok {
				if !wrote {
					return nil, err
				}
				broken = err
			}
			if res != nil {
				failed[en.c.t.Name] += res.Consumed.Table
			}
			if en.dup && protocol.IsError(err, "ConditionalCheckFailedException") {
				err = duplicateItem()
			}
			r.Error = statementError(err)
			continue
		}
		wrote = true
		add(res.Consumed)
		if en.c.plan.Returning != "" && len(res.Attributes) > 0 {
			r.Item = res.Attributes
		}
	}
	for _, c := range consumed {
		if cc := engine.ConsumedCapacity(c, in.ReturnConsumedCapacity); cc != nil {
			*cc.CapacityUnits += api.Double(failed[c.TableName])
			out.ConsumedCapacity = append(out.ConsumedCapacity, *cc)
		}
	}
	return out, nil
}
