package exec

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

func evalFilter(d *partiql.Disjunct, it types.Item) bool { return expr.Eval(d.Filter, it) }

// memberError prefixes the error of a member of ExecuteTransaction.
func memberError(i int, err error) error {
	pe, ok := protocol.AsError(clientError(err))
	if !ok || pe.Name() != "ValidationException" {
		return err
	}
	return validation(sprintf("Validation failed in TransactStatements[%d]: %s", i, pe.Message))
}

// RequestHash identifies an ExecuteTransaction as written, for
// ClientRequestToken: the statements and their parameters, in order. It is
// compared with the token records of the versions that compared nothing else
// (package txn, identity), so it does not change.
func RequestHash(in *api.ExecuteTransactionInput) []byte {
	b, _ := json.Marshal(in.TransactStatements)
	h := sha256.Sum256(b)
	return h[:]
}

// tokenCondition is the condition of a write member that a
// ClientRequestToken compares when it is not op's (txn.Prepared.Where): a
// DELETE also accepts a missing item.
func tokenCondition(c *compiled, op *engine.WriteOp) expr.Condition {
	if c.plan.Kind != partiql.StmtDelete || op.Cond == nil {
		return nil
	}
	_, rest, _ := partiql.WriteKey(c.plan.Cond, c.t.KeySchema, false, c.plan.Folded)
	return rest
}

// written is txn.Prepared.Written for the conditions of a plan.
func written(p *partiql.Plan) func(expr.Condition) (expr.Condition, string) {
	return func(c expr.Condition) (expr.Condition, string) {
		f := p.Folded[c]
		if n, ok := c.(*expr.NotCondition); ok && f.Negated {
			return n.Cond, f.Written
		}
		return c, f.Written
	}
}

// ExecuteTransaction implements the ExecuteTransaction operation.
func (x *Executor) ExecuteTransaction(ctx context.Context, in *api.ExecuteTransactionInput) (*api.ExecuteTransactionOutput, error) {
	sts := in.TransactStatements
	if err := transactionConstraints(in, requestBody(ctx)); err != nil {
		return nil, err
	}
	// Members are read one after another (ExtendDB suite, measured on
	// Amazon DynamoDB): a member's own refusals, then the read/write mix
	// against the members before it. A member on a missing table, or whose
	// key does not fit its table, is a cancellation reason found once every
	// member is read; then nothing runs (DynamoDB Local decides the mix on
	// the first words, then stops at the first member that fails).
	reads := 0
	first := ""
	comps := make([]*compiled, len(sts))
	ps := make([]txn.Prepared, len(sts))
	reasons := make([]protocol.CancellationReason, len(sts))
	staged := false
	stage := func(i int, r protocol.CancellationReason) {
		reasons[i] = r
		staged = true
	}
	for i, s := range sts {
		if isBlank(*s.Statement) {
			return nil, validation(MsgTxnBlank)
		}
		if err := refused(s.Parameters); err != nil {
			return nil, err // without the member's position
		}
		st, err := partiql.Parse(*s.Statement)
		if err != nil {
			// The real service names the member (ExtendDB suite);
			// DynamoDB Local does not for a syntax error.
			return nil, memberError(i, err)
		}
		plan, err := partiql.Analyze(st, s.Parameters, partiql.Options{Transaction: true})
		if err != nil {
			if st.Kind == partiql.StmtOther {
				return nil, clientError(err)
			}
			return nil, memberError(i, err)
		}
		kind := "write"
		if plan.Kind == partiql.StmtSelect {
			kind = "read"
		}
		// An index refuses a write or an EXISTS ahead of its table; the
		// RETURNING clause and an index read are refused once the table
		// is found (a missing table is a cancellation reason instead).
		if plan.HasIndex && kind == "write" {
			return nil, memberError(i, validation(MsgTxnIndexOp))
		}
		name := plan.Table
		missing := false
		if _, err := x.Engine.TableForRequest(ctx, &name); err != nil {
			if !protocol.IsError(err, "ResourceNotFoundException") {
				return nil, memberError(i, err)
			}
			missing = true
		}
		var c *compiled
		if plan.ListErr != nil {
			return nil, memberError(i, clientError(plan.ListErr))
		}
		if !missing {
			if plan.ReturningErr != nil {
				return nil, memberError(i, clientError(plan.ReturningErr))
			}
			if plan.Returning != "" {
				return nil, memberError(i, validation(MsgTxnReturning))
			}
			if plan.HasIndex {
				return nil, memberError(i, validation(MsgTxnIndexRead))
			}
			if c, err = x.bind(ctx, plan); err != nil {
				return nil, memberError(i, err)
			}
		}
		keyMismatch := false
		if !missing {
			switch plan.Kind {
			case partiql.StmtSelect:
				_, _, ok, err := pointKey(c)
				if err != nil {
					pe, isPE := protocol.AsError(err)
					if !isPE || !isKeyTypeMessage(pe.Message) {
						return nil, memberError(i, err)
					}
					keyMismatch = true
				} else if !ok {
					return nil, memberError(i, validation(MsgTxnSelectKey))
				}
			case partiql.StmtExists:
				_, rest, err := partiql.WriteKey(c.plan.Cond, c.t.KeySchema, true, c.plan.Folded)
				var pe *partiql.Error
				if (err == nil && rest == nil) || (errors.As(err, &pe) && pe.Message == partiql.MsgMandatoryKey) {
					return nil, memberError(i, validation(MsgExistsSingle))
				}
				if err != nil {
					return nil, memberError(i, err)
				}
			}
		}
		if i == 0 {
			first = kind
		} else if kind != first {
			return nil, validation(MsgTxnMixed)
		}
		if kind == "read" {
			reads++
		}
		if missing {
			stage(i, protocol.CancellationReason{Code: "ResourceNotFound", Message: protocol.NewResourceNotFoundException("").Message})
			continue
		}
		comps[i] = c
		if keyMismatch {
			stage(i, protocol.CancellationReason{Code: txn.CodeValidationError, Message: MsgKeySchema})
			continue
		}
		if kind == "read" {
			continue
		}
		if r, ok := writeStage(c); ok {
			stage(i, r)
			continue
		}
		op, dup, err := x.writeOp(c, s.ReturnValuesOnConditionCheckFailure)
		if err != nil {
			pe, ok := protocol.AsError(err)
			if !ok {
				return nil, err
			}
			if pe.Name() != "ValidationException" {
				return nil, memberError(i, err)
			}
			stage(i, protocol.CancellationReason{Code: txn.CodeValidationError, Message: pe.Message})
			continue
		}
		ps[i] = txn.Prepared{Op: op, Duplicate: dup, Where: tokenCondition(c, op), Written: written(c.plan)}
	}
	if staged {
		for i := range reasons {
			if reasons[i].Code == "" {
				reasons[i].Code = txn.CodeNone
			}
		}
		return nil, protocol.NewTransactionCanceledException(reasons)
	}
	if reads > 0 {
		return x.transactRead(ctx, in, comps)
	}
	token := ""
	if in.ClientRequestToken != nil {
		token = *in.ClientRequestToken
	}
	consumed, units, err := x.Txn.RunPrepared(ctx, ps, token, RequestHash(in), in.ReturnConsumedCapacity)
	if err != nil {
		return nil, err
	}
	out := &api.ExecuteTransactionOutput{Responses: []api.ItemResponse{}}
	for _, c := range consumed {
		if cc := engine.TransactionCapacity(c, in.ReturnConsumedCapacity, units); cc != nil {
			out.ConsumedCapacity = append(out.ConsumedCapacity, *cc)
		}
	}
	return out, nil
}

// Cancellation reasons of a member that does not fit its table (ExtendDB
// suite, measured on Amazon DynamoDB).
const (
	MsgKeySchema = types.MsgKeySchema
	MsgTxnBlank  = "ExecuteTransaction can not have empty statement."
)

// writeStage checks a write member against its table's key before anything
// runs: the key of an UPDATE or a DELETE, the key attributes of an INSERT
// item, a SET or REMOVE of a key attribute. ok when the member fails, with
// its cancellation reason.
func writeStage(c *compiled) (protocol.CancellationReason, bool) {
	ks, p := c.t.KeySchema, c.plan
	invalid := func(msg string) (protocol.CancellationReason, bool) {
		return protocol.CancellationReason{Code: txn.CodeValidationError, Message: "One or more parameter values were invalid: " + msg}, true
	}
	switch p.Kind {
	case partiql.StmtInsert:
		names := []string{ks.PartitionKey}
		if ks.HasSortKey() {
			names = append(names, ks.SortKey)
		}
		for _, n := range names {
			if _, ok := p.Item[n]; !ok {
				return invalid(sprintf("Missing the key %s in the item", n))
			}
		}
		for i := len(names) - 1; i >= 0; i-- {
			want := ks.PartitionKind
			if i == 1 {
				want = ks.SortKind
			}
			if v := p.Item[names[i]]; v.Kind != want {
				return invalid(sprintf("Type mismatch for key %s expected: %s actual: %s", names[i], want, v.Kind))
			}
		}
	case partiql.StmtUpdate, partiql.StmtDelete:
		if _, _, err := partiql.WriteKey(p.Cond, ks, false, p.Folded); err != nil {
			return protocol.CancellationReason{Code: txn.CodeValidationError, Message: MsgKeySchema}, true
		}
		if p.Update != nil {
			for _, a := range p.Update.Actions {
				if len(a.Path) == 1 && !a.Path[0].IsIndex && (a.Path[0].Name == ks.PartitionKey || (ks.HasSortKey() && a.Path[0].Name == ks.SortKey)) {
					return invalid(sprintf("Cannot update attribute %s. This attribute is part of the key", a.Path[0].Name))
				}
			}
		}
	}
	return protocol.CancellationReason{}, false
}

// isBlank reports whether a statement holds only whitespace (Java's
// Character.isWhitespace, as the service reads it).
func isBlank(s string) bool {
	for _, r := range s {
		if !partiql.IsJavaSpace(r) {
			return false
		}
	}
	return true
}

func isKeyTypeMessage(m string) bool {
	const p = "Key attribute's data type should match its data type in table's schema: Key "
	return len(m) > len(p) && m[:len(p)] == p
}

// transactRead runs a read-only ExecuteTransaction as TransactGetItems.
func (x *Executor) transactRead(ctx context.Context, in *api.ExecuteTransactionInput, comps []*compiled) (*api.ExecuteTransactionOutput, error) {
	gets := make([]api.TransactGetItem, len(comps))
	filters := make([]*partiql.Disjunct, len(comps))
	for i, c := range comps {
		key, d, ok, _ := pointKey(c)
		if !ok {
			return nil, memberError(i, validation(MsgTxnSelectKey))
		}
		name := c.t.Name
		g := &api.Get{TableName: &name, Key: key}
		// A member with a filter is projected after the filter (the
		// filter reads the whole item).
		if pe, names := projectionExpression(c.plan.Projection); pe != "" && d.Filter == nil {
			g.ProjectionExpression, g.ExpressionAttributeNames = &pe, names
		}
		gets[i] = api.TransactGetItem{Get: g}
		filters[i] = d
	}
	res, err := x.Txn.ReadPartiQL(ctx, &api.TransactGetItemsInput{TransactItems: gets, ReturnConsumedCapacity: in.ReturnConsumedCapacity})
	if err != nil {
		return nil, err
	}
	out := &api.ExecuteTransactionOutput{Responses: make([]api.ItemResponse, len(comps)), ConsumedCapacity: res.ConsumedCapacity}
	for i, r := range res.Responses {
		if r.Item != nil && (filters[i].Filter == nil || expr.Eval(filters[i].Filter, r.Item)) {
			out.Responses[i].Item = r.Item
			if filters[i].Filter != nil {
				out.Responses[i].Item = projectNested(r.Item, comps[i].plan.Projection)
			}
		}
	}
	return out, nil
}

// projectionExpression writes a SELECT list as a ProjectionExpression with
// a placeholder per name, so that TransactGetItems projects the items (and
// counts the projected sizes against its 4 MB response limit).
func projectionExpression(ps []partiql.Proj) (string, map[string]string) {
	if ps == nil {
		return "", nil
	}
	names := map[string]string{}
	ids := map[string]string{}
	var b strings.Builder
	for i, p := range ps {
		if i > 0 {
			b.WriteString(", ")
		}
		for j, e := range p.Path {
			if e.IsIndex {
				b.WriteString("[" + strconv.Itoa(e.Index) + "]")
				continue
			}
			if j > 0 {
				b.WriteByte('.')
			}
			id, ok := ids[e.Name]
			if !ok {
				id = "#p" + strconv.Itoa(len(ids))
				ids[e.Name] = id
				names[id] = e.Name
			}
			b.WriteString(id)
		}
	}
	return b.String(), names
}
