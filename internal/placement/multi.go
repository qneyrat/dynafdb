package placement

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/partiql/exec"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// part is the share of a request that goes to one cell.
type part struct {
	c    *cellRef
	keys []string // RequestItems keys, table names, or statement indexes (as text) of the cell
	idx  []int    // statement indexes (BatchExecuteStatement)
}

// groupNames groups table names by cell, in order of first appearance.
// skipUnbound leaves unbound names out (they name no existing table).
func (r *Router) groupNames(ctx context.Context, names []string, skipUnbound bool) ([]*part, error) {
	byCell := map[*cellRef]*part{}
	var parts []*part
	for _, k := range names {
		e, err := r.locate(ctx, tableOf(k))
		if err != nil {
			return nil, r.mapErr(err)
		}
		if e == nil && skipUnbound {
			continue
		}
		c, err := r.cellOf(e)
		if err != nil {
			return nil, err
		}
		p := byCell[c]
		if p == nil {
			p = &part{c: c}
			byCell[c] = p
			parts = append(parts, p)
		}
		p.keys = append(p.keys, k)
	}
	return parts, nil
}

// anyMoved reads the placement of names again; it reports whether one
// changed (the cache is updated).
func (r *Router) anyMoved(ctx context.Context, names []string) bool {
	moved := false
	seen := map[string]bool{}
	for _, k := range names {
		n := tableOf(k)
		if seen[n] {
			continue
		}
		seen[n] = true
		old, _ := r.cache.get(n)
		r.stats.Refreshes.Add(1)
		f, err := r.refresh(ctx, n)
		if err == nil && !same(old, f) {
			moved = true
		}
	}
	if moved {
		r.stats.Reroutes.Add(1)
	}
	return moved
}

// allExist reports whether every table of every part exists (active) in
// its cell.
func (r *Router) allExist(ctx context.Context, parts []*part) (bool, error) {
	for _, p := range parts {
		ok, err := fdbx.Read(ctx, p.c.srv.Catalog.DB(), func(tr fdb.ReadTransaction) (bool, error) {
			for _, k := range p.keys {
				t, err := p.c.srv.Catalog.Lookup(tr, tableOf(k))
				if err != nil {
					return false, err
				}
				if t == nil || !t.Active() {
					return false, nil
				}
			}
			return true, nil
		})
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// ---- BatchGetItem, BatchWriteItem

// batch routes BatchGetItem and BatchWriteItem. Tables of one cell: the
// request goes there untouched. Tables of several cells: the whole request
// first goes to the cell of the first table (sorted), which runs every
// check that does not need the other tables' schemas, in DynamoDB's order
// (names, key lists, duplicates, counts, mixed projections), and stops at
// the first table it does not hold. Then each cell validates its share
// (engine.WithValidateOnly) and, only when every share is valid, each
// share runs; the answers are merged. A share refused while others ran
// has all its items in Unprocessed* only when its error proves that none
// of them was applied (refusedShare); any other error of a BatchWriteItem
// share fails the whole request (UnprocessedItems are, for the client,
// requests not applied: its resend would undo the writes made since). A
// share whose handler panicked (it may have run) fails the whole request
// with InternalServerError, as a panic does on one cell.
func (r *Router) batch(ctx context.Context, req *protocol.Request) (any, error) {
	var top map[string]json.RawMessage
	var items map[string]json.RawMessage
	if json.Unmarshal(req.Body, &top) != nil || json.Unmarshal(top["RequestItems"], &items) != nil || len(items) == 0 {
		return r.dispatchDefault(ctx, req)
	}
	keys := make([]string, 0, len(items))
	for k := range items {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return tableOf(keys[i]) < tableOf(keys[j]) })
	deadline := time.Now().Add(r.budget())
	wait := 5 * time.Millisecond
	for round := 0; round < 3; round++ {
		parts, err := r.groupNames(ctx, keys, false)
		if err != nil {
			return nil, err
		}
		out, err := parts[0].c.srv.Dispatch(ctx, req)
		if err == nil || !isTableNotFound(err) {
			return out, err
		}
		if r.anyMoved(ctx, keys) {
			continue
		}
		if r.waitMoving(ctx, keys, false, &wait, deadline) {
			round-- // a move in progress: wait for it, within the budget
			continue
		}
		if len(parts) == 1 {
			return out, err
		}
		if ok, xerr := r.allExist(ctx, parts); xerr != nil || !ok {
			return out, err
		}
		return r.splitBatch(ctx, req, top, items, parts)
	}
	return nil, protocol.NewServiceUnavailable("")
}

func (r *Router) splitBatch(ctx context.Context, req *protocol.Request, top, items map[string]json.RawMessage, parts []*part) (any, error) {
	r.stats.Splits.Add(1)
	unprocessed := "UnprocessedItems"
	if req.Operation == "BatchGetItem" {
		unprocessed = "UnprocessedKeys"
	}
	subs := make([]*protocol.Request, len(parts))
	shares := make([]map[string]json.RawMessage, len(parts))
	for i, p := range parts {
		share := map[string]json.RawMessage{}
		for _, k := range p.keys {
			share[k] = items[k]
		}
		shares[i] = share
		body, err := withMember(top, "RequestItems", share)
		if err != nil {
			return nil, err
		}
		subs[i] = withBody(req, body)
	}
	vctx := engine.WithValidateOnly(ctx)
	_, verrs, err := r.parallel(vctx, parts, subs)
	if err != nil {
		return nil, err
	}
	for _, err := range verrs {
		if err != nil {
			return nil, err
		}
	}
	outs, errs, err := r.parallel(ctx, parts, subs)
	if err != nil {
		// A share panicked, maybe after it committed: not Unprocessed*.
		return nil, err
	}
	var bodies [][]byte
	var firstErr error
	for i := range parts {
		if errs[i] != nil && !refusedShare(req.Operation, errs[i]) {
			// Some of the share may have been applied (review C6).
			return nil, errs[i]
		}
	}
	for i := range parts {
		if errs[i] != nil {
			if firstErr == nil {
				firstErr = errs[i]
			}
			b, err := encodeNoEscape(map[string]any{unprocessed: shares[i]})
			if err != nil {
				return nil, err
			}
			bodies = append(bodies, b)
			continue
		}
		bodies = append(bodies, asBytes(outs[i]))
	}
	if firstErr != nil && len(bodies) == countErrs(errs) {
		return nil, firstErr // nothing ran anywhere
	}
	return mergeOutputs(bodies)
}

// refusedShare reports a share error of a split batch that proves nothing
// of the share was applied, so that the share can go to Unprocessed*.
// BatchGetItem: any error (a read; resending it loses nothing).
// BatchWriteItem: only a refusal before the first transaction group runs:
// throttling (the admission interceptor, or engine.gateWrites admitting
// nothing) and ResourceNotFoundException, which the engine answers only
// when no group committed (once one did, a table gone puts the rest in
// UnprocessedItems itself). Any other error may follow committed groups:
// a 5xx (a group of unknown outcome, a 500), or a client error of a later
// group (the engine answers it whatever committed before).
func refusedShare(op string, err error) bool {
	if op != "BatchWriteItem" {
		return true
	}
	pe, ok := protocol.AsError(err)
	if !ok {
		return false
	}
	switch pe.Name() {
	case "ThrottlingException", "ProvisionedThroughputExceededException", "RequestLimitExceeded", "ResourceNotFoundException":
		return true
	}
	return false
}

func countErrs(errs []error) int {
	n := 0
	for _, e := range errs {
		if e != nil {
			n++
		}
	}
	return n
}

// parallel dispatches subs[i] to parts[i].c concurrently. err is
// InternalServerError when a share's handler panicked (dispatchShare): the
// whole request fails then, since that share may have run.
func (r *Router) parallel(ctx context.Context, parts []*part, subs []*protocol.Request) (outs []any, errs []error, err error) {
	outs = make([]any, len(parts))
	errs = make([]error, len(parts))
	var panicked atomic.Bool
	var wg sync.WaitGroup
	for i := range parts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			outs[i], errs[i] = r.dispatchShare(ctx, parts[i].c, subs[i], &panicked)
		}(i)
	}
	wg.Wait()
	if panicked.Load() {
		return outs, errs, protocol.NewInternalServerError("")
	}
	return outs, errs, nil
}

// dispatchShare runs a share of a request in cell c on a goroutine of its
// own, where a panic of the handler would kill the process (the recover of
// protocol.Server covers the request's goroutine only): it is logged as the
// direct path logs it, panicked is set, and the share answers
// InternalServerError.
func (r *Router) dispatchShare(ctx context.Context, c *cellRef, req *protocol.Request, panicked *atomic.Bool) (out any, err error) {
	defer func() {
		if p := recover(); p != nil {
			panicked.Store(true)
			r.log.Error("panic serving request", "request_id", req.RequestID, "op", req.Operation, "cell", c.name,
				"panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			out, err = nil, protocol.NewInternalServerError("")
		}
	}()
	return c.srv.Dispatch(ctx, req)
}

// ---- TransactWriteItems, TransactGetItems, ExecuteTransaction

// MsgCrossCellTransaction prefixes the ValidationException of a
// transaction whose tables are in several cells (decision D16): one
// FoundationDB transaction cannot span two clusters. Not a DynamoDB
// message (DynamoDB has no such limit).
const MsgCrossCellTransaction = "Transaction request cannot include tables placed in different cells"

// transact routes the transactions. Tables of one cell (unbound names do
// not count: they name no table, the cell refuses them as usual): the
// request goes there. Tables of several cells: the request first goes to
// the cell of the first member's table, which answers its validation
// errors in DynamoDB's order and refuses at the first table it does not
// hold, before running anything; when every table really exists, the
// answer is ValidationException MsgCrossCellTransaction.
func (r *Router) transact(namesOf func(body []byte) ([]string, bool)) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (any, error) {
		names, ok := namesOf(req.Body)
		if !ok || len(names) == 0 {
			return r.dispatchDefault(ctx, req)
		}
		deadline := time.Now().Add(r.budget())
		wait := 5 * time.Millisecond
		for round := 0; round < 3; round++ {
			parts, err := r.groupNames(ctx, names, true)
			if err != nil {
				return nil, err
			}
			c := r.cells[0]
			if len(parts) > 0 {
				c = parts[0].c
			}
			out, err := c.srv.Dispatch(ctx, req)
			if err == nil {
				return out, nil
			}
			// A table that left the cell is a ResourceNotFoundException
			// (txn re-reads the descriptor), never a cancellation reason:
			// TransactionCanceledException is the transaction's real
			// answer (a failed condition, a conflict), not to be replayed.
			if !isTableNotFound(err) {
				return nil, err
			}
			if r.anyMoved(ctx, names) {
				continue
			}
			if r.waitMoving(ctx, names, false, &wait, deadline) {
				round-- // a move in progress: wait for it, within the budget
				continue
			}
			if len(parts) <= 1 {
				return nil, err
			}
			if ok, xerr := r.allExist(ctx, parts); xerr != nil || !ok {
				return nil, err
			}
			r.stats.CrossCell.Add(1)
			var where []string
			for _, p := range parts {
				where = append(where, strings.Join(tableNames(p.keys), ", ")+" (cell "+p.c.name+")")
			}
			return nil, protocol.NewValidationException(MsgCrossCellTransaction + ": " + strings.Join(where, "; "))
		}
		return nil, protocol.NewServiceUnavailable("")
	}
}

func tableNames(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = tableOf(k)
	}
	return out
}

// transactTables lists the tables of TransactItems members, in order,
// without duplicates.
func transactTables(body []byte) ([]string, bool) {
	var in struct {
		TransactItems []map[string]struct{ TableName *string }
	}
	if json.Unmarshal(body, &in) != nil && in.TransactItems == nil {
		return nil, false
	}
	var out []string
	seen := map[string]bool{}
	for _, it := range in.TransactItems {
		for _, m := range it {
			n := tableOf(str(m.TableName))
			if n != "" && !seen[n] {
				seen[n] = true
				out = append(out, n)
			}
		}
	}
	return out, true
}

// statementTable is the table a PartiQL statement names ("" when it does
// not parse: the default cell answers the syntax error).
func statementTable(s string) string {
	st, err := partiql.Parse(s)
	if err != nil || st == nil {
		return ""
	}
	return stmtTable(st)
}

func stmtTable(st *partiql.Statement) string {
	switch {
	case st.Select != nil && st.Select.From != nil:
		return st.Select.From.Table
	case st.Target != nil:
		return st.Target.Table
	}
	return ""
}

// transactionStatementTables lists the tables of ExecuteTransaction's
// statements.
func transactionStatementTables(body []byte) ([]string, bool) {
	var in struct {
		TransactStatements []struct{ Statement *string }
	}
	if json.Unmarshal(body, &in) != nil && in.TransactStatements == nil {
		return nil, false
	}
	var out []string
	seen := map[string]bool{}
	for _, s := range in.TransactStatements {
		n := statementTable(str(s.Statement))
		if n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out, true
}

// ---- BatchExecuteStatement

// batchStatements routes BatchExecuteStatement. Its statements are
// independent: the whole request runs in the cell of the first statement's
// table, which applies the request-wide checks (sizes, duplicates) and
// answers the statements of its tables; the statements of tables in other
// cells (answered ResourceNotFound there, without effect) run again in
// their cells, and the answers are put back in place. The rule that a
// batch is all reads or all writes spans cells: with several cells the
// router applies it first (statements that parse, on existing tables).
func (r *Router) batchStatements(ctx context.Context, req *protocol.Request) (any, error) {
	var top map[string]json.RawMessage
	var stmts []json.RawMessage
	if json.Unmarshal(req.Body, &top) != nil || json.Unmarshal(top["Statements"], &stmts) != nil || len(stmts) == 0 {
		return r.dispatchDefault(ctx, req)
	}
	tables := make([]string, len(stmts))
	kinds := make([]partiql.StmtKind, len(stmts))
	for i, raw := range stmts {
		var s struct{ Statement *string }
		_ = json.Unmarshal(raw, &s)
		if st, err := partiql.Parse(str(s.Statement)); err == nil && st != nil {
			tables[i], kinds[i] = stmtTable(st), st.Kind
		}
	}
	cellOfStmt := func(i int) (*cellRef, error) {
		if tables[i] == "" {
			return nil, nil
		}
		e, err := r.locate(ctx, tables[i])
		if err != nil || e == nil {
			return nil, r.mapErr(err)
		}
		return r.cellOf(e)
	}
	var primary *cellRef
	cells := map[*cellRef]bool{}
	for i := range stmts {
		c, err := cellOfStmt(i)
		if err != nil {
			return nil, err
		}
		if c == nil {
			continue
		}
		if primary == nil {
			primary = c
		}
		cells[c] = true
	}
	if primary == nil {
		primary = r.cells[0]
	}
	if len(cells) > 1 {
		if mixed, err := r.mixedBatch(ctx, tables, kinds); err != nil {
			return nil, err
		} else if mixed {
			return nil, protocol.NewValidationException(exec.MsgBatchMixed)
		}
	}
	out, err := primary.srv.Dispatch(ctx, req)
	if err != nil {
		return nil, err
	}
	var res map[string]json.RawMessage
	var resps []json.RawMessage
	if json.Unmarshal(asBytes(out), &res) != nil || json.Unmarshal(res["Responses"], &resps) != nil || len(resps) != len(stmts) {
		return out, nil
	}
	consumed := [][]byte{asBytes(out)}
	// Statements answered ResourceNotFound by the primary: those of
	// another cell's tables, and those whose placement moved (stale cache).
	var pending []int
	for i := range stmts {
		if tables[i] == "" || !notFoundStatement(resps[i]) {
			continue
		}
		c, err := cellOfStmt(i)
		if err != nil {
			return nil, err
		}
		if c != nil && c != primary || r.anyMoved(ctx, []string{tables[i]}) {
			pending = append(pending, i)
		}
	}
	for round := 0; round < 3 && len(pending) > 0; round++ {
		byCell := map[*cellRef][]int{}
		var order []*cellRef
		for _, i := range pending {
			c, err := cellOfStmt(i)
			if err != nil {
				return nil, err
			}
			if c == nil {
				continue
			}
			if byCell[c] == nil {
				order = append(order, c)
			}
			byCell[c] = append(byCell[c], i)
		}
		var next []int
		for _, c := range order {
			idx := byCell[c]
			sub := make([]json.RawMessage, len(idx))
			for j, i := range idx {
				sub[j] = stmts[i]
			}
			body, err := withMember(top, "Statements", sub)
			if err != nil {
				return nil, err
			}
			o2, e2 := c.srv.Dispatch(ctx, withBody(req, body))
			if e2 != nil {
				// The primary's statements already ran: a refusal of this
				// share (duplicate keys among its statements, throttling)
				// becomes the answer of each of its statements rather than
				// of the request. One cell would refuse the whole request
				// for duplicates (known difference, doc.go). exec answers
				// a client error only before it runs any statement (later
				// ones go in Responses); a server error (500, the 503 of a
				// spent retry budget) may follow writes of the share, so a
				// share of writes then fails the whole request, as on one
				// cell, rather than answering them as failed statements
				// the client would run again (review C6).
				pe, ok := protocol.AsError(e2)
				if !ok || pe.Status >= 500 && writesAmong(kinds, idx) {
					return nil, e2
				}
				for _, i := range idx {
					resps[i] = statementErrorJSON(pe)
				}
				continue
			}
			var r2 map[string]json.RawMessage
			var rs2 []json.RawMessage
			if json.Unmarshal(asBytes(o2), &r2) != nil || json.Unmarshal(r2["Responses"], &rs2) != nil || len(rs2) != len(idx) {
				return nil, protocol.NewInternalServerError("")
			}
			for j, i := range idx {
				resps[i] = rs2[j]
				if notFoundStatement(rs2[j]) && r.anyMoved(ctx, []string{tables[i]}) {
					next = append(next, i)
				}
			}
			consumed = append(consumed, asBytes(o2))
		}
		pending = next
	}
	merged, err := mergeOutputs(consumed)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(merged.([]byte), &m); err != nil {
		return nil, err
	}
	b, err := json.Marshal(resps)
	if err != nil {
		return nil, err
	}
	m["Responses"] = b
	return encodeNoEscape(m)
}

// writesAmong reports whether one of the statements idx is a write.
func writesAmong(kinds []partiql.StmtKind, idx []int) bool {
	for _, i := range idx {
		switch kinds[i] {
		case partiql.StmtInsert, partiql.StmtUpdate, partiql.StmtDelete:
			return true
		}
	}
	return false
}

// notFoundStatement reports a statement answered ResourceNotFound.
func notFoundStatement(raw json.RawMessage) bool {
	var s struct {
		Error *struct{ Code *string }
	}
	return json.Unmarshal(raw, &s) == nil && s.Error != nil && str(s.Error.Code) == "ResourceNotFound"
}

// mixedBatch applies BatchExecuteStatement's all reads or all writes rule
// across cells: statements that parse, on tables that exist.
func (r *Router) mixedBatch(ctx context.Context, tables []string, kinds []partiql.StmtKind) (bool, error) {
	reads, writes := false, false
	for i, n := range tables {
		if n == "" {
			continue
		}
		e, err := r.locate(ctx, n)
		if err != nil {
			return false, r.mapErr(err)
		}
		if e == nil {
			continue
		}
		c, err := r.cellOf(e)
		if err != nil {
			return false, err
		}
		ok, err := r.allExist(ctx, []*part{{c: c, keys: []string{n}}})
		if err != nil {
			return false, r.mapErr(err)
		}
		if !ok {
			continue
		}
		switch kinds[i] {
		case partiql.StmtSelect:
			reads = true
		case partiql.StmtInsert, partiql.StmtUpdate, partiql.StmtDelete:
			writes = true
		}
	}
	return reads && writes, nil
}

// ---- JSON helpers

func asBytes(out any) []byte {
	switch v := out.(type) {
	case []byte:
		return v
	case json.RawMessage:
		return v
	case nil:
		return []byte("{}")
	}
	b, _ := protocol.EncodeResult(out)
	return b
}

// withMember returns the top-level object top with member replaced by v.
func withMember(top map[string]json.RawMessage, member string, v any) ([]byte, error) {
	b, err := encodeNoEscape(v)
	if err != nil {
		return nil, err
	}
	c := make(map[string]json.RawMessage, len(top))
	for k, x := range top {
		c[k] = x
	}
	c[member] = b
	return encodeNoEscape(c)
}

// encodeNoEscape is json.Marshal without HTML escaping (the bodies are
// DynamoDB JSON, not HTML).
func encodeNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// mergeOutputs merges JSON objects member by member: objects are merged
// (keys of the first answer first), arrays concatenated, other values
// taken from the first answer that has them.
func mergeOutputs(bodies [][]byte) (any, error) {
	merged := map[string]json.RawMessage{}
	objs := map[string]map[string]json.RawMessage{}
	arrs := map[string][]json.RawMessage{}
	for _, b := range bodies {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(b, &m); err != nil {
			return nil, err
		}
		for k, v := range m {
			t := bytes.TrimLeft(v, " \t\r\n")
			switch {
			case len(t) > 0 && t[0] == '{':
				var o map[string]json.RawMessage
				if json.Unmarshal(v, &o) == nil {
					if objs[k] == nil {
						objs[k] = map[string]json.RawMessage{}
					}
					for kk, vv := range o {
						if _, dup := objs[k][kk]; !dup {
							objs[k][kk] = vv
						}
					}
					continue
				}
			case len(t) > 0 && t[0] == '[':
				var a []json.RawMessage
				if json.Unmarshal(v, &a) == nil {
					arrs[k] = append(arrs[k], a...)
					if arrs[k] == nil {
						arrs[k] = []json.RawMessage{}
					}
					continue
				}
			}
			if _, ok := merged[k]; !ok {
				merged[k] = v
			}
		}
	}
	for k, o := range objs {
		b, err := encodeNoEscape(o)
		if err != nil {
			return nil, err
		}
		merged[k] = b
	}
	for k, a := range arrs {
		b, err := encodeNoEscape(a)
		if err != nil {
			return nil, err
		}
		merged[k] = b
	}
	b, err := encodeNoEscape(merged)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// statementErrorJSON is the Error member of a BatchStatementResponse for a
// protocol error (the codes of partiql/exec's statementError).
func statementErrorJSON(pe *protocol.Error) json.RawMessage {
	code := "InternalServerError"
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
	}
	b, _ := encodeNoEscape(map[string]any{"Error": map[string]string{"Code": code, "Message": pe.Message}})
	return b
}
