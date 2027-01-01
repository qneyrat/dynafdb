package exec_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// contend makes every commit conflict once the item pk is written: another
// client keeps winning that item until the request's retry budget is spent.
type contend struct {
	pk string
	f  *fdbx.Faults
	on atomic.Bool
}

func (*contend) Name() string { return "contend" }
func (c *contend) OnMutation(_ context.Context, m *engine.Mutation) error {
	if c.on.Load() && m.Key["pk"].S == c.pk {
		c.f.ConflictNext(1)
	}
	return nil
}

// The second statement of a BatchExecuteStatement loses every race until the
// retry budget is spent, after the first one committed. The answer must say
// which is which: a 5xx for the whole batch is sent again by every SDK, and
// the first statement would be applied twice.
func TestBatchStatementBudgetSpentAfterWrite(t *testing.T) {
	e := newEnv(t)
	f := &fdbx.Faults{}
	h := &contend{pk: "b", f: f}
	e.eng.AddHook(h)
	e.eng.DB.SetFaults(f)
	defer e.eng.DB.SetFaults(nil)
	type key struct {
		pk string
		sk int
	}
	inc := func(k key) api.BatchStatementRequest {
		return api.BatchStatementRequest{Statement: api.Ptr(fmt.Sprintf("UPDATE ptx SET v = v + 1 WHERE pk = '%s' AND sk = %d", k.pk, k.sk))}
	}
	v := func(k key) string {
		return e.exec(fmt.Sprintf("SELECT v FROM ptx WHERE pk = '%s' AND sk = %d", k.pk, k.sk))[0]["v"].N
	}
	run := func(stmts ...api.BatchStatementRequest) (*api.BatchExecuteStatementOutput, error) {
		h.on.Store(true)
		defer h.on.Store(false)
		ctx := fdbx.WithRetryDeadline(context.Background(), time.Now().Add(400*time.Millisecond))
		return e.x.BatchExecuteStatement(ctx, &api.BatchExecuteStatementInput{Statements: stmts})
	}
	a, b, c := key{"a", 1}, key{"b", 1}, key{"a", 2} // b is the contended one
	before := map[key]string{a: v(a), b: v(b), c: v(c)}
	out, err := run(inc(a), inc(b), inc(c))
	if err != nil {
		t.Fatalf("the whole batch failed after its first statement committed: %v", err)
	}
	for i, k := range []key{a, b, c} {
		r := out.Responses[i]
		if failed := r.Error != nil; failed != (i > 0) {
			t.Errorf("statement %d: error %+v", i, r.Error)
		} else if failed && *r.Error.Code != "InternalServerError" {
			t.Errorf("statement %d: code %s", i, *r.Error.Code)
		}
		if changed := v(k) != before[k]; changed != (r.Error == nil) {
			t.Errorf("statement %d: item %v from %s to %s, error %+v", i, k, before[k], v(k), r.Error)
		}
	}
	// Nothing written before it: the request fails, and can be sent again.
	var re *fdbx.RetryError
	if _, err := run(inc(b), inc(a)); !errors.As(err, &re) {
		t.Errorf("first statement out of budget: %v, want a RetryError", err)
	}
}

// Tokens shared by ExecuteTransaction and TransactWriteItems, under unknown
// results, timeouts and conflicts: one increment per token.
func TestSharedTokenUnderFaults(t *testing.T) {
	e := newEnv(t)
	f := &fdbx.Faults{}
	e.eng.DB.SetFaults(f)
	defer e.eng.DB.SetFaults(nil)
	ctx := context.Background()
	k := types.Item{"pk": types.S("a"), "sk": types.N("1")}
	const n = 200
	for i := range n {
		tok := fmt.Sprint("s", i)
		call := func(j int) error {
			if j%2 == 0 {
				_, err := transact(e, tok, "UPDATE ptx SET v = v + 1 WHERE pk = 'a' AND sk = 1")
				return err
			}
			_, err := e.x.Txn.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: &tok, TransactItems: []api.TransactWriteItem{
				{Update: &api.Update{TableName: api.Ptr("ptx"), Key: k, UpdateExpression: api.Ptr("SET v = v + :o"), ConditionExpression: api.Ptr("attribute_exists(pk)"),
					ExpressionAttributeValues: types.Values{":o": types.N("1")}}}}}, nil)
			return err
		}
		switch i % 5 {
		case 0:
			f.UnknownNext(1 + i%3)
		case 1:
			f.TimeoutAfterCommitNext(1)
		case 2:
			f.ConflictNext(1 + i%4)
		case 3:
			f.ConflictNext(1)
			f.UnknownNext(2)
			f.RestartNext(1)
		}
		errs := make(chan error, 4)
		for j := range 4 {
			go func() { errs <- call(i + j) }()
		}
		for range 4 {
			if err := <-errs; err != nil {
				if pe, ok := protocol.AsError(err); ok {
					t.Fatalf("token %s: %s", tok, pe.Name()+" "+pe.Message)
				}
				t.Fatalf("token %s: %v", tok, err)
			}
		}
	}
	if v := e.exec("SELECT v FROM ptx WHERE pk = 'a' AND sk = 1")[0]["v"].N; v != fmt.Sprint(n+1) {
		t.Fatalf("v = %s, want %d", v, n+1)
	}
}
