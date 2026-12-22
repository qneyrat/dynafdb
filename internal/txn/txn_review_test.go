package txn_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// putter rewrites item x in its own transaction during the first
// mutation it sees (when armed): the transaction being applied read x, so
// its commit conflicts and the next attempt sees the new x.
type putter struct {
	e     *env
	item  types.Item
	armed atomic.Bool
}

func (p *putter) Name() string { return "review-putter" }
func (p *putter) OnMutation(ctx context.Context, m *engine.Mutation) error {
	if p.armed.CompareAndSwap(true, false) {
		_, err := p.e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: p.item})
		return err
	}
	return nil
}

// Review: an error decided by a retried attempt (stored in the marker as
// storedError, then rebuilt by protocolError) must be the error the first
// attempt returns on the same state: type, message, status and
// CancellationReasons (with Item for ALL_OLD).
func TestReviewErrorAfterRetrySameAsFirstAttempt(t *testing.T) {
	ctx := context.Background()
	allOld := api.Ptr(api.ReturnValuesOnConditionCheckFailureAllOld)
	cases := []struct {
		name    string
		ok, bad types.Item // state where the request passes / fails
		in      *api.TransactWriteItemsInput
	}{
		{"cancel", nil, types.Item{"pk": types.S("x"), "s": types.S("str"), "v": types.N("1")},
			&api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
				{ConditionCheck: &api.ConditionCheck{TableName: api.Ptr("tta"), Key: key("x"), ConditionExpression: api.Ptr("attribute_not_exists(v)"), ReturnValuesOnConditionCheckFailure: allOld}},
				addN("tta", "c", 1),
			}}},
		{"validation", types.Item{"pk": types.S("x"), "s": types.N("1")}, types.Item{"pk": types.S("x"), "s": types.S("str")},
			&api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
				addN("tta", "c", 1),
				{Update: &api.Update{TableName: api.Ptr("tta"), Key: key("x"), UpdateExpression: api.Ptr("ADD s :d"), ExpressionAttributeValues: types.Values{":d": types.N("1")}}},
			}}},
	}
	render := func(err error) string {
		pe, ok := protocol.AsError(err)
		if !ok {
			return fmt.Sprintf("not a protocol error: %v", err)
		}
		b, _ := json.Marshal(map[string]any{"type": pe.Type, "name": pe.Name(), "msg": pe.Message, "status": pe.Status, "extra": pe.Extra})
		return string(b)
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, "tta")
			p := &putter{e: e, item: c.bad}
			e.eng.AddHook(p)
			set := func(it types.Item) {
				if it == nil {
					_, err := e.eng.DeleteItem(ctx, &api.DeleteItemInput{TableName: api.Ptr("tta"), Key: key("x")})
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("tta"), Item: it}); err != nil {
					t.Fatal(err)
				}
			}
			set(c.bad)
			_, err1 := e.x.TransactWriteItems(ctx, c.in, nil)
			if err1 == nil {
				t.Fatal("first: no error")
			}
			set(c.ok)
			f := &fdbx.Faults{}
			e.db.SetFaults(f)
			p.armed.Store(true)
			_, err2 := e.x.TransactWriteItems(ctx, c.in, nil)
			e.db.SetFaults(nil)
			if f.Commits.Load() != 2 {
				t.Fatalf("%d commits, want 2 (the putter, the failure record)", f.Commits.Load())
			}
			if n := e.getN(t, "tta", "c"); n != "" {
				t.Fatalf("applied: %s", n)
			}
			a, b := render(err1), render(err2)
			t.Logf("first attempt: %s", a)
			t.Logf("after retry  : %s", b)
			if a != b {
				t.Errorf("error differs after a retry")
			}
		})
	}
}
