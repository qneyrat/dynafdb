package placement_test

import (
	"context"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/placement"
)

// TestTransactCanceledDuringMove: a transaction cancelled for a real reason
// (a failed condition) while one of its tables is MOVING is answered at
// once, not replayed until the move ends: a write that makes the condition
// true meanwhile must not turn the refusal into a success.
func TestTransactCanceledDuringMove(t *testing.T) {
	c := newCells(t)
	_, url := c.router(t, placement.First{})
	must(t, url, "CreateTable", createBody("tc-a", false))
	must(t, url, "CreateTable", createBody("tc-b", false))
	must(t, url, "PutItem", map[string]any{"TableName": "tc-a", "Item": item("p", 1, "old")})
	// tc-b is marked MOVING (the move never ends during the test).
	if _, err := c.dir.Update(context.Background(), "tc-b", func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
		cur.State, cur.To = placement.StateMoving, "b"
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	// Another writer makes the condition true 300 ms later.
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		time.Sleep(300 * time.Millisecond)
		call(t, url, "PutItem", map[string]any{"TableName": "tc-a", "Item": item("p", 1, "new")})
	}()
	defer func() { <-wrote }()
	start := time.Now()
	st, m := call(t, url, "TransactWriteItems", map[string]any{"TransactItems": []any{
		map[string]any{"ConditionCheck": map[string]any{"TableName": "tc-a", "Key": key("p", 1),
			"ConditionExpression": "v = :v", "ExpressionAttributeValues": map[string]any{":v": map[string]any{"S": "new"}}}},
		map[string]any{"Put": map[string]any{"TableName": "tc-b", "Item": item("q", 1, "x")}},
	}})
	if st != 400 || errName(m) != "TransactionCanceledException" {
		t.Fatalf("TransactWriteItems: %d %v, want TransactionCanceledException", st, m)
	}
	if d := time.Since(start); d > 250*time.Millisecond {
		t.Fatalf("cancellation answered after %s: replayed while tc-b was MOVING", d)
	}
}
