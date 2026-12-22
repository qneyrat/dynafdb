package txn_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// heavyKey marks the context of a write rerun after PrepareLargeWrite.
type heavyKey struct{}

// heavyHook makes every mutation's transaction pass FoundationDB's size
// limit (110 values of 100 KB per item) unless the write runs
// with the context PrepareLargeWrite returned, as backup's journal does
// with the old images it wrote beforehand.
type heavyHook struct {
	root     interface{ Pack(tuple.Tuple) fdb.Key }
	lighten  bool // PrepareLargeWrite lightens the write
	prepared atomic.Int64
}

func (*heavyHook) Name() string { return "heavy" }

func (h *heavyHook) OnMutation(ctx context.Context, m *engine.Mutation) error {
	if ctx.Value(heavyKey{}) != nil {
		return nil
	}
	v := []byte(strings.Repeat("h", 100_000))
	for i := range 110 {
		m.Tx.Tr.Set(h.root.Pack(tuple.Tuple{"heavy", m.Key["pk"].S, i}), v)
	}
	return nil
}

func (h *heavyHook) PrepareLargeWrite(ctx context.Context, _ []engine.WriteTarget) (context.Context, bool, error) {
	h.prepared.Add(1)
	if !h.lighten {
		return ctx, false, nil
	}
	return context.WithValue(ctx, heavyKey{}, true), true, nil
}

// A TransactWriteItems too large for FoundationDB because of what a hook
// adds runs once more after engine.PrepareLargeWrite lightened it, and
// commits once; without a lightening hook it answers ValidationException
// and applies nothing. The too large attempt may be the first one (its
// commit refused) or a later one, after a conflict: that one commits the
// failure record alone (no earlier attempt can commit after it) before
// the rerun.
func TestTransactTooLargeRerun(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name     string
		lighten  bool
		conflict bool
	}{
		{"rerun", true, false},
		{"rerun-after-conflict", true, true},
		{"no-rerun", false, false},
		{"no-rerun-after-conflict", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, "tta")
			h := &heavyHook{root: e.db.Root, lighten: c.lighten}
			e.eng.AddHook(h)
			in := &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "a", 1), addN("tta", "b", 1)}}
			f := &fdbx.Faults{}
			e.db.SetFaults(f)
			if c.conflict {
				f.ConflictNext(1)
			}
			_, err := e.x.TransactWriteItems(ctx, in, nil)
			e.db.SetFaults(nil)
			if h.prepared.Load() != 1 {
				t.Fatalf("PrepareLargeWrite called %d times, want 1", h.prepared.Load())
			}
			// The failure record of a later attempt is one commit.
			commits := int64(0)
			if c.conflict {
				commits++
			}
			if c.lighten {
				commits++
				if err != nil {
					t.Fatal(err)
				}
				if a, b := e.getN(t, "tta", "a"), e.getN(t, "tta", "b"); a != "1" || b != "1" {
					t.Fatalf("a=%q b=%q, want 1 and 1", a, b)
				}
			} else {
				pe, ok := protocol.AsError(err)
				if !ok || pe.Name() != "ValidationException" || !strings.HasPrefix(pe.Message, "Transaction payload size cannot exceed 4MB. Payload Size: ") {
					t.Fatalf("got %v, want ValidationException (payload too large)", err)
				}
				if a, b := e.getN(t, "tta", "a"), e.getN(t, "tta", "b"); a != "" || b != "" {
					t.Fatalf("applied: a=%q b=%q", a, b)
				}
			}
			if got := f.Commits.Load(); got != commits {
				t.Fatalf("%d commits, want %d (conflicts %d)", got, commits, f.InjectedConflicts.Load())
			}
		})
	}
}
