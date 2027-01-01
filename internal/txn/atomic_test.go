package txn_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

// failAt fails the n-th mutation it sees with a client error, after
// lowering the transaction's size limit when shrink is set (a hook's guard
// so that the half-applied write cannot commit: the failure record must
// still commit, in a reset transaction).
type failAt struct {
	n      int64
	shrink bool
	seen   atomic.Int64
}

const msgHookFailed = "hook refused the write"

func (f *failAt) Name() string { return "fail-at" }
func (f *failAt) OnMutation(_ context.Context, m *engine.Mutation) error {
	if f.seen.Add(1) != f.n {
		return nil
	}
	if f.shrink {
		if err := m.Tx.Tr.Options().SetSizeLimit(32); err != nil {
			return err
		}
	}
	return protocol.NewValidationException(msgHookFailed)
}

// A client error raised by a mutation hook after some actions were applied,
// on an attempt after the first: the failure record is committed alone,
// without the writes applied before the error (they used to be committed
// with it). Attempt 1 applies both actions and its commit conflicts;
// attempt 2 applies the first one and the hook fails on the second.
func TestRetryHookErrorAppliesNothing(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		token   bool
		shrink  bool
		unknown bool // the failure record's commit reports commit_unknown_result
	}{
		{name: "anonymous"},
		{name: "token", token: true},
		{name: "size-limit", shrink: true},
		{name: "unknown-result", unknown: true},
		{name: "token-unknown-result", token: true, unknown: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, "tta")
			h := &failAt{n: 4, shrink: c.shrink}
			e.eng.AddHook(h)
			in := &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{addN("tta", "a", 1), addN("tta", "b", 1)}}
			if c.token {
				in.ClientRequestToken = api.Ptr("tok")
			}
			f := &fdbx.Faults{}
			e.db.SetFaults(f)
			f.ConflictNext(1)
			if c.unknown {
				f.UnknownNext(1)
			}
			_, err := e.x.TransactWriteItems(ctx, in, nil)
			e.db.SetFaults(nil)
			if !protocol.IsError(err, "ValidationException") || !strings.Contains(err.Error(), msgHookFailed) {
				t.Fatalf("got %v, want the hook's ValidationException", err)
			}
			if a, b := e.getN(t, "tta", "a"), e.getN(t, "tta", "b"); a != "" || b != "" {
				t.Fatalf("applied: a=%q b=%q", a, b)
			}
			if got := f.Commits.Load(); got != 1 {
				t.Fatalf("%d commits, want 1 (the failure record)", got)
			}
			if got := h.seen.Load(); got != 4 {
				t.Fatalf("%d mutations, want 4 (the failure record answers a later attempt)", got)
			}
			if c.unknown && f.MarkerHits.Load() != 1 {
				t.Fatalf("%d marker hits, want 1", f.MarkerHits.Load())
			}
			// The failure does not bind the token: the same request runs.
			h.n = 0
			if _, err := e.x.TransactWriteItems(ctx, in, nil); err != nil {
				t.Fatal(err)
			}
			if a := e.getN(t, "tta", "a"); a != "1" {
				t.Fatalf("a=%q after the second request, want 1", a)
			}
		})
	}
}

// A TransactWriteItems whose payload fits (3.8 MB) but whose transaction
// passes FoundationDB's 10 MB because of its stream records (old and new
// images of 380 KB items) answers ValidationException, not an internal
// error, and applies nothing; ExecuteTransaction too. The same writes on a
// table without stream commit.
func TestTransactTooLargeWithStream(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "plain")
	svc, err := streams.New(ctx, e.cat, streams.Config{})
	if err != nil {
		t.Fatal(err)
	}
	e.eng.AddHook(svc.Hook())
	e.cat.SetStreamHooks(svc.CatalogHooks())
	_, err = e.cat.CreateTable(ctx, &api.CreateTableInput{
		TableName:            api.Ptr("streamed"),
		AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
		KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}},
		BillingMode:          api.Ptr(api.BillingModePayPerRequest),
		StreamSpecification:  &api.StreamSpecification{StreamEnabled: api.Ptr(true), StreamViewType: api.Ptr(api.StreamViewTypeNewAndOldImages)},
	})
	if err != nil {
		t.Fatal(err)
	}
	const n, size = 10, 380_000
	item := func(i int, fill string) types.Item {
		return types.Item{"pk": types.S(fmt.Sprintf("k%02d", i)), "pad": types.S(strings.Repeat(fill, size))}
	}
	puts := func(table, fill string) *api.TransactWriteItemsInput {
		in := &api.TransactWriteItemsInput{}
		for i := range n {
			in.TransactItems = append(in.TransactItems, api.TransactWriteItem{Put: &api.Put{TableName: api.Ptr(table), Item: item(i, fill)}})
		}
		return in
	}
	for _, table := range []string{"plain", "streamed"} {
		for i := range n {
			if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr(table), Item: item(i, "x")}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := e.x.TransactWriteItems(ctx, puts("plain", "y"), nil); err != nil {
		t.Fatalf("without stream: %v", err)
	}
	_, err = e.x.TransactWriteItems(ctx, puts("streamed", "y"), nil)
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "ValidationException" || !strings.HasPrefix(pe.Message, "Transaction payload size cannot exceed 4MB. Payload Size: ") {
		t.Fatalf("TransactWriteItems: got %v, want ValidationException (payload too large)", err)
	}
	t.Logf("TransactWriteItems: %s", pe.Message)

	// Attempt 1 conflicts before its commit is tried; attempt 2, past the
	// limit, records the failure (one commit) rather than answering 500.
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.ConflictNext(1)
	_, err = e.x.TransactWriteItems(ctx, puts("streamed", "w"), nil)
	e.db.SetFaults(nil)
	if pe, ok := protocol.AsError(err); !ok || pe.Name() != "ValidationException" || !strings.HasPrefix(pe.Message, "Transaction payload size cannot exceed 4MB") {
		t.Fatalf("after a conflict: got %v, want ValidationException (payload too large)", err)
	}
	if f.InjectedConflicts.Load() != 1 || f.Commits.Load() != 1 {
		t.Fatalf("after a conflict: %d conflicts, %d commits, want 1 and 1 (the failure record)", f.InjectedConflicts.Load(), f.Commits.Load())
	}

	tb, err := e.eng.TableForRequest(ctx, api.Ptr("streamed"))
	if err != nil {
		t.Fatal(err)
	}
	var ps []txn.Prepared
	for i := range n {
		op, err := e.eng.PreparePut(tb, &api.PutItemInput{TableName: api.Ptr("streamed"), Item: item(i, "z")})
		if err != nil {
			t.Fatal(err)
		}
		ps = append(ps, txn.Prepared{Op: op})
	}
	_, _, err = e.x.RunPrepared(ctx, ps, "", []byte("h"), nil)
	if pe, ok := protocol.AsError(err); !ok || pe.Name() != "ValidationException" || !strings.HasPrefix(pe.Message, "Transaction payload size cannot exceed 4MB") {
		t.Fatalf("ExecuteTransaction: got %v, want ValidationException (payload too large)", err)
	}
	for i := range n {
		out, err := e.eng.GetItem(ctx, &api.GetItemInput{TableName: api.Ptr("streamed"), Key: key(fmt.Sprintf("k%02d", i))})
		if err != nil {
			t.Fatal(err)
		}
		if got := out.Item["pad"].S[:1]; got != "x" {
			t.Fatalf("item %d rewritten (%q)", i, got)
		}
	}
}
