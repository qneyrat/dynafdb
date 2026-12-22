package engine

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// TestGroupCommittedFencesLateCommit: an attempt of a group whose loop gave
// up (transaction_timed_out while committing) may still be in flight. Once
// groupCommitted has answered "not committed", that attempt must not land:
// the group goes to UnprocessedItems and the client's resend would apply it
// again, after the writes made since. A plain read of the marker let it
// land.
func TestGroupCommittedFencesLateCommit(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	prefix := db.Root.Sub("settle").Bytes()
	m := fdbx.Marker[[]capacity.Consumed]{
		Key:    keys.MarkerKey(prefix, []byte(MarkerID(time.Now()))),
		Encode: func(c []capacity.Consumed) ([]byte, error) { return json.Marshal(c) },
		Decode: func(b []byte) ([]capacity.Consumed, error) {
			var c []capacity.Consumed
			return c, json.Unmarshal(b, &c)
		},
	}
	item := fdb.Key(append(append([]byte(nil), prefix...), "item"...))

	// The abandoned attempt, as attempt builds it: a read conflict on the
	// marker key, the write and the marker, not committed yet.
	late, err := db.FDB.CreateTransaction()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := late.GetReadVersion().Get(); err != nil {
		t.Fatal(err)
	}
	if err := late.AddReadConflictKey(fdb.Key(m.Key)); err != nil {
		t.Fatal(err)
	}
	late.Set(item, []byte("late"))
	payload, _ := m.Encode([]capacity.Consumed{{}})
	late.Set(fdb.Key(m.Key), fdbx.MarkerValue(time.Now(), payload))

	if _, ok, err := groupCommitted(ctx, db, m); err != nil || ok {
		t.Fatalf("groupCommitted before the late commit: %v, %v", ok, err)
	}
	if err := late.Commit().Get(); !fdbx.IsCode(err, fdbx.CodeNotCommitted) {
		t.Fatalf("late commit after groupCommitted: %v, want not_committed", err)
	}
	v, err := fdbx.Read(ctx, db, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(item).Get() })
	if err != nil || v != nil {
		t.Fatalf("item after the fence: %q, %v", v, err)
	}
	// Asked again (a retry of the fence that had committed), still not
	// committed: the abandoned payload is not a group's answer.
	if _, ok, err := groupCommitted(ctx, db, m); err != nil || ok {
		t.Fatalf("groupCommitted again: %v, %v", ok, err)
	}

	// A group that did commit is found, with its capacity.
	m2 := m
	m2.Key = keys.MarkerKey(prefix, []byte(MarkerID(time.Now())))
	want := []capacity.Consumed{{}, {}}
	if _, err := fdbx.RunIdempotent(ctx, db, m2, func(fdb.Transaction) ([]capacity.Consumed, error) { return want, nil }); err != nil {
		t.Fatal(err)
	}
	c, ok, err := groupCommitted(ctx, db, m2)
	if err != nil || !ok || len(c) != 2 {
		t.Fatalf("committed group: %v, %v, %v", c, ok, err)
	}
}
