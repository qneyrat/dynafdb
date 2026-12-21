package streams_test

import (
	"context"
	"testing"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// Split replayed after commit_unknown_result (or a timeout while
// committing) doubles the shards once: 4, then 8, then 16 shards, not 32.
func TestSplitIdempotent(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 4, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("splitidem", "KEYS_ONLY")
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	f.UnknownNext(1)
	if err := e.svc.Split(context.Background(), "splitidem"); err != nil {
		t.Fatal(err)
	}
	f.TimeoutAfterCommitNext(1)
	if err := e.svc.Split(context.Background(), "splitidem"); err != nil {
		t.Fatal(err)
	}
	e.db.SetFaults(nil)
	if f.InjectedUnknown.Load() != 1 || f.InjectedTimeouts.Load() != 1 || f.MarkerHits.Load() != 2 {
		t.Fatalf("unknown %d timeouts %d marker hits %d", f.InjectedUnknown.Load(), f.InjectedTimeouts.Load(), f.MarkerHits.Load())
	}
	if shards := c.shards(arn, 3); len(shards) != 4+8+16 {
		t.Fatalf("%d shards, want 28", len(shards))
	}
}
