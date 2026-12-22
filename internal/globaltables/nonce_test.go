package globaltables

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// TestNonceCache: a nonce is refused while its request could still be
// accepted (2*maxSkew), by every process of the region (the record is in
// the region's cell), then forgotten by the sweep.
func TestNonceCache(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	var mu sync.Mutex
	now := time.Unix(1_000_000, 0)
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	pod := func() *Service {
		cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-west-2", Account: "123456789012"})
		if err != nil {
			t.Fatal(err)
		}
		q, err := jobs.NewQueue(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		cat.Jobs = q
		s, err := New(Config{Region: "us-west-2", Account: "123456789012", Peers: map[string]string{"us-east-1": "http://unused"},
			Secret: []byte("0123456789abcdef-secret"), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: clock})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Attach(Regional, cat, jobs.NewRegistry()); err != nil {
			t.Fatal(err)
		}
		return s
	}
	p1, p2 := pod(), pod()
	use := func(s *Service, nonce string) bool {
		t.Helper()
		ok, err := s.nonces.record(ctx, s, "us-east-1", clock().Unix(), nonce)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	sec := clock().Unix()
	if !use(p1, "a") {
		t.Fatal("first use refused")
	}
	if ok, err := p1.nonces.record(ctx, p1, "us-east-1", sec, "a"); err != nil || ok {
		t.Fatalf("reuse accepted (%v)", err)
	}
	if ok, err := p2.nonces.record(ctx, p2, "us-east-1", sec, "a"); err != nil || ok {
		t.Fatalf("reuse on another process of the region accepted (%v)", err)
	}
	if !use(p1, "b") {
		t.Fatal("other nonce refused")
	}
	// Past 2*maxSkew (and the sweep interval), a request dated sec is out
	// of the window: the next record clears its keys.
	advance(2*maxSkew + 2*time.Minute)
	if !use(p1, "c") {
		t.Fatal("new nonce refused")
	}
	_, sp, _, err := p1.nonces.open(ctx, p1)
	if err != nil {
		t.Fatal(err)
	}
	kvs, err := db.FDB.ReadTransact(func(tr fdb.ReadTransaction) (any, error) {
		return tr.GetRange(fdb.KeyRange{Begin: sp.Pack(tuple.Tuple{sec}), End: sp.Pack(tuple.Tuple{sec + 1})}, fdb.RangeOptions{}).GetSliceWithError()
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(kvs.([]fdb.KeyValue)); n != 0 {
		t.Fatalf("%d expired nonces not swept", n)
	}
}
