package fdbx_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/keys"
)

func counterKey(d *fdbx.DB) fdb.Key { return d.Root.Pack(tuple.Tuple{"counter"}) }

func readCounter(t *testing.T, d *fdbx.DB) int {
	t.Helper()
	v, err := fdbx.Read(context.Background(), d, func(tr fdb.ReadTransaction) (int, error) {
		b, err := tr.Get(counterKey(d)).Get()
		if err != nil || b == nil {
			return 0, err
		}
		return strconv.Atoi(string(b))
	})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// increment is the non-idempotent operation: read, add one, write.
func increment(d *fdbx.DB) func(tr fdb.Transaction) (int, error) {
	return func(tr fdb.Transaction) (int, error) {
		b := tr.Get(counterKey(d)).MustGet()
		n := 0
		if b != nil {
			n, _ = strconv.Atoi(string(b))
		}
		n++
		tr.Set(counterKey(d), []byte(strconv.Itoa(n)))
		return n, nil
	}
}

func intMarker(key []byte) fdbx.Marker[int] {
	return fdbx.Marker[int]{
		Key:    key,
		Encode: func(n int) ([]byte, error) { return []byte(strconv.Itoa(n)), nil },
		Decode: func(b []byte) (int, error) { return strconv.Atoi(string(b)) },
	}
}

func TestRunCommits(t *testing.T) {
	d := fdbtest.Open(t)
	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		n, err := fdbx.Run(ctx, d, increment(d))
		if err != nil || n != i {
			t.Fatalf("run %d: %d, %v", i, n, err)
		}
	}
	if got := readCounter(t, d); got != 3 {
		t.Fatalf("counter %d", got)
	}
}

// Without a marker, an unknown result after a real commit applies twice:
// this is the bug D11 is about.
func TestRunUnknownResultWithoutMarkerDoubleApplies(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.UnknownNext(1)
	n, err := fdbx.Run(context.Background(), d, increment(d))
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || readCounter(t, d) != 2 || f.Commits.Load() != 2 {
		t.Fatalf("n=%d counter=%d commits=%d", n, readCounter(t, d), f.Commits.Load())
	}
}

func TestRunIdempotentUnknownResult(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	ctx := context.Background()
	f.UnknownNext(1)
	m := intMarker(d.Root.Pack(tuple.Tuple{"marker", "req-1"}))
	n, err := fdbx.RunIdempotent(ctx, d, m, increment(d))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || readCounter(t, d) != 1 {
		t.Fatalf("n=%d counter=%d", n, readCounter(t, d))
	}
	if f.InjectedUnknown.Load() != 1 || f.MarkerHits.Load() != 1 || f.Commits.Load() != 1 {
		t.Fatalf("unknown=%d hits=%d commits=%d", f.InjectedUnknown.Load(), f.MarkerHits.Load(), f.Commits.Load())
	}
	// The stored marker carries the response and a time.
	v, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(fdb.Key(m.Key)).Get() })
	if err != nil || string(fdbx.MarkerPayload(v)) != "1" {
		t.Fatalf("marker %q %v", v, err)
	}
	if _, ok := fdbx.MarkerTime(v); !ok {
		t.Fatal("marker time")
	}
}

func TestRunIdempotentConflicts(t *testing.T) {
	// Conflicts before commit: the operation runs again and applies once.
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	f.ConflictNext(2)
	n, err := fdbx.RunIdempotent(context.Background(), d, intMarker(d.Root.Pack(tuple.Tuple{"marker", "req-2"})), increment(d))
	if err != nil || n != 1 || readCounter(t, d) != 1 || f.InjectedConflicts.Load() != 2 {
		t.Fatalf("n=%d err=%v counter=%d", n, err, readCounter(t, d))
	}
}

func TestRunConcurrentConflicts(t *testing.T) {
	d := fdbtest.Open(t)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := fdbx.Run(context.Background(), d, increment(d)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := readCounter(t, d); got != 20 {
		t.Fatalf("counter %d", got)
	}
}

func TestRunApplicationErrorAborts(t *testing.T) {
	d := fdbtest.Open(t)
	boom := errors.New("boom")
	_, err := fdbx.Run(context.Background(), d, func(tr fdb.Transaction) (int, error) {
		tr.Set(counterKey(d), []byte("7"))
		return 0, boom
	})
	if !errors.Is(err, boom) || readCounter(t, d) != 0 {
		t.Fatalf("err=%v counter=%d", err, readCounter(t, d))
	}
}

func TestRunContextCancelled(t *testing.T) {
	d := fdbtest.Open(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fdbx.Run(ctx, d, increment(d)); !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
}

func TestMetadataVersion(t *testing.T) {
	d := fdbtest.Open(t)
	ctx := context.Background()
	before, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) { return fdbx.MetadataVersion(tr) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fdbx.Run(ctx, d, func(tr fdb.Transaction) (struct{}, error) {
		fdbx.BumpMetadataVersion(tr)
		return struct{}{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	after, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) { return fdbx.MetadataVersion(tr) })
	if err != nil || len(after) != 10 || string(after) == string(before) {
		t.Fatalf("before %x after %x err %v", before, after, err)
	}
	// Reading after a bump in the same transaction is refused.
	_, err = fdbx.Run(ctx, d, func(tr fdb.Transaction) ([]byte, error) {
		fdbx.BumpMetadataVersion(tr)
		return fdbx.MetadataVersion(tr)
	})
	if !fdbx.IsCode(err, fdbx.CodeAccessedUnreadable) {
		t.Fatalf("read after bump: %v", err)
	}
}

func TestVersionstampedKey(t *testing.T) {
	d := fdbtest.Open(t)
	ctx := context.Background()
	prefix := d.Root.Pack(tuple.Tuple{"t"})
	var commitVS fdb.FutureKey
	_, err := fdbx.Run(ctx, d, func(tr fdb.Transaction) (struct{}, error) {
		for uv := uint16(0); uv < 2; uv++ {
			k, off := keys.StreamKey(prefix, 1, 0, uv, 0)
			fdbx.SetVersionstampedKey(tr, k, off, []byte{byte(uv)})
		}
		commitVS = tr.GetVersionstamp()
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	vs10, err := commitVS.Get()
	if err != nil {
		t.Fatal(err)
	}
	b, e := keys.StreamShardRange(prefix, 1, 0)
	kvs, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) { return fdbx.ReadAll(tr, b, e) })
	if err != nil || len(kvs) != 2 {
		t.Fatalf("%d records, %v", len(kvs), err)
	}
	for i, kv := range kvs {
		_, _, vs, _, err := keys.DecodeStreamKey(prefix, kv.Key)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := fdbx.CompleteVersionstamp(vs10, uint16(i))
		if vs != want {
			t.Fatalf("record %d: %x, want %x", i, vs, want)
		}
	}
}

func TestCounter(t *testing.T) {
	d := fdbtest.Open(t)
	ctx := context.Background()
	k := d.Root.Pack(tuple.Tuple{"n"})
	for _, delta := range []int64{5, -7, 3} {
		if _, err := fdbx.Run(ctx, d, func(tr fdb.Transaction) (struct{}, error) {
			fdbx.AddInt64(tr, k, delta)
			return struct{}{}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	v, _ := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(k).Get() })
	if fdbx.DecodeInt64(v) != 1 {
		t.Fatalf("counter %d", fdbx.DecodeInt64(v))
	}
}

func TestRunIdempotentLargeMarker(t *testing.T) {
	d := fdbtest.Open(t)
	f := &fdbx.Faults{}
	d.SetFaults(f)
	ctx := context.Background()
	big := strings.Repeat("r", 250_000) // three FDB values
	m := fdbx.Marker[string]{
		Key:    d.Root.Pack(tuple.Tuple{"marker", "big"}),
		Encode: func(s string) ([]byte, error) { return []byte(s), nil },
		Decode: func(b []byte) (string, error) { return string(b), nil },
	}
	f.UnknownNext(1)
	calls := 0
	got, err := fdbx.RunIdempotent(ctx, d, m, func(tr fdb.Transaction) (string, error) {
		calls++
		return big, nil
	})
	if err != nil || got != big || calls != 1 || f.MarkerHits.Load() != 1 {
		t.Fatalf("len %d calls %d hits %d err %v", len(got), calls, f.MarkerHits.Load(), err)
	}
	v, err := fdbx.Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) { return fdbx.ReadMarker(tr, m.Key) })
	if err != nil || string(fdbx.MarkerPayload(v)) != big {
		t.Fatalf("stored marker %d bytes, %v", len(v), err)
	}
}
