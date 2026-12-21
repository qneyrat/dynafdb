package fdbx

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/keys"
)

// FoundationDB error codes dynafdb reacts to.
const (
	CodeNotCommitted          = 1020 // not_committed: conflict, retryable
	CodeCommitUnknownResult   = 1021 // commit_unknown_result: may have committed
	CodeTransactionCancelled  = 1025 // transaction_cancelled
	CodeTransactionTimedOut   = 1031 // transaction_timed_out
	CodeAccessedUnreadable    = 1036 // accessed_unreadable
	CodeClusterVersionChanged = 1039 // cluster_version_changed: may have committed
	CodeTransactionTooLarge   = 2101 // transaction_too_large
)

// MaybeCommitted reports whether err is an FDB error after which the
// transaction may or may not have been committed.
func MaybeCommitted(err error) bool {
	var e fdb.Error
	if !errors.As(err, &e) {
		return false
	}
	return e.Code == CodeCommitUnknownResult || e.Code == CodeClusterVersionChanged
}

// IsCode reports whether err is (or wraps) the FDB error code.
func IsCode(err error, code int) bool {
	var e fdb.Error
	return errors.As(err, &e) && e.Code == code
}

// Marker makes a non-idempotent transaction safe to retry after
// commit_unknown_result (decision D11). The loop writes Key in the same
// transaction as the operation, with a value holding the commit time and
// Encode(result). After a "maybe committed" error, the next attempt first
// reads Key (a normal read, so a late commit of the first attempt conflicts
// with it): when present, the operation was applied and Decode(stored) is
// returned without running fn again.
//
// Key must be unique per request (a request ID generated once, outside the
// retry loop). Every attempt also adds a read conflict on Key, so the two
// attempts can never both commit.
type Marker[T any] struct {
	Key    []byte
	Encode func(T) ([]byte, error)
	Decode func([]byte) (T, error)
}

// MarkerValue builds the stored marker value: 8 bytes of big-endian Unix
// milliseconds, then payload. MarkerTime reads the time back (marker GC).
func MarkerValue(now time.Time, payload []byte) []byte {
	v := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint64(v, uint64(now.UnixMilli()))
	return append(v, payload...)
}

// MarkerTime returns the commit time stored in a marker value.
func MarkerTime(v []byte) (time.Time, bool) {
	if len(v) < 8 {
		return time.Time{}, false
	}
	return time.UnixMilli(int64(binary.BigEndian.Uint64(v))), true
}

// MarkerPayload returns the payload of a marker value.
func MarkerPayload(v []byte) []byte {
	if len(v) < 8 {
		return nil
	}
	return v[8:]
}

// A marker value larger than one FDB value (a response carrying a 400 KB
// item) is cut into keys.ChunkSize pieces: the first at Key, piece i at
// Key + keys.AppendUint(i). Key must end with a complete key component
// (keys.MarkerKey, a tuple), so that keys.ComponentRange(Key) holds exactly
// the pieces of one marker.
func writeMarker(tr fdb.Transaction, key, value []byte) {
	for i, c := range keys.SplitChunks(value) {
		k := key
		if i > 0 {
			k = keys.AppendUint(append([]byte(nil), key...), uint64(i))
		}
		tr.Set(fdb.Key(k), c)
	}
}

// ReadMarker reads a whole marker value (nil when absent) with a normal read.
func ReadMarker(tr fdb.ReadTransaction, key []byte) ([]byte, error) { return readMarker(tr, key) }

func readMarker(tr fdb.ReadTransaction, key []byte) ([]byte, error) {
	b, e := keys.ComponentRange(key)
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
	if err != nil || len(kvs) == 0 {
		return nil, err
	}
	if len(kvs) == 1 {
		return kvs[0].Value, nil
	}
	var out []byte
	for _, kv := range kvs {
		out = append(out, kv.Value...)
	}
	return out, nil
}

// MarkerRange returns the range holding every piece of the marker at key
// (to clear it).
func MarkerRange(key []byte) (begin, end []byte) { return keys.ComponentRange(key) }

// Run executes fn in a transaction and commits it, retrying on retryable
// FDB errors (conflicts, too old, ...). fn runs once per attempt and must
// rebuild all its state each time; it may use MustGet (FDB error panics are
// recovered). A non-FDB error returned by fn aborts without committing.
//
// Run does not protect against commit_unknown_result: a retry after it may
// apply fn twice. Use it for idempotent work (blind sets, reads, control
// plane writes guarded by their own reads) and RunIdempotent otherwise.
func Run[T any](ctx context.Context, d *DB, fn func(tr fdb.Transaction) (T, error)) (T, error) {
	return run(ctx, d, nil, fn)
}

// RunIdempotent is Run with an idempotency marker (see Marker).
func RunIdempotent[T any](ctx context.Context, d *DB, m Marker[T], fn func(tr fdb.Transaction) (T, error)) (T, error) {
	return run(ctx, d, &m, fn)
}

// Read executes fn in a transaction that is never committed, retrying on
// retryable errors. Use tr.Snapshot() inside fn for snapshot reads.
func Read[T any](ctx context.Context, d *DB, fn func(tr fdb.ReadTransaction) (T, error)) (T, error) {
	var zero T
	tr, err := newTx(d)
	if err != nil {
		return zero, err
	}
	stop := context.AfterFunc(ctx, tr.Cancel)
	defer stop()
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		ret, err := call(func() (T, error) { return fn(tr) })
		if err == nil {
			return ret, nil
		}
		if err := retry(ctx, tr, err); err != nil {
			return zero, err
		}
	}
}

func newTx(d *DB) (fdb.Transaction, error) {
	tr, err := d.FDB.CreateTransaction()
	if err != nil {
		return tr, fmt.Errorf("fdbx: create transaction: %w", err)
	}
	if err := setOptions(tr); err != nil {
		return tr, err
	}
	return tr, nil
}

// setOptions applies the per-transaction limits. From API 610 the timeout
// and the size limit survive OnError.
func setOptions(tr fdb.Transaction) error {
	if err := tr.Options().SetTimeout(TxTimeoutMillis); err != nil {
		return err
	}
	return tr.Options().SetSizeLimit(TxSizeLimit)
}

// call runs f and turns a panicked fdb.Error (MustGet) into an error.
func call[T any](f func() (T, error)) (ret T, err error) {
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(fdb.Error); ok {
				err = e
				return
			}
			panic(r)
		}
	}()
	return f()
}

// retry handles an attempt's error: nil means "try again".
func retry(ctx context.Context, tr fdb.Transaction, err error) error {
	var fe fdb.Error
	if !errors.As(err, &fe) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if oerr := tr.OnError(fe).Get(); oerr != nil {
		return err
	}
	return nil
}

func run[T any](ctx context.Context, d *DB, m *Marker[T], fn func(tr fdb.Transaction) (T, error)) (T, error) {
	var zero T
	tr, err := newTx(d)
	if err != nil {
		return zero, err
	}
	stop := context.AfterFunc(ctx, tr.Cancel)
	defer stop()
	maybe := false // a previous attempt may have committed
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		ret, fromMarker, err := attempt(d, tr, m, maybe, fn)
		if err == nil {
			if fromMarker && d.faults != nil {
				d.faults.MarkerHits.Add(1)
			}
			return ret, nil
		}
		if MaybeCommitted(err) {
			maybe = true
		}
		if err := retry(ctx, tr, err); err != nil {
			return zero, err
		}
	}
}

func attempt[T any](d *DB, tr fdb.Transaction, m *Marker[T], maybe bool, fn func(tr fdb.Transaction) (T, error)) (ret T, fromMarker bool, err error) {
	var zero T
	if m != nil {
		if maybe {
			v, err := readMarker(tr, m.Key)
			if err != nil {
				return zero, false, err
			}
			if v != nil {
				r, err := m.Decode(MarkerPayload(v))
				if err != nil {
					return zero, false, fmt.Errorf("fdbx: decode marker: %w", err)
				}
				return r, true, nil
			}
		}
		if err := tr.AddReadConflictKey(fdb.Key(m.Key)); err != nil {
			return zero, false, err
		}
	}
	ret, err = call(func() (T, error) { return fn(tr) })
	if err != nil {
		return zero, false, err
	}
	if m != nil {
		payload, err := m.Encode(ret)
		if err != nil {
			return zero, false, fmt.Errorf("fdbx: encode marker: %w", err)
		}
		writeMarker(tr, m.Key, MarkerValue(time.Now(), payload))
	}
	if err := commit(d, tr); err != nil {
		return zero, false, err
	}
	return ret, false, nil
}

func commit(d *DB, tr fdb.Transaction) error {
	f := d.faults
	if f != nil && f.take(&f.conflicts) {
		f.InjectedConflicts.Add(1)
		return fdb.Error{Code: CodeNotCommitted}
	}
	if err := tr.Commit().Get(); err != nil {
		return err
	}
	if f != nil {
		f.Commits.Add(1)
		if f.take(&f.unknown) {
			f.InjectedUnknown.Add(1)
			return fdb.Error{Code: CodeCommitUnknownResult}
		}
	}
	return nil
}

// Faults injects failures into the commits of one DB (tests only): an
// injected conflict fails the commit with not_committed without sending
// it; an injected unknown result really commits, then reports
// commit_unknown_result to the loop.
type Faults struct {
	conflicts atomic.Int64
	unknown   atomic.Int64

	// Counters, for assertions.
	Commits           atomic.Int64 // real successful commits
	InjectedConflicts atomic.Int64
	InjectedUnknown   atomic.Int64
	MarkerHits        atomic.Int64 // results answered from an idempotency marker
}

// ConflictNext makes the next n commits fail with not_committed.
func (f *Faults) ConflictNext(n int) { f.conflicts.Add(int64(n)) }

// UnknownNext makes the next n successful commits report
// commit_unknown_result.
func (f *Faults) UnknownNext(n int) { f.unknown.Add(int64(n)) }

func (f *Faults) take(c *atomic.Int64) bool {
	for {
		n := c.Load()
		if n <= 0 {
			return false
		}
		if c.CompareAndSwap(n, n-1) {
			return true
		}
	}
}
