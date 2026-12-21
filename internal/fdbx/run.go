package fdbx

import (
	"encoding/binary"
	"errors"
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
