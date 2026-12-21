package fdbx

import (
	"encoding/binary"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/keys"
)

// MetadataVersionKey is FoundationDB's metadata version key. Its value
// changes (versionstamp) on every BumpMetadataVersion in the cluster.
// Reading it is free (it comes with the read version) and needs no option.
// Observed on 7.4.8: a plain Set is rejected (2000), reading it after
// bumping it in the same transaction fails (1036), and a non-snapshot read
// conflicts with any concurrent bump, so data-path transactions read it
// with Snapshot.
var MetadataVersionKey = fdb.Key("\xff/metadataVersion")

// BumpMetadataVersion changes the metadata version at commit. Do every read
// of MetadataVersionKey before calling it.
func BumpMetadataVersion(tr fdb.Transaction) {
	tr.SetVersionstampedValue(MetadataVersionKey, make([]byte, 14))
}

// MetadataVersion reads the metadata version with a snapshot read (no
// conflict with concurrent bumps).
func MetadataVersion(tr fdb.ReadTransaction) ([]byte, error) {
	return tr.Snapshot().Get(MetadataVersionKey).Get()
}

// SetVersionstampedKey writes value at key, whose 10 bytes at offset are a
// placeholder replaced at commit by the commit versionstamp (see
// keys.StreamKey). The 2 bytes after the placeholder are the user version.
func SetVersionstampedKey(tr fdb.Transaction, key []byte, offset int, value []byte) {
	tr.SetVersionstampedKey(fdb.Key(keys.AppendVersionstampOffset(append([]byte(nil), key...), offset)), value)
}

// IncompleteVersionstamp returns a 12-byte placeholder versionstamp with the
// given user version, as keys.StreamKey writes it.
func IncompleteVersionstamp(userVersion uint16) keys.Versionstamp {
	var vs keys.Versionstamp
	for i := 0; i < 10; i++ {
		vs[i] = 0xFF
	}
	binary.BigEndian.PutUint16(vs[10:], userVersion)
	return vs
}

// CompleteVersionstamp joins the 10-byte commit versionstamp (from
// Transaction.GetVersionstamp) and a user version.
func CompleteVersionstamp(commit []byte, userVersion uint16) (keys.Versionstamp, error) {
	var vs keys.Versionstamp
	if len(commit) != 10 {
		return vs, fmt.Errorf("fdbx: commit versionstamp of %d bytes", len(commit))
	}
	copy(vs[:10], commit)
	binary.BigEndian.PutUint16(vs[10:], userVersion)
	return vs, nil
}

// AddInt64 atomically adds delta to the little-endian counter at key
// (no conflict between concurrent adders).
func AddInt64(tr fdb.Transaction, key []byte, delta int64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(delta))
	tr.Add(fdb.Key(key), b[:])
}

// DecodeInt64 reads a counter written by AddInt64 (absent is 0).
func DecodeInt64(v []byte) int64 {
	if len(v) == 0 {
		return 0
	}
	var b [8]byte
	copy(b[:], v)
	return int64(binary.LittleEndian.Uint64(b[:]))
}

// ReadAll reads a whole range (small ranges only: catalog, jobs).
func ReadAll(tr fdb.ReadTransaction, begin, end []byte) ([]fdb.KeyValue, error) {
	return tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
}
