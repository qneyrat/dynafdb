// Hashing of partition keys and byte-range helpers (Strinc, PrefixRange,
// ComponentRange).

package keys

import (
	"errors"
	"hash/fnv"
)

// Hash32 returns the stable 32-bit hash (FNV-1a) of an encoded partition key,
// that is the bytes produced by AppendKeyValue for the partition key value.
// It is part of the on-disk format and must never change.
func Hash32(encodedPartitionKey []byte) uint32 {
	h := fnv.New32a()
	h.Write(encodedPartitionKey)
	return h.Sum32()
}

// AppendHash32 appends h as 4 big-endian bytes.
func AppendHash32(dst []byte, h uint32) []byte {
	return append(dst, byte(h>>24), byte(h>>16), byte(h>>8), byte(h))
}

// ErrNoStrinc is returned by Strinc for an empty prefix or one made only of 0xFF.
var ErrNoStrinc = errors.New("keys: prefix is empty or all 0xFF")

// Strinc returns the first key that sorts after every key starting with
// prefix: trailing 0xFF bytes are removed and the last byte is incremented.
// The result is a fresh slice.
func Strinc(prefix []byte) ([]byte, error) {
	n := len(prefix)
	for n > 0 && prefix[n-1] == 0xFF {
		n--
	}
	if n == 0 {
		return nil, ErrNoStrinc
	}
	out := make([]byte, n)
	copy(out, prefix[:n])
	out[n-1]++
	return out, nil
}

// PrefixRange returns [prefix, Strinc(prefix)): every key that starts with
// the given bytes. Use it for raw prefixes (a table prefix, a subspace,
// begins_with). For a prefix that ends right after a terminated component
// (ItemPrefix, PartitionPrefix...), use ComponentRange: a string or binary
// that extends the last component (s+"\x00"...) also starts with the same bytes.
func PrefixRange(prefix []byte) (begin, end []byte, err error) {
	end, err = Strinc(prefix)
	if err != nil {
		return nil, nil, err
	}
	return clone(prefix), end, nil
}

// ComponentRange returns [prefix, prefix+0xFF): every key made of prefix
// followed by more components. prefix must end on a component boundary. Keys
// that extend the last escaped component instead (prefix followed by 0xFF) are
// excluded. The end is also the first key strictly after the prefix and its
// extensions, which serves ExclusiveStartKey in forward order.
func ComponentRange(prefix []byte) (begin, end []byte) {
	begin = clone(prefix)
	end = make([]byte, len(prefix)+1)
	copy(end, prefix)
	end[len(prefix)] = 0xFF
	return begin, end
}

// clip drops the spare capacity of b, so that appending to a returned
// prefix never overwrites another key built from it.
func clip(b []byte) []byte { return b[:len(b):len(b)] }

func clone(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// concat returns a fresh slice holding prefix followed by tag; it never writes
// into prefix's spare capacity.
func concat(prefix []byte, extra int, tag byte) []byte {
	out := make([]byte, len(prefix), len(prefix)+1+extra)
	copy(out, prefix)
	return append(out, tag)
}
