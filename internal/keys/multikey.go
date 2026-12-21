// Entries of global secondary indexes whose key has several HASH or RANGE
// attributes (multi-attribute keys, up to 4 + 4).

package keys

import (
	"fmt"

	"github.com/qneyrat/dynafdb/internal/types"
)

// GSIMultiKey returns the GSI entry of item for an index whose key has the
// HASH attributes hash and the RANGE attributes rng, in key schema order:
//
//	('g', gsi, h32(h1..hn), h1..hn, r1..rm, pk, [sk])
//
// The HASH components are concatenated and hashed together (h32 of their
// encodings, back to back), then the RANGE components follow in schema
// order: entries sort by the HASH values, then lexicographically by the
// RANGE values, then by the table key. Every component is the ordered,
// self-delimiting encoding of package keys, so a prefix of the RANGE
// values is a key prefix. With one HASH attribute and at most one RANGE
// attribute the key is byte for byte GSIKey's. ok is false when the item
// lacks one of the index key attributes (sparse index).
func GSIMultiKey(tablePrefix []byte, gsi uint64, hash, rng []types.KeyAttr, tks types.KeySchema, item types.Item) (key []byte, ok bool, err error) {
	if len(hash) == 0 {
		return nil, false, fmt.Errorf("keys: GSI key schema without HASH attribute")
	}
	tk, err := encodeKey(tks, item)
	if err != nil {
		return nil, false, err
	}
	var hk, rk []byte
	for _, a := range hash {
		enc, present, err := attr(item, a.Name, a.Kind)
		if err != nil || !present {
			return nil, false, err
		}
		hk = append(hk, enc...)
	}
	for _, a := range rng {
		enc, present, err := attr(item, a.Name, a.Kind)
		if err != nil || !present {
			return nil, false, err
		}
		rk = append(rk, enc...)
	}
	out := gsiSpace(tablePrefix, gsi, 4+len(hk)+len(rk)+tk.len())
	out = appendHashed(out, hk)
	out = append(out, rk...)
	out = append(out, tk.pk...)
	return clip(append(out, tk.sk...)), true, nil
}

// MultiHash32 returns the partition hash of an index partition given by the
// values of every HASH attribute, in key schema order (the h32 of
// GSIMultiKey, used for parallel scan segments). For one value it is
// Hash32(AppendKeyValue(nil, v)).
func MultiHash32(hash []types.AV) (uint32, error) {
	enc, err := appendValues(nil, hash)
	if err != nil {
		return 0, err
	}
	return Hash32(enc), nil
}

func appendValues(dst []byte, vs []types.AV) ([]byte, error) {
	for _, v := range vs {
		var err error
		if dst, err = AppendKeyValue(dst, v); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// GSIMultiPrefix returns GSISpace + h32 + the HASH values + the leading
// RANGE values rangeEq: the prefix of every entry of one index partition
// whose first len(rangeEq) RANGE attributes equal rangeEq. hash holds the
// value of every HASH attribute, in key schema order. Read it with
// ComponentRange, or pass it to SortKeyRange for a condition on the next
// RANGE attribute. With one HASH value and no rangeEq it equals
// GSIPartitionPrefix.
func GSIMultiPrefix(tablePrefix []byte, gsi uint64, hash, rangeEq []types.AV) ([]byte, error) {
	if len(hash) == 0 {
		return nil, fmt.Errorf("keys: GSI partition without HASH value")
	}
	hk, err := appendValues(nil, hash)
	if err != nil {
		return nil, err
	}
	out := appendHashed(gsiSpace(tablePrefix, gsi, 4+len(hk)), hk)
	if out, err = appendValues(out, rangeEq); err != nil {
		return nil, err
	}
	return clip(out), nil
}

// DecodeGSIMultiKey decodes a GSIMultiKey into the index key attributes plus
// the table key attributes (the pointer to the base item). It checks the
// partition hash over the HASH components.
func DecodeGSIMultiKey(tablePrefix []byte, gsi uint64, hash, rng []types.KeyAttr, tks types.KeySchema, key []byte) (types.Item, error) {
	r := reader{b: key}
	r.prefix(GSISpace(tablePrefix, gsi))
	h := r.hash()
	item := types.Item{}
	var hk []byte
	for _, a := range hash {
		v, enc := r.value(a.Kind)
		item[a.Name] = v
		hk = append(hk, enc...)
	}
	if r.err == nil && Hash32(hk) != h {
		r.fail(corrupt("partition hash mismatch"))
	}
	for _, a := range rng {
		item[a.Name], _ = r.value(a.Kind)
	}
	r.tableKey(tks, item, false)
	if err := r.end(); err != nil {
		return nil, err
	}
	return item, nil
}
