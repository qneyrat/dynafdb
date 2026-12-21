// Table key layout (decision D7, plan §4.1): items, LSI, GSI, TTL index,
// idempotency markers and client request tokens, plus sort-key conditions.

package keys

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Subspace tags, one raw byte right after the table prefix.
const (
	TagItem   byte = 'i' // ('i', h32(pk), pk, [sk], chunk) -> chunk of the encoded item
	TagLSI    byte = 'l' // ('l', lsi, h32(pk), pk, lsk, sk) -> empty
	TagGSI    byte = 'g' // ('g', gsi, h32(gpk), gpk, [gsk], pk, [sk]) -> empty (pointer)
	TagTTL    byte = 'x' // ('x', bucket, expiry, pk, [sk]) -> empty
	TagStream byte = 's' // ('s', gen, shard, versionstamp, chunk) -> chunk of a stream record
	TagMarker byte = 'm' // ('m', requestID) -> idempotency marker (+ response, timestamp)
	TagToken  byte = 'k' // ('k', clientRequestToken) -> request hash + result
)

// ErrKeySchema is wrapped when an item's key attributes are missing or do not
// have the kind declared by the key schema.
var ErrKeySchema = errors.New("keys: key does not match the key schema")

// Space returns a fresh tablePrefix + tag.
func Space(tablePrefix []byte, tag byte) []byte { return clip(concat(tablePrefix, 0, tag)) }

// SpaceRange returns the range of every key of one subspace: [prefix+tag, prefix+tag+1).
func SpaceRange(tablePrefix []byte, tag byte) (begin, end []byte) {
	return Space(tablePrefix, tag), Space(tablePrefix, tag+1)
}

// ItemSpace returns tablePrefix + TagItem.
func ItemSpace(tablePrefix []byte) []byte { return Space(tablePrefix, TagItem) }

// LSISpace returns tablePrefix + TagLSI + lsi.
func LSISpace(tablePrefix []byte, lsi uint64) []byte { return clip(lsiSpace(tablePrefix, lsi, 0)) }

func lsiSpace(tablePrefix []byte, lsi uint64, extra int) []byte {
	return AppendUint(concat(tablePrefix, 9+extra, TagLSI), lsi)
}

// GSISpace returns tablePrefix + TagGSI + gsi.
func GSISpace(tablePrefix []byte, gsi uint64) []byte { return clip(gsiSpace(tablePrefix, gsi, 0)) }

func gsiSpace(tablePrefix []byte, gsi uint64, extra int) []byte {
	return AppendUint(concat(tablePrefix, 9+extra, TagGSI), gsi)
}

// attr returns the encoded value of attribute name, checking its kind.
// present is false when the attribute is absent.
func attr(item types.Item, name string, kind types.Kind) (enc []byte, present bool, err error) {
	v, ok := item[name]
	if !ok {
		return nil, false, nil
	}
	if v.Kind != kind {
		return nil, true, fmt.Errorf("%w: attribute %q is %s, want %s", ErrKeySchema, name, v.Kind, kind)
	}
	enc, err = AppendKeyValue(nil, v)
	return enc, true, err
}

func required(item types.Item, name string, kind types.Kind) ([]byte, error) {
	enc, ok, err := attr(item, name, kind)
	if err == nil && !ok {
		err = fmt.Errorf("%w: missing attribute %q", ErrKeySchema, name)
	}
	return enc, err
}

// encodedKey is the encoded primary key of an item under some key schema.
type encodedKey struct {
	pk, sk []byte // sk is nil without sort key
}

func encodeKey(ks types.KeySchema, item types.Item) (encodedKey, error) {
	var k encodedKey
	var err error
	if k.pk, err = required(item, ks.PartitionKey, ks.PartitionKind); err != nil {
		return k, err
	}
	if ks.HasSortKey() {
		if k.sk, err = required(item, ks.SortKey, ks.SortKind); err != nil {
			return k, err
		}
	}
	return k, nil
}

func (k encodedKey) len() int { return len(k.pk) + len(k.sk) }

// appendHashed appends h32(pk) then pk.
func appendHashed(dst, pk []byte) []byte {
	dst = AppendHash32(dst, Hash32(pk))
	return append(dst, pk...)
}

// PartitionPrefix returns ItemSpace + h32(pk) + pk: the common prefix of every
// item of one partition. Pass it to SortKeyRange for key conditions on the sort key.
func PartitionPrefix(tablePrefix []byte, pk types.AV) ([]byte, error) {
	enc, err := AppendKeyValue(nil, pk)
	if err != nil {
		return nil, err
	}
	return clip(appendHashed(concat(tablePrefix, 4+len(enc), TagItem), enc)), nil
}

// PartitionRange returns the range holding every item of partition pk (Query
// without sort-key condition).
func PartitionRange(tablePrefix []byte, pk types.AV) (begin, end []byte, err error) {
	p, err := PartitionPrefix(tablePrefix, pk)
	if err != nil {
		return nil, nil, err
	}
	begin, end = ComponentRange(p)
	return begin, end, nil
}

// ItemPrefix returns the key of an item without its chunk number: every chunk
// key of the item starts with it. Read an item with ItemRange, not with
// PrefixRange(ItemPrefix): see ComponentRange. Attributes of key other than
// the key schema's are ignored, so a whole item may be passed.
func ItemPrefix(tablePrefix []byte, ks types.KeySchema, key types.Item) ([]byte, error) {
	p, err := itemPrefix(tablePrefix, ks, key)
	return clip(p), err
}

// itemPrefix is ItemPrefix with room left for the chunk number.
func itemPrefix(tablePrefix []byte, ks types.KeySchema, key types.Item) ([]byte, error) {
	k, err := encodeKey(ks, key)
	if err != nil {
		return nil, err
	}
	out := appendHashed(concat(tablePrefix, 4+k.len()+9, TagItem), k.pk)
	return append(out, k.sk...), nil
}

// ItemRange returns the range holding exactly the chunks of one item. Its end
// is also where a forward read resumes after this item (ExclusiveStartKey) and
// its begin where a backward read resumes.
func ItemRange(tablePrefix []byte, ks types.KeySchema, key types.Item) (begin, end []byte, err error) {
	p, err := ItemPrefix(tablePrefix, ks, key)
	if err != nil {
		return nil, nil, err
	}
	begin, end = ComponentRange(p)
	return begin, end, nil
}

// ItemKey returns the key of chunk number chunk (0-based) of an item.
func ItemKey(tablePrefix []byte, ks types.KeySchema, key types.Item, chunk int) ([]byte, error) {
	if chunk < 0 {
		return nil, fmt.Errorf("keys: negative chunk %d", chunk)
	}
	p, err := itemPrefix(tablePrefix, ks, key)
	if err != nil {
		return nil, err
	}
	return clip(AppendUint(p, uint64(chunk))), nil
}

// reader decodes a key component by component, keeping the first error.
type reader struct {
	b   []byte
	err error
}

func (r *reader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *reader) prefix(p []byte) {
	if r.err != nil {
		return
	}
	if !bytes.HasPrefix(r.b, p) {
		r.fail(corrupt("key outside of the expected subspace"))
		return
	}
	r.b = r.b[len(p):]
}

func (r *reader) hash() uint32 {
	if r.err != nil {
		return 0
	}
	if len(r.b) < 4 {
		r.fail(corrupt("hash truncated"))
		return 0
	}
	h := uint32(r.b[0])<<24 | uint32(r.b[1])<<16 | uint32(r.b[2])<<8 | uint32(r.b[3])
	r.b = r.b[4:]
	return h
}

// value decodes one key value of the given kind and returns it with its encoding.
func (r *reader) value(kind types.Kind) (types.AV, []byte) {
	if r.err != nil {
		return types.AV{}, nil
	}
	v, n, err := DecodeKeyValue(r.b)
	if err != nil {
		r.fail(err)
		return types.AV{}, nil
	}
	if v.Kind != kind {
		r.fail(corrupt("key value is %s, want %s", v.Kind, kind))
		return types.AV{}, nil
	}
	enc := r.b[:n]
	r.b = r.b[n:]
	return v, enc
}

// hashedValue decodes h32 then a value and checks the hash.
func (r *reader) hashedValue(kind types.Kind) types.AV {
	h := r.hash()
	v, enc := r.value(kind)
	if r.err == nil && Hash32(enc) != h {
		r.fail(corrupt("partition hash mismatch"))
	}
	return v
}

func (r *reader) uint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n, err := DecodeUint(r.b)
	if err != nil {
		r.fail(err)
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) chunk() int {
	v := r.uint()
	if r.err == nil && v > uint64(maxInt) {
		r.fail(corrupt("chunk number overflows int"))
	}
	return int(v)
}

const maxInt = int(^uint(0) >> 1)

func (r *reader) end() error {
	if r.err == nil && len(r.b) != 0 {
		r.fail(corrupt("%d trailing bytes", len(r.b)))
	}
	return r.err
}

// tableKey decodes pk and, when the schema has one, sk into item.
func (r *reader) tableKey(ks types.KeySchema, item types.Item, hashed bool) {
	if hashed {
		item[ks.PartitionKey] = r.hashedValue(ks.PartitionKind)
	} else {
		item[ks.PartitionKey], _ = r.value(ks.PartitionKind)
	}
	if ks.HasSortKey() {
		item[ks.SortKey], _ = r.value(ks.SortKind)
	}
}

// DecodeItemKey decodes an ItemKey: it returns the primary key attributes and
// the chunk number.
func DecodeItemKey(tablePrefix []byte, ks types.KeySchema, key []byte) (types.Item, int, error) {
	r := reader{b: key}
	r.prefix(tablePrefix)
	r.prefix([]byte{TagItem})
	item := types.Item{}
	r.tableKey(ks, item, true)
	chunk := r.chunk()
	if err := r.end(); err != nil {
		return nil, 0, err
	}
	return item, chunk, nil
}

// LSIPartitionPrefix returns LSISpace + h32(pk) + pk, the prefix of the
// entries of one partition in a local secondary index (see SortKeyRange).
func LSIPartitionPrefix(tablePrefix []byte, lsi uint64, pk types.AV) ([]byte, error) {
	enc, err := AppendKeyValue(nil, pk)
	if err != nil {
		return nil, err
	}
	return clip(appendHashed(lsiSpace(tablePrefix, lsi, 4+len(enc)), enc)), nil
}

// LSIPartitionRange returns the range of the entries of partition pk in an LSI.
func LSIPartitionRange(tablePrefix []byte, lsi uint64, pk types.AV) (begin, end []byte, err error) {
	p, err := LSIPartitionPrefix(tablePrefix, lsi, pk)
	if err != nil {
		return nil, nil, err
	}
	begin, end = ComponentRange(p)
	return begin, end, nil
}

// LSIKey returns the LSI entry of item: ('l', lsi, h32(pk), pk, lsk, sk).
// lks is the index key schema (same partition key as tks, its own sort key),
// tks the table key schema, which has a sort key. ok is false when the item
// does not carry the index sort key (sparse index): no entry.
func LSIKey(tablePrefix []byte, lsi uint64, lks, tks types.KeySchema, item types.Item) (key []byte, ok bool, err error) {
	if !lks.HasSortKey() || lks.PartitionKey != tks.PartitionKey {
		return nil, false, fmt.Errorf("keys: invalid LSI key schema %+v for table %+v", lks, tks)
	}
	tk, err := encodeKey(tks, item)
	if err != nil {
		return nil, false, err
	}
	lsk, ok, err := attr(item, lks.SortKey, lks.SortKind)
	if err != nil || !ok {
		return nil, false, err
	}
	out := lsiSpace(tablePrefix, lsi, 4+tk.len()+len(lsk))
	out = appendHashed(out, tk.pk)
	out = append(out, lsk...)
	return clip(append(out, tk.sk...)), true, nil
}

// DecodeLSIKey decodes an LSIKey into the table key attributes plus the index
// sort key attribute.
func DecodeLSIKey(tablePrefix []byte, lsi uint64, lks, tks types.KeySchema, key []byte) (types.Item, error) {
	r := reader{b: key}
	r.prefix(LSISpace(tablePrefix, lsi))
	item := types.Item{}
	item[tks.PartitionKey] = r.hashedValue(tks.PartitionKind)
	item[lks.SortKey], _ = r.value(lks.SortKind)
	if tks.HasSortKey() {
		item[tks.SortKey], _ = r.value(tks.SortKind)
	}
	if err := r.end(); err != nil {
		return nil, err
	}
	return item, nil
}

// GSIPartitionPrefix returns GSISpace + h32(gpk) + gpk, the prefix of the
// entries of one index partition (see SortKeyRange).
func GSIPartitionPrefix(tablePrefix []byte, gsi uint64, gpk types.AV) ([]byte, error) {
	enc, err := AppendKeyValue(nil, gpk)
	if err != nil {
		return nil, err
	}
	return clip(appendHashed(gsiSpace(tablePrefix, gsi, 4+len(enc)), enc)), nil
}

// GSIPartitionRange returns the range of the entries of index partition gpk.
func GSIPartitionRange(tablePrefix []byte, gsi uint64, gpk types.AV) (begin, end []byte, err error) {
	p, err := GSIPartitionPrefix(tablePrefix, gsi, gpk)
	if err != nil {
		return nil, nil, err
	}
	begin, end = ComponentRange(p)
	return begin, end, nil
}

// GSIKey returns the GSI entry (a pointer to the base item) of item:
// ('g', gsi, h32(gpk), gpk, [gsk], pk, [sk]). gks is the index key schema, tks
// the table's. ok is false when the item lacks an index key attribute
// (sparse index): no entry.
func GSIKey(tablePrefix []byte, gsi uint64, gks, tks types.KeySchema, item types.Item) (key []byte, ok bool, err error) {
	tk, err := encodeKey(tks, item)
	if err != nil {
		return nil, false, err
	}
	gpk, ok, err := attr(item, gks.PartitionKey, gks.PartitionKind)
	if err != nil || !ok {
		return nil, false, err
	}
	var gsk []byte
	if gks.HasSortKey() {
		gsk, ok, err = attr(item, gks.SortKey, gks.SortKind)
		if err != nil || !ok {
			return nil, false, err
		}
	}
	out := gsiSpace(tablePrefix, gsi, 4+len(gpk)+len(gsk)+tk.len())
	out = appendHashed(out, gpk)
	out = append(out, gsk...)
	out = append(out, tk.pk...)
	return clip(append(out, tk.sk...)), true, nil
}

// DecodeGSIKey decodes a GSIKey into the index key attributes plus the table
// key attributes (the pointer to the base item).
func DecodeGSIKey(tablePrefix []byte, gsi uint64, gks, tks types.KeySchema, key []byte) (types.Item, error) {
	r := reader{b: key}
	r.prefix(GSISpace(tablePrefix, gsi))
	item := types.Item{}
	r.tableKey(gks, item, true)
	r.tableKey(tks, item, false)
	if err := r.end(); err != nil {
		return nil, err
	}
	return item, nil
}

// SortOp is a key condition operator on the sort key.
type SortOp uint8

const (
	SortEQ         SortOp = iota + 1 // sk = v
	SortLT                           // sk < v
	SortLE                           // sk <= v
	SortGT                           // sk > v
	SortGE                           // sk >= v
	SortBetween                      // v <= sk <= v2
	SortBeginsWith                   // begins_with(sk, v), S or B only
)

// SortKeyRange returns the range of the entries of one partition whose sort
// key satisfies op. partitionPrefix comes from PartitionPrefix,
// LSIPartitionPrefix or GSIPartitionPrefix (the index must have a sort key).
// v2 is only used by SortBetween. An inverted BETWEEN yields an empty range
// (begin == end); DynamoDB rejects it before this point.
func SortKeyRange(partitionPrefix []byte, op SortOp, v, v2 types.AV) (begin, end []byte, err error) {
	begin, end, err = sortKeyRange(partitionPrefix, op, v, v2)
	return clip(begin), clip(end), err
}

func sortKeyRange(partitionPrefix []byte, op SortOp, v, v2 types.AV) (begin, end []byte, err error) {
	p := partitionPrefix
	with := func(av types.AV) ([]byte, error) {
		return AppendKeyValue(clone(p), av)
	}
	after := func(b []byte) []byte { _, e := ComponentRange(b); return e }
	switch op {
	case SortEQ:
		k, err := with(v)
		if err != nil {
			return nil, nil, err
		}
		begin, end = ComponentRange(k)
		return begin, end, nil
	case SortLT, SortLE:
		k, err := with(v)
		if err != nil {
			return nil, nil, err
		}
		if op == SortLE {
			k = after(k)
		}
		return clone(p), k, nil
	case SortGT, SortGE:
		k, err := with(v)
		if err != nil {
			return nil, nil, err
		}
		if op == SortGT {
			k = after(k)
		}
		return k, after(p), nil
	case SortBetween:
		lo, err := with(v)
		if err != nil {
			return nil, nil, err
		}
		hi, err := with(v2)
		if err != nil {
			return nil, nil, err
		}
		hi = after(hi)
		if bytes.Compare(lo, hi) > 0 {
			hi = lo
		}
		return lo, hi, nil
	case SortBeginsWith:
		var k []byte
		switch v.Kind {
		case types.KindS:
			k = AppendSPrefix(clone(p), v.S)
		case types.KindB:
			k = AppendBPrefix(clone(p), v.B)
		default:
			return nil, nil, fmt.Errorf("keys: begins_with on %s", v.Kind)
		}
		return PrefixRange(k)
	}
	return nil, nil, fmt.Errorf("keys: unknown sort operator %d", op)
}

// TTLBuckets is the number of TTL index buckets per table. The bucket of an
// item is h32(pk) % TTLBuckets; it is part of the on-disk format.
const TTLBuckets = 64

// TTLBucket returns the TTL bucket of a partition hash.
func TTLBucket(h32 uint32) uint64 { return uint64(h32 % TTLBuckets) }

func ttlBucketPrefix(tablePrefix []byte, bucket uint64) []byte {
	return AppendUint(concat(tablePrefix, 18, TagTTL), bucket)
}

// TTLKey returns the TTL index entry of an item: ('x', bucket, expiry, pk,
// [sk]). expiry is in seconds since the Unix epoch; the bucket comes from the
// partition key hash.
func TTLKey(tablePrefix []byte, ks types.KeySchema, key types.Item, expiry uint64) ([]byte, error) {
	k, err := encodeKey(ks, key)
	if err != nil {
		return nil, err
	}
	out := ttlBucketPrefix(tablePrefix, TTLBucket(Hash32(k.pk)))
	out = AppendUint(out, expiry)
	out = append(out, k.pk...)
	return clip(append(out, k.sk...)), nil
}

// TTLBucketRange returns the range of every TTL entry of one bucket.
func TTLBucketRange(tablePrefix []byte, bucket uint64) (begin, end []byte) {
	return ComponentRange(ttlBucketPrefix(tablePrefix, bucket))
}

// TTLExpiredRange returns the range of the TTL entries of one bucket whose
// expiry is <= now.
func TTLExpiredRange(tablePrefix []byte, bucket, now uint64) (begin, end []byte) {
	p := ttlBucketPrefix(tablePrefix, bucket)
	begin, end = ComponentRange(p)
	if now < ^uint64(0) {
		end = clip(AppendUint(p, now+1))
	}
	return begin, end
}

// DecodeTTLKey decodes a TTLKey.
func DecodeTTLKey(tablePrefix []byte, ks types.KeySchema, key []byte) (bucket, expiry uint64, item types.Item, err error) {
	r := reader{b: key}
	r.prefix(tablePrefix)
	r.prefix([]byte{TagTTL})
	bucket = r.uint()
	expiry = r.uint()
	item = types.Item{}
	r.tableKey(ks, item, false)
	if err := r.end(); err != nil {
		return 0, 0, nil, err
	}
	return bucket, expiry, item, nil
}

// MarkerKey returns the idempotency marker key of a request: ('m', requestID).
func MarkerKey(tablePrefix []byte, requestID []byte) []byte {
	return clip(AppendB(concat(tablePrefix, len(requestID)+8, TagMarker), requestID))
}

// DecodeMarkerKey returns the request ID of a MarkerKey.
func DecodeMarkerKey(tablePrefix []byte, key []byte) ([]byte, error) {
	r := reader{b: key}
	r.prefix(tablePrefix)
	r.prefix([]byte{TagMarker})
	v, _ := r.value(types.KindB)
	if err := r.end(); err != nil {
		return nil, err
	}
	return v.B, nil
}

// TokenKey returns the key of a ClientRequestToken: ('k', token).
func TokenKey(tablePrefix []byte, token string) []byte {
	return clip(AppendS(concat(tablePrefix, len(token)+8, TagToken), token))
}

// DecodeTokenKey returns the token of a TokenKey.
func DecodeTokenKey(tablePrefix []byte, key []byte) (string, error) {
	r := reader{b: key}
	r.prefix(tablePrefix)
	r.prefix([]byte{TagToken})
	v, _ := r.value(types.KindS)
	if err := r.end(); err != nil {
		return "", err
	}
	return v.S, nil
}
