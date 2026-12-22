// Package keys builds and decodes dynafdb's FoundationDB keys. It is pure: no
// FoundationDB import; the table prefix comes from the directory layer and is
// passed in as raw bytes. Every function returns fresh slices and never writes
// into the caller's tablePrefix.
//
// # Components
//
// Keys are concatenations of ordered, self-delimiting components; byte order of
// the encoding equals DynamoDB's order for the values:
//
//	AppendS(dst, s)          0x02, s with 0x00 -> 0x00 0xFF, 0x00   (UTF-8 byte order)
//	AppendB(dst, b)          0x01, b with 0x00 -> 0x00 0xFF, 0x00   (unsigned byte order)
//	AppendN(dst, d)          0x40, d.AppendOrdered                  (numeric order)
//	AppendKeyValue(dst, av)  one of the three, chosen by av.Kind (S, N, B)
//	AppendUint(dst, v)       0x14+n, n big-endian bytes (n = 0..8)  (numeric order)
//	AppendTag(dst, tag)      one raw byte
//
// with decoders DecodeS, DecodeB, DecodeN, DecodeKeyValue and DecodeUint, each
// returning the value and the number of bytes consumed. Strings and binaries
// use the FDB tuple layer codes and escape. Every component starts with a type
// code below 0xFF, so the byte that follows a terminator is never 0xFF and the
// escape is unambiguous. AppendSPrefix and AppendBPrefix encode a begins_with
// prefix (no terminator).
//
// The encoding of S and B order was checked against DynamoDB Local
// (testdata/order.golden.json): S sorts by UTF-8 bytes (U+FFFF before U+1F600)
// and B by unsigned bytes. SortKeyRange was checked against Query key
// conditions (=, <, <=, >, >=, BETWEEN, begins_with) on S, B and N sort keys,
// including values with 0x00, 0xFF, U+E000..U+FFFF against supplementary
// characters and non-canonical numbers (testdata/keycond.golden.json).
//
// DynamoDB Local identifies a string key by its Java UTF-8 bytes, where a
// lone surrogate ("\ud800" in the request JSON) becomes '?': it then
// collides with "?" and sorts as '?'. This is a JVM artefact the keys
// package does not reproduce; strings reach it already decoded by the
// protocol layer.
//
// # Hash and ranges
//
//	Hash32(enc) uint32              FNV-1a 32 of AppendKeyValue(nil, pk), on-disk format
//	AppendHash32(dst, h)            4 bytes big-endian
//	Strinc(p)                       first key after every key starting with p
//	PrefixRange(p)                  [p, Strinc(p)): raw prefixes, begins_with
//	ComponentRange(p)               [p, p+0xFF): p followed by more components
//
// A prefix that ends on an escaped component (ItemPrefix, PartitionPrefix,
// ...) must be read with ComponentRange, not PrefixRange: the key of a string
// "a\x00b" starts with the bytes of "a". ComponentRange's end is also the first
// key strictly after that prefix (resume after ExclusiveStartKey).
//
// # Layout (decision D7, plan §4.1)
//
// Under the table prefix T, one tag byte per subspace:
//
//	T 'i' h32(pk) pk [sk] chunk                  TagItem    item chunks
//	T 'l' lsi h32(pk) pk lsk sk                  TagLSI     LSI entries
//	T 'g' gsi h32(gpk) gpk [gsk] pk [sk]         TagGSI     GSI pointers
//	T 'x' bucket expiry pk [sk]                  TagTTL     TTL index
//	T 's' gen shard versionstamp(12) chunk       TagStream  stream records
//	T 'm' requestID(B)                           TagMarker  idempotency markers
//	T 'k' token(S)                               TagToken   ClientRequestToken
//	T 'v' h32(pk) pk [sk]                        TagVersion     replication stamp (MREC, mrec.go)
//	T 'z' ms h32(pk) pk [sk]                     TagTombstone   tombstones by deletion time (MREC)
//	T 'r' ...                                    TagReplication outbox, links (package mrec)
//
// lsi, gsi, bucket, expiry, gen, shard and chunk are AppendUint; h32 is
// AppendHash32 of Hash32 over the encoded partition key.
//
// Index entries with equal index keys sort by the table key bytes (LSI: sk;
// GSI: pk then sk). DynamoDB guarantees no order among them, and DynamoDB
// Local returns them in another, opaque order; it is not reproduced.
//
// Items: ItemKey, ItemPrefix (ItemKey without chunk), ItemRange (exactly the
// chunks of one item), DecodeItemKey; PartitionPrefix and PartitionRange for
// Query; SortKeyRange(partitionPrefix, op, v, v2) for key conditions (SortEQ,
// SortLT, SortLE, SortGT, SortGE, SortBetween, SortBeginsWith). Functions
// taking a types.Item read only the key schema attributes, so a whole item
// can be passed; a missing or mistyped key attribute wraps ErrKeySchema.
//
// Indexes: LSISpace, LSIPartitionPrefix, LSIPartitionRange, LSIKey,
// DecodeLSIKey; GSISpace, GSIPartitionPrefix, GSIPartitionRange, GSIKey,
// DecodeGSIKey. LSIKey and GSIKey report ok=false when the item lacks an index
// key attribute (sparse index).
//
// Multi-attribute GSI keys (up to 4 HASH and 4 RANGE attributes,
// multikey.go): GSIMultiKey is
//
//	T 'g' gsi h32(h1..hn) h1..hn r1..rm pk [sk]
//
// the HASH components back to back, hashed together, then the RANGE
// components in key schema order: one index partition is one hashed
// prefix (a parallel scan puts it in one segment, MultiHash32), and its
// entries sort lexicographically over the RANGE values, then by table key.
// GSIMultiPrefix(hash values, leading RANGE equalities) is the prefix a
// Query reads with ComponentRange or narrows with SortKeyRange on the next
// RANGE attribute; DecodeGSIMultiKey checks the hash. With one HASH and at
// most one RANGE attribute every function gives GSIKey's bytes
// (TestGSIMultiKeyEqualsGSIKey): existing entries are unchanged.
//
// Parallel scan: SegmentBounds cuts the 2^32 hash space into total contiguous
// intervals whose widths differ by at most one (total up to MaxTotalSegments,
// 1 000 000 like DynamoDB); SegmentOf maps a hash to its segment;
// SegmentRange (table items) and SpaceSegmentRange (any hashed space, e.g. an
// index) turn a segment into a key range.
//
// TTL: TTLKey (bucket = Hash32(pk) % TTLBuckets), TTLBucketRange,
// TTLExpiredRange (expiry <= now), DecodeTTLKey.
//
// Streams: StreamKey returns a key with a placeholder versionstamp (10 bytes
// 0xFF, then the 2-byte record index) and its offset; AppendVersionstampOffset
// adds the 4-byte little-endian suffix SetVersionstampedKey expects. Readers
// use StreamShardPrefix, StreamShardRange, StreamGenRange, StreamRecordKey,
// StreamRecordPrefix, StreamRangeAt, StreamRangeAfter and DecodeStreamKey.
//
// Others: MarkerKey/DecodeMarkerKey, TokenKey/DecodeTokenKey, Space and
// SpaceRange for a whole subspace, PrefixRange(T) for the whole table.
// ChunkSize, ChunkCount and SplitChunks cut an encoded value into chunk values.
//
// Decoding errors wrap ErrCorrupt.
package keys
