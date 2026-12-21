// Stream record keys ('s', gen, shard, versionstamp, chunk) and item value
// chunking.

package keys

// VersionstampLen is the size of a tuple-layer versionstamp: 10 bytes set by
// FDB at commit, then a 2-byte user version (index of the record in the
// transaction), big-endian.
const VersionstampLen = 12

// Versionstamp is a complete 12-byte versionstamp as stored in stream keys.
type Versionstamp [VersionstampLen]byte

// StreamShardPrefix returns ('s', gen, shard): the prefix of every record of one shard.
func StreamShardPrefix(tablePrefix []byte, gen, shard uint64) []byte {
	return clip(streamShardPrefix(tablePrefix, gen, shard))
}

// streamShardPrefix leaves room for a versionstamp and a chunk number.
func streamShardPrefix(tablePrefix []byte, gen, shard uint64) []byte {
	out := AppendUint(concat(tablePrefix, 18+VersionstampLen+9, TagStream), gen)
	return AppendUint(out, shard)
}

// StreamGenRange returns the range of every record of one generation.
func StreamGenRange(tablePrefix []byte, gen uint64) (begin, end []byte) {
	return ComponentRange(AppendUint(concat(tablePrefix, 9, TagStream), gen))
}

// StreamShardRange returns the range of every record of one shard, in
// sequence order. The versionstamp after the shard is raw bytes (it may start
// with 0xFF), so this is a PrefixRange, not a ComponentRange.
func StreamShardRange(tablePrefix []byte, gen, shard uint64) (begin, end []byte) {
	p := StreamShardPrefix(tablePrefix, gen, shard)
	end, err := Strinc(p)
	if err != nil {
		panic(err) // unreachable: p ends with the tag and uint codes, never all 0xFF
	}
	return p, end
}

// StreamKey returns the key of chunk number chunk of a record still to be
// committed, with a placeholder versionstamp (10 bytes 0xFF then userVersion),
// and the offset of that placeholder in the key. With
// SetVersionstampedKey (API version >= 520) pass
// AppendVersionstampOffset(key, offset).
func StreamKey(tablePrefix []byte, gen, shard uint64, userVersion uint16, chunk int) (key []byte, offset int) {
	var vs Versionstamp
	for i := 0; i < 10; i++ {
		vs[i] = 0xFF
	}
	vs[10], vs[11] = byte(userVersion>>8), byte(userVersion)
	key = streamShardPrefix(tablePrefix, gen, shard)
	offset = len(key)
	key = append(key, vs[:]...)
	return clip(AppendUint(key, uint64(chunk))), offset
}

// AppendVersionstampOffset appends offset as the 4-byte little-endian suffix
// that SetVersionstampedKey expects from API version 520.
func AppendVersionstampOffset(key []byte, offset int) []byte {
	o := uint32(offset)
	return append(key, byte(o), byte(o>>8), byte(o>>16), byte(o>>24))
}

// StreamRecordPrefix returns the prefix of every chunk of one committed record.
func StreamRecordPrefix(tablePrefix []byte, gen, shard uint64, vs Versionstamp) []byte {
	return clip(streamRecordPrefix(tablePrefix, gen, shard, vs))
}

func streamRecordPrefix(tablePrefix []byte, gen, shard uint64, vs Versionstamp) []byte {
	return append(streamShardPrefix(tablePrefix, gen, shard), vs[:]...)
}

// StreamRecordKey returns the key of one chunk of a committed record.
func StreamRecordKey(tablePrefix []byte, gen, shard uint64, vs Versionstamp, chunk int) []byte {
	return clip(AppendUint(streamRecordPrefix(tablePrefix, gen, shard, vs), uint64(chunk)))
}

// StreamRangeAt returns the records of a shard whose versionstamp is >= vs
// (AT_SEQUENCE_NUMBER).
func StreamRangeAt(tablePrefix []byte, gen, shard uint64, vs Versionstamp) (begin, end []byte) {
	_, end = StreamShardRange(tablePrefix, gen, shard)
	return StreamRecordPrefix(tablePrefix, gen, shard, vs), end
}

// StreamRangeAfter returns the records of a shard whose versionstamp is > vs
// (AFTER_SEQUENCE_NUMBER).
func StreamRangeAfter(tablePrefix []byte, gen, shard uint64, vs Versionstamp) (begin, end []byte) {
	_, end = StreamShardRange(tablePrefix, gen, shard)
	_, begin = ComponentRange(StreamRecordPrefix(tablePrefix, gen, shard, vs))
	return begin, end
}

// DecodeStreamKey decodes a stream record key.
func DecodeStreamKey(tablePrefix []byte, key []byte) (gen, shard uint64, vs Versionstamp, chunk int, err error) {
	r := reader{b: key}
	r.prefix(tablePrefix)
	r.prefix([]byte{TagStream})
	gen = r.uint()
	shard = r.uint()
	if r.err == nil {
		if len(r.b) < VersionstampLen {
			r.fail(corrupt("versionstamp truncated"))
		} else {
			copy(vs[:], r.b)
			r.b = r.b[VersionstampLen:]
		}
	}
	chunk = r.chunk()
	if err := r.end(); err != nil {
		return 0, 0, Versionstamp{}, 0, err
	}
	return gen, shard, vs, chunk, nil
}

// ChunkSize is the largest value stored under one chunk key (FDB values are
// limited to 100 000 bytes).
const ChunkSize = 90_000

// ChunkCount returns the number of chunks of an n-byte value (at least 1).
func ChunkCount(n int) int {
	if n <= ChunkSize {
		return 1
	}
	return (n + ChunkSize - 1) / ChunkSize
}

// SplitChunks cuts v into ChunkCount(len(v)) sub-slices of at most ChunkSize
// bytes. They alias v.
func SplitChunks(v []byte) [][]byte {
	out := make([][]byte, 0, ChunkCount(len(v)))
	for len(v) > ChunkSize {
		out = append(out, v[:ChunkSize:ChunkSize])
		v = v[ChunkSize:]
	}
	return append(out, v)
}
