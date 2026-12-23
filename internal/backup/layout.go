package backup

import (
	"bytes"
	"encoding/binary"
	"errors"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Layout of the cell's "backups" directory (tuple keys unless stated):
//
//	('b', backupID)                         backup metadata (Backup, JSON)
//	('c', createdMs, backupID)              listing order (ListBackups)
//	('s', tableID, captureID) -> vs         capture start: versionstamp of the commit that turned the journal on
//	('e', captureID) -> vs                  capture end: versionstamp of the commit that ended the copy
//	('p', tableID)                          point-in-time recovery state (PITR, JSON)
//	('pe', tableID) -> vs                   versionstamp of the commit that finished the PITR base copy
//	('pl', tableID, pin) -> ms              lease of a MaterializeAt pin ("read-..."): Unix ms after which maintenance removes it
//	('l', tableID, shard, vs, chunk)        journal record (chunked), vs = commit versionstamp
//	('i', imageID) + raw                    image: an item space laid out like a table's (keys.ItemKey after the image prefix)
//	('n', imageID, 'c'|'b')                 image item count and bytes (atomic adds)
//	('r', targetTableID)                    restore in progress (restoreState, JSON): its job, for the failure path
//	('m')                                   the maintenance job running a pass (its ID)
//
// Nothing lives in the table's own key space: DeleteTable (one ClearRange
// of the table prefix) leaves backups, the journal and PITR state alone.

// LogShards is the number of journal shards per table. A record goes to
// shard Hash32(partition key) % LogShards: the records of one item stay in
// commit order in one shard, so replays run shard by shard in parallel, and
// the journal has no single hot range.
const LogShards = 16

type layout struct {
	sub subspace.Subspace
}

func (l layout) metaKey(id string) fdb.Key { return l.sub.Pack(tuple.Tuple{"b", id}) }
func (l layout) orderKey(createdMs int64, id string) fdb.Key {
	return l.sub.Pack(tuple.Tuple{"c", createdMs, id})
}
func (l layout) captureKey(tableID, id string) fdb.Key {
	return l.sub.Pack(tuple.Tuple{"s", tableID, id})
}
func (l layout) captureEndKey(id string) fdb.Key { return l.sub.Pack(tuple.Tuple{"e", id}) }
func (l layout) pitrKey(tableID string) fdb.Key  { return l.sub.Pack(tuple.Tuple{"p", tableID}) }
func (l layout) baseEndKey(tableID string) fdb.Key {
	return l.sub.Pack(tuple.Tuple{"pe", tableID})
}
func (l layout) maintainKey() fdb.Key { return l.sub.Pack(tuple.Tuple{"m"}) }
func (l layout) pinLeaseKey(tableID, pin string) fdb.Key {
	return l.sub.Pack(tuple.Tuple{"pl", tableID, pin})
}
func (l layout) pinLeases(tableID string) subspace.Subspace { return l.sub.Sub("pl", tableID) }
func (l layout) logShard(tableID string, shard int) subspace.Subspace {
	return l.sub.Sub("l", tableID, int64(shard))
}
func (l layout) logTable(tableID string) subspace.Subspace { return l.sub.Sub("l", tableID) }
func (l layout) restoreKey(targetID string) fdb.Key {
	return l.sub.Pack(tuple.Tuple{"r", targetID})
}

// imagePrefix is the raw prefix of an image: an item space laid out like a
// table's after it (keys.ItemKey(imagePrefix, ...)).
func (l layout) imagePrefix(imageID string) []byte {
	return append([]byte(nil), l.sub.Pack(tuple.Tuple{"i", imageID})...)
}
func (l layout) imageCountKey(imageID, field string) fdb.Key {
	return l.sub.Pack(tuple.Tuple{"n", imageID, field})
}

// setVersionstamp stores the versionstamp of tr's commit (user version 0)
// as the value of k.
func setVersionstamp(tr fdb.Transaction, k fdb.Key) {
	var v [keys.VersionstampLen + 4]byte
	for i := 0; i < 10; i++ {
		v[i] = 0xFF
	}
	tr.SetVersionstampedValue(k, v[:]) // offset 0 in the last 4 bytes
}

// readVersionstamp reads a value written by setVersionstamp (ok false when
// absent).
func readVersionstamp(tr fdb.ReadTransaction, k fdb.Key) (keys.Versionstamp, bool, error) {
	var vs keys.Versionstamp
	v, err := tr.Get(k).Get()
	if err != nil || len(v) != keys.VersionstampLen {
		return vs, false, err
	}
	copy(vs[:], v)
	return vs, true, nil
}

// vsOf converts a tuple versionstamp to the 12-byte form.
func vsOf(t tuple.Versionstamp) keys.Versionstamp {
	var vs keys.Versionstamp
	copy(vs[:10], t.TransactionVersion[:])
	vs[10], vs[11] = byte(t.UserVersion>>8), byte(t.UserVersion)
	return vs
}

func tupleVS(vs keys.Versionstamp) tuple.Versionstamp {
	var t tuple.Versionstamp
	copy(t.TransactionVersion[:], vs[:10])
	t.UserVersion = uint16(vs[10])<<8 | uint16(vs[11])
	return t
}

// versionVS is the smallest versionstamp of a commit after read version v:
// every commit at a version > v has a larger versionstamp, every commit at
// or before v a smaller one.
func versionVS(v int64) keys.Versionstamp {
	var vs keys.Versionstamp
	binary.BigEndian.PutUint64(vs[:8], uint64(v)+1)
	return vs
}

func vsLess(a, b keys.Versionstamp) bool { return bytes.Compare(a[:], b[:]) < 0 }

// vsVersion is the commit version of a versionstamp.
func vsVersion(vs keys.Versionstamp) int64 { return int64(binary.BigEndian.Uint64(vs[:8])) }

// ---- Journal records.

const recordFormat byte = 1

const (
	flagNew byte = 1 << iota
	flagOld
)

// record is one item change in the journal: the key, the new item (nil
// for a deletion) and, while an on-demand backup is being taken, the old
// item (nil when the item did not exist).
type record struct {
	CreatedMs int64
	Key       types.Item
	New, Old  types.Item
	HasOld    bool // Old was recorded (journal with old images)
}

func (r *record) encode() []byte {
	b := []byte{recordFormat, 0}
	if r.New != nil {
		b[1] |= flagNew
	}
	if r.HasOld {
		b[1] |= flagOld
	}
	b = binary.AppendUvarint(b, uint64(r.CreatedMs))
	for _, it := range []types.Item{r.Key, r.New} {
		if it == nil {
			continue
		}
		enc := types.EncodeItem(it)
		b = binary.AppendUvarint(b, uint64(len(enc)))
		b = append(b, enc...)
	}
	if r.HasOld {
		if r.Old == nil {
			b = binary.AppendUvarint(b, 0)
		} else {
			enc := types.EncodeItem(r.Old)
			b = binary.AppendUvarint(b, uint64(len(enc))+1)
			b = append(b, enc...)
		}
	}
	return b
}

var errCorrupt = errors.New("backup: corrupt journal record")

// recordTime reads the creation time of a record from its first chunk.
func recordTime(chunk0 []byte) (int64, error) {
	if len(chunk0) < 2 || chunk0[0] != recordFormat {
		return 0, errCorrupt
	}
	ms, n := binary.Uvarint(chunk0[2:])
	if n <= 0 {
		return 0, errCorrupt
	}
	return int64(ms), nil
}

func decodeRecord(b []byte) (*record, error) {
	if len(b) < 2 || b[0] != recordFormat {
		return nil, errCorrupt
	}
	flags := b[1]
	b = b[2:]
	ms, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, errCorrupt
	}
	b = b[n:]
	r := &record{CreatedMs: int64(ms), HasOld: flags&flagOld != 0}
	item := func(plus1 bool) (types.Item, error) {
		l, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, errCorrupt
		}
		if plus1 {
			if l == 0 {
				b = b[n:]
				return nil, nil
			}
			l--
		}
		if uint64(len(b)-n) < l {
			return nil, errCorrupt
		}
		it, err := types.DecodeItem(b[n : n+int(l)])
		b = b[n+int(l):]
		return it, err
	}
	var err error
	if r.Key, err = item(false); err != nil {
		return nil, err
	}
	if flags&flagNew != 0 {
		if r.New, err = item(false); err != nil {
			return nil, err
		}
	}
	if r.HasOld {
		if r.Old, err = item(true); err != nil {
			return nil, err
		}
	}
	if len(b) != 0 {
		return nil, errCorrupt
	}
	return r, nil
}

// logEntry is a whole record read back with its versionstamp and the key
// range of its chunks.
type logEntry struct {
	VS         keys.Versionstamp
	Rec        *record
	Begin, End fdb.Key // first chunk key, key after the last chunk
}

// readLog reads up to limit whole records of one journal shard in
// [begin, end), forward or in reverse, from tr. It stops before maxBytes
// of record bytes (at least one record). more reports whether records
// remain in the range.
func readLog(tr fdb.ReadTransaction, shard subspace.Subspace, begin, end fdb.Key, reverse bool, limit, maxBytes int) (out []logEntry, more bool, err error) {
	it := tr.GetRange(fdb.KeyRange{Begin: begin, End: end}, fdb.RangeOptions{Reverse: reverse, Mode: fdb.StreamingModeIterator}).Iterator()
	var (
		cur    *logEntry
		chunks [][]byte
		bytes  int
	)
	flush := func() error {
		if cur == nil {
			return nil
		}
		if reverse {
			for i, j := 0, len(chunks)-1; i < j; i, j = i+1, j-1 {
				chunks[i], chunks[j] = chunks[j], chunks[i]
			}
		}
		var buf []byte
		for _, c := range chunks {
			buf = append(buf, c...)
		}
		r, err := decodeRecord(buf)
		if err != nil {
			return err
		}
		cur.Rec = r
		out = append(out, *cur)
		bytes += len(buf)
		cur, chunks = nil, nil
		return nil
	}
	for it.Advance() {
		kv, err := it.Get()
		if err != nil {
			return nil, false, err
		}
		t, err := shard.Unpack(kv.Key)
		if err != nil || len(t) != 2 {
			return nil, false, errCorrupt
		}
		tv, ok := t[0].(tuple.Versionstamp)
		if !ok {
			return nil, false, errCorrupt
		}
		vs := vsOf(tv)
		if cur != nil && cur.VS != vs {
			if err := flush(); err != nil {
				return nil, false, err
			}
			if len(out) >= limit || (maxBytes > 0 && bytes >= maxBytes) {
				return out, true, nil
			}
		}
		if cur == nil {
			cur = &logEntry{VS: vs}
			b, e := recordRange(shard, vs)
			cur.Begin, cur.End = b, e
		}
		chunks = append(chunks, kv.Value)
	}
	if err := flush(); err != nil {
		return nil, false, err
	}
	return out, false, nil
}

// recordRange is the key range of every chunk of the record at vs.
func recordRange(shard subspace.Subspace, vs keys.Versionstamp) (fdb.Key, fdb.Key) {
	b, e := shard.Sub(tupleVS(vs)).FDBRangeKeys()
	return b.FDBKey(), e.FDBKey()
}

// vsKey is the first key of the record at vs (a seek position).
func vsKey(shard subspace.Subspace, vs keys.Versionstamp) fdb.Key {
	b, _ := recordRange(shard, vs)
	return b
}
