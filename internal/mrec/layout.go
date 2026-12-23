package mrec

import (
	"encoding/binary"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Layout, under the table prefix T of a replica (keys.TagVersion,
// TagTombstone, TagReplication), so that DeleteTable's ClearRange removes
// everything:
//
//	T 'v' h32(pk) pk [sk]                     stamp of the item (tombstone when deleted)
//	T 'z' ms h32(pk) pk [sk]                  stamp: tombstones by time of deletion (Unix ms)
//	T 'r' 'j' shard versionstamp(12)          outbox: wall ms(8) + item suffix (h32 pk [sk])
//	T 'r' 'c' target(S) shard                 cursor: versionstamp of the last entry shipped
//	T 'r' 's' target(S)                       link (JSON)
//	T 'r' 'l' name(S)                         lease (JSON): links and the tombstone collector
//	T 'r' 'g' target(S)                       lag of the link (JSON), last measured by its shipper
//	T 'r' 't' shard                           tick: atomic count of the shard's appends (watched by idle links)
//	T 'r' 'a' versionstamp(12)                audit record of a local write (Config.Audit only)
//
// The item suffix is what follows the tag in the item prefix: the same
// bytes locate the item ('i'), its stamp ('v') and its tombstone entry.

// Shards is the number of outbox shards of a table (by partition key
// hash, like the backup journal): one item is always in the same shard,
// which keeps its order; the shards spread the appends.
const Shards = 16

const (
	subJournal byte = 'j'
	subCursor  byte = 'c'
	subLink    byte = 's'
	subLease   byte = 'l'
	subTick    byte = 't'
	subLag     byte = 'g'
)

func repl(t *catalog.Table, sub byte) []byte {
	return append(keys.Space(t.Prefix, keys.TagReplication), sub)
}

// itemSuffix returns the bytes after the tag of the item prefix of key.
func itemSuffix(t *catalog.Table, key types.Item) ([]byte, error) {
	p, err := keys.ItemPrefix(t.Prefix, t.KeySchema, key)
	if err != nil {
		return nil, err
	}
	return p[len(t.Prefix)+1:], nil
}

func withTag(t *catalog.Table, tag byte, suffix []byte) []byte {
	return append(keys.Space(t.Prefix, tag), suffix...)
}

// versionKey is the key of the stamp of the item at suffix.
func versionKey(t *catalog.Table, suffix []byte) fdb.Key { return withTag(t, keys.TagVersion, suffix) }

// itemRange is the range of the chunks of the item at suffix.
func itemRange(t *catalog.Table, suffix []byte) fdb.KeyRange {
	b, e := keys.ComponentRange(withTag(t, keys.TagItem, suffix))
	return fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}
}

// shardOf is the outbox shard of the item at suffix (its partition hash).
func shardOf(suffix []byte) int { return int(binary.BigEndian.Uint32(suffix[:4]) % Shards) }

// decodeSuffix returns the key attributes of the item at suffix.
func decodeSuffix(t *catalog.Table, suffix []byte) (types.Item, error) {
	k := keys.AppendUint(withTag(t, keys.TagItem, suffix), 0)
	key, _, err := keys.DecodeItemKey(t.Prefix, t.KeySchema, k)
	return key, err
}

func tombstoneKey(t *catalog.Table, ms uint64, suffix []byte) fdb.Key {
	return append(keys.AppendUint(keys.Space(t.Prefix, keys.TagTombstone), ms), suffix...)
}

// tombstoneRangeBefore is the range of the tombstones deleted before ms.
func tombstoneRangeBefore(t *catalog.Table, ms uint64) fdb.KeyRange {
	sp := keys.Space(t.Prefix, keys.TagTombstone)
	return fdb.KeyRange{Begin: fdb.Key(sp), End: fdb.Key(keys.AppendUint(append([]byte(nil), sp...), ms))}
}

// shardPrefix is the prefix of the outbox entries of one shard.
func shardPrefix(t *catalog.Table, shard int) []byte {
	return keys.AppendUint(repl(t, subJournal), uint64(shard))
}

// outboxRange is the range of every outbox entry of the table (all
// shards; not the ticks, cursors or links).
func outboxRange(t *catalog.Table) fdb.KeyRange {
	b := repl(t, subJournal)
	e, _ := keys.Strinc(b)
	return fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}
}

// journalKey returns the outbox key of a new entry (placeholder
// versionstamp with userVersion) and the SetVersionstampedKey parameter.
func journalKey(t *catalog.Table, shard int, userVersion uint16) []byte {
	p := shardPrefix(t, shard)
	off := len(p)
	for i := 0; i < 10; i++ {
		p = append(p, 0xFF)
	}
	p = append(p, byte(userVersion>>8), byte(userVersion))
	return keys.AppendVersionstampOffset(p, off)
}

// entriesAfter is the range of the entries of shard after cursor (all of
// them when cursor is empty), up to end (excluded; nil: no bound).
func entriesAfter(t *catalog.Table, shard int, cursor, end []byte) fdb.KeyRange {
	p := shardPrefix(t, shard)
	b := append(append([]byte(nil), p...), cursor...)
	if len(cursor) > 0 {
		b = append(b, 0) // first key after prefix+cursor (keys are exactly 12 bytes after p)
	}
	var e []byte
	if end != nil {
		e = append(append([]byte(nil), p...), end...)
	} else {
		e, _ = keys.Strinc(p)
	}
	return fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}
}

// entryVS returns the versionstamp of an outbox key of shard.
func entryVS(t *catalog.Table, shard int, k fdb.Key) ([]byte, error) {
	p := shardPrefix(t, shard)
	if len(k) != len(p)+12 {
		return nil, fmt.Errorf("mrec: bad outbox key %x", []byte(k))
	}
	return append([]byte(nil), k[len(p):]...), nil
}

// tickKey is the counter of shard's appends: an idle link watches it.
func tickKey(t *catalog.Table, shard int) fdb.Key {
	return keys.AppendUint(repl(t, subTick), uint64(shard))
}

var one = []byte{1, 0, 0, 0, 0, 0, 0, 0} // little-endian 1 for Add

func cursorPrefix(t *catalog.Table, target string) []byte {
	return keys.AppendS(repl(t, subCursor), target)
}

func cursorKey(t *catalog.Table, target string, shard int) fdb.Key {
	return keys.AppendUint(cursorPrefix(t, target), uint64(shard))
}

func lagKey(t *catalog.Table, target string) fdb.Key { return keys.AppendS(repl(t, subLag), target) }

func linkKey(t *catalog.Table, target string) fdb.Key { return keys.AppendS(repl(t, subLink), target) }

func linkRange(t *catalog.Table) fdb.KeyRange {
	b := repl(t, subLink)
	e, _ := keys.Strinc(b)
	return fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}
}

func cursorRange(t *catalog.Table) fdb.KeyRange {
	b := repl(t, subCursor)
	e, _ := keys.Strinc(b)
	return fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}
}

func leaseKey(t *catalog.Table, name string) fdb.Key { return keys.AppendS(repl(t, subLease), name) }

// spaceRange is the range of one tag subspace of the table.
func spaceRange(t *catalog.Table, tag byte) fdb.KeyRange {
	b, e := keys.SpaceRange(t.Prefix, tag)
	return fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}
}

// journalValue: wall ms (8, big-endian) + item suffix.
func journalValue(wall int64, suffix []byte) []byte {
	b := make([]byte, 8, 8+len(suffix))
	binary.BigEndian.PutUint64(b, uint64(wall))
	return append(b, suffix...)
}

func decodeJournalValue(v []byte) (int64, []byte, error) {
	if len(v) < 8+4 {
		return 0, nil, fmt.Errorf("mrec: bad outbox entry")
	}
	return int64(binary.BigEndian.Uint64(v[:8])), v[8:], nil
}
