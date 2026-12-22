// Subspaces of MREC (EVENTUAL) global table replication (package mrec,
// P6). They exist only in the table prefix of a global table replica; a
// regional table never has any.

package keys

import "github.com/qneyrat/dynafdb/internal/types"

// Replication subspace tags, one raw byte right after the table prefix.
const (
	// TagVersion: ('v', h32(pk), pk, [sk]) -> the item's replication stamp
	// (hybrid logical clock, origin region, deletion flag; package mrec).
	// Same components as the item prefix, so one item and its stamp sort
	// alike. A deleted item keeps its stamp as a tombstone.
	TagVersion byte = 'v'
	// TagTombstone: ('z', ms, h32(pk), pk, [sk]) -> stamp: the time index
	// of tombstones (ms: Unix milliseconds of the deletion, AppendUint),
	// for their collection after the horizon.
	TagTombstone byte = 'z'
	// TagReplication: ('r', ...) -> the replication outbox and links of
	// the table (journal of keys written locally, per-peer cursors and
	// leases; layout in package mrec).
	TagReplication byte = 'r'
)

// VersionKey returns the key of the replication stamp of an item:
// ItemPrefix with TagVersion instead of TagItem.
func VersionKey(tablePrefix []byte, ks types.KeySchema, key types.Item) ([]byte, error) {
	p, err := itemPrefix(tablePrefix, ks, key)
	if err != nil {
		return nil, err
	}
	p[len(tablePrefix)] = TagVersion
	return clip(p), nil
}
