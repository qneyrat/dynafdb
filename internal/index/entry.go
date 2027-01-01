package index

import (
	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Maintained reports whether writes maintain ix: ACTIVE and CREATING
// indexes do (a CREATING GSI is write-only while its backfill runs), a
// DELETING one does not.
func Maintained(ix *catalog.Index) bool { return ix.Status != catalog.StatusDeleting }

// Conforms reports whether item can have an entry in ix: every index key
// attribute is present, of the declared type, not an empty string or
// binary, and within DynamoDB's key sizes (2048 bytes for the index
// partition key, 1024 for its sort key). Writes are validated before they
// reach this point (ValidateItem); an item written before its GSI existed
// may not conform, and the backfill skips it (DynamoDB calls it an index
// key violation).
func Conforms(ix *catalog.Index, item types.Item) bool {
	if item == nil {
		return false
	}
	if ix.IsMulti() {
		return conformsMulti(ix, item)
	}
	ks := ix.KeySchema
	if !conformsAttr(item, ks.PartitionKey, ks.PartitionKind, types.MaxPartitionKeySize) {
		return false
	}
	return !ks.HasSortKey() || conformsAttr(item, ks.SortKey, ks.SortKind, types.MaxSortKeySize)
}

func conformsAttr(item types.Item, name string, kind types.Kind, max int) bool {
	v, ok := item[name]
	if !ok || v.Kind != kind {
		return false
	}
	switch {
	case v.Kind == types.KindS && v.S == "", v.Kind == types.KindB && len(v.B) == 0:
		return false
	}
	return types.ValueSize(v) <= max
}

// conformsMulti is Conforms for a multi-attribute key: every HASH and
// RANGE attribute conforms, and the HASH values add up to at most 2048
// bytes, the RANGE values to at most 1024 (DynamoDB's aggregate limits,
// but for what 0x00 bytes add, MaxEntryKey).
func conformsMulti(ix *catalog.Index, item types.Item) bool {
	for _, part := range []struct {
		attrs []types.KeyAttr
		max   int
	}{{ix.HashAttrs(), types.MaxPartitionKeySize}, {ix.RangeAttrs(), types.MaxSortKeySize}} {
		total := 0
		for _, a := range part.attrs {
			if !conformsAttr(item, a.Name, a.Kind, part.max) {
				return false
			}
			total += types.ValueSize(item[a.Name])
		}
		if total > part.max {
			return false
		}
	}
	return true
}

// EntryKey returns the FoundationDB key of item's entry in ix (keys.LSIKey
// or keys.GSIKey: a pointer to the base item, with an empty value), or
// ok=false when the item has no entry (sparse index, Conforms is false, or
// the key would be over MaxEntryKey).
func EntryKey(t *catalog.Table, ix *catalog.Index, item types.Item) (key []byte, ok bool, err error) {
	key, ok, err = entryKey(t, ix, item)
	if err != nil || !ok || len(key) > MaxEntryKey {
		return nil, false, err
	}
	return key, true, nil
}

// MaxEntryKey is the largest entry key: FoundationDB's limit, less some
// room for the bounds of the ranges built from a key.
const MaxEntryKey = fdbx.MaxKeySize - 16

// entryKey is EntryKey whatever the key's size.
func entryKey(t *catalog.Table, ix *catalog.Index, item types.Item) (key []byte, ok bool, err error) {
	if !Conforms(ix, item) {
		return nil, false, nil
	}
	if ix.IsMulti() {
		return keys.GSIMultiKey(t.Prefix, ix.Num, ix.HashAttrs(), ix.RangeAttrs(), t.KeySchema, item)
	}
	if ix.Global {
		return keys.GSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, item)
	}
	return keys.LSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, item)
}

// Project returns the attributes of item that ix projects: the table key,
// the index key and, for INCLUDE, the listed non-key attributes; the whole
// item for ALL. The values are shared with item.
func Project(t *catalog.Table, ix *catalog.Index, item types.Item) types.Item {
	if item == nil {
		return nil
	}
	if ix.Projection.Type == catalog.ProjectAll {
		return item
	}
	out := make(types.Item, 4+len(ix.Projection.NonKey))
	keep := func(name string) {
		if name == "" {
			return
		}
		if v, ok := item[name]; ok {
			out[name] = v
		}
	}
	keep(t.KeySchema.PartitionKey)
	keep(t.KeySchema.SortKey)
	for _, n := range ix.KeyNames() {
		keep(n)
	}
	if ix.Projection.Type == catalog.ProjectInclude {
		for _, a := range ix.Projection.NonKey {
			keep(a)
		}
	}
	return out
}

// EntrySize is the size DynamoDB charges for item's entry in ix: the size
// of the projected attributes, plus capacity.LSIEntryOverhead (100 bytes)
// for a local index. It is 0 when the item has no entry.
func EntrySize(t *catalog.Table, ix *catalog.Index, item types.Item) int {
	if !Conforms(ix, item) {
		return 0
	}
	return entrySize(ix, Project(t, ix, item))
}

func entrySize(ix *catalog.Index, projected types.Item) int {
	n := types.ItemSize(projected)
	if !ix.Global {
		n += capacity.LSIEntryOverhead
	}
	return n
}
