package catalog

import (
	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// RemoveGSI removes the GSI named name from t, a copy being changed (in
// MutateTx), and clears its key space with one ClearRange, as the Delete
// of UpdateTable does, but without the OnDelete hook: no DELETING phase
// and no drop job. Attribute definitions no longer used by a key schema
// are dropped. It returns the removed index (nil when t has no such
// GSI). Operator tools use it (index.Abort, dynafdbctl index abort).
func RemoveGSI(tr fdb.Transaction, t *Table, name string) *Index {
	var removed *Index
	out := t.GSIs[:0]
	for _, g := range t.GSIs {
		if g.Name == name && removed == nil {
			removed = g
			continue
		}
		out = append(out, g)
	}
	t.GSIs = out
	if removed == nil {
		return nil
	}
	b, e := gsiRange(t.Prefix, removed.Num)
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	pruneAttributeDefinitions(t)
	return removed
}
