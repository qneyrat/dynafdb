package index

import (
	"fmt"
	"strings"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of index key errors in written items that package types does
// not hold (binary variants, observed on DynamoDB Local).
const (
	MsgIndexKeyEmptyBinaryPut = "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty binary value. "
	// MsgIndexKeyAggregate: the HASH (2048 bytes) or RANGE (1024 bytes)
	// values of a multi-attribute GSI key add up to more than the limit;
	// HASH or RANGE, the attributes present, the index, the limit, the
	// size.
	MsgIndexKeyAggregate         = "Aggregate size for %s key attributes %s of index %s has exceeded limit %d bytes, with actual size %d bytes"
	MsgIndexKeyEmptyBinaryUpdate = "One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty binary value."
)

// ValidateItem implements engine.ItemValidator: it checks the index key
// attributes of an item about to be written (PutItem, and UpdateItem after
// the update was applied), in DynamoDB Local's order (testdata/validate.json):
//
//   - PutItem: the LSIs, then the GSIs, each group in java.util.HashMap
//     order of the index names (DynamoDB Local keeps indexes in a HashMap);
//     per index the partition key then the sort key; per attribute: not a
//     scalar (types.MsgKeyInvalidType), another type than declared
//     (types.MsgIndexKeyTypeMismatch), empty string or binary
//     (types.MsgIndexKeyEmptyPut + "IndexName: <index>, IndexKey: <attr>"),
//     too large (types.MsgIndexKeyTooLarge, 2048 bytes for a partition key,
//     1024 for a sort key).
//   - UpdateItem: the GSIs first, with the same checks (the empty value
//     message is types.MsgIndexKeyEmptyUpdate, without index name), then
//     the non-scalar and empty checks of the LSIs, then their type and
//     size checks. DynamoDB Local skips that last step (it stores an
//     update that gives an LSI sort key the wrong type or an oversized
//     value); we reject it with the PutItem messages.
//
// The whole item is checked, not only the updated attributes: DynamoDB
// rejects an update of an unrelated attribute on an item that violates a
// GSI created after it was written. DELETING indexes are ignored.
func (Hook) ValidateItem(t *catalog.Table, kind engine.WriteKind, item types.Item) error {
	lsis := hashOrder(t.LSIs)
	gsis := hashOrder(t.GSIs)
	if kind != engine.WriteUpdate {
		for _, ix := range lsis {
			if err := checkIndex(ix, item, true, true, false); err != nil {
				return err
			}
		}
		for _, ix := range gsis {
			if err := checkIndex(ix, item, true, true, false); err != nil {
				return err
			}
		}
		return nil
	}
	for _, ix := range gsis {
		if err := checkIndex(ix, item, true, true, true); err != nil {
			return err
		}
	}
	for _, ix := range lsis {
		if err := checkIndex(ix, item, true, false, true); err != nil {
			return err
		}
	}
	for _, ix := range lsis {
		if err := checkIndex(ix, item, false, true, true); err != nil {
			return err
		}
	}
	return nil
}

// hashOrder returns the maintained indexes in java.util.HashMap order of
// their names.
func hashOrder(list []*catalog.Index) []*catalog.Index {
	names := make([]string, 0, len(list))
	byName := make(map[string]*catalog.Index, len(list))
	for _, ix := range list {
		if !Maintained(ix) {
			continue
		}
		names = append(names, ix.Name)
		byName[ix.Name] = ix
	}
	out := make([]*catalog.Index, 0, len(names))
	for _, n := range javaOrder(names) {
		out = append(out, byName[n])
	}
	return out
}

// checkIndex checks the key attributes of ix in item. shape covers the
// non-scalar and empty value checks, typed the type and size checks; with
// both, each attribute gets all four in order.
func checkIndex(ix *catalog.Index, item types.Item, shape, typed, update bool) error {
	if ix.IsMulti() {
		return checkMulti(ix, item, shape, typed, update)
	}
	ks := ix.KeySchema
	if ix.Global {
		if err := checkAttr(ix, item, ks.PartitionKey, ks.PartitionKind, types.MaxPartitionKeySize, shape, typed, update); err != nil {
			return err
		}
	}
	if ks.HasSortKey() {
		return checkAttr(ix, item, ks.SortKey, ks.SortKind, types.MaxSortKeySize, shape, typed, update)
	}
	return nil
}

// checkMulti is checkIndex for a multi-attribute GSI key (DynamoDB Local,
// probed 2026-12-21): every HASH then every RANGE attribute with
// checkAttr, then the sizes of the HASH values present, added up, against
// 2048 bytes, then those of the RANGE values against 1024
// (MsgIndexKeyAggregate). DynamoDB Local skips the aggregate sizes on
// UpdateItem; we check them on every write, as the item would otherwise
// not fit an index entry.
func checkMulti(ix *catalog.Index, item types.Item, shape, typed, update bool) error {
	for _, a := range ix.HashAttrs() {
		if err := checkAttr(ix, item, a.Name, a.Kind, types.MaxPartitionKeySize, shape, typed, update); err != nil {
			return err
		}
	}
	for _, a := range ix.RangeAttrs() {
		if err := checkAttr(ix, item, a.Name, a.Kind, types.MaxSortKeySize, shape, typed, update); err != nil {
			return err
		}
	}
	if !typed {
		return nil
	}
	for _, part := range []struct {
		what  string
		attrs []types.KeyAttr
		max   int
	}{{"HASH", ix.HashAttrs(), types.MaxPartitionKeySize}, {"RANGE", ix.RangeAttrs(), types.MaxSortKeySize}} {
		var names []string
		total := 0
		for _, a := range part.attrs {
			if v, ok := item[a.Name]; ok {
				names = append(names, a.Name)
				total += types.ValueSize(v)
			}
		}
		if total > part.max {
			msg := fmt.Sprintf(MsgIndexKeyAggregate, part.what, strings.Join(names, ", "), ix.Name, part.max, total)
			return keyErr(types.ReasonKeyTooLarge, msg, names[len(names)-1])
		}
	}
	return nil
}

func checkAttr(ix *catalog.Index, item types.Item, name string, kind types.Kind, max int, shape, typed, update bool) error {
	v, ok := item[name]
	if !ok {
		return nil
	}
	scalar := v.Kind == types.KindS || v.Kind == types.KindN || v.Kind == types.KindB
	if !scalar {
		if shape {
			return keyErr(types.ReasonKeyInvalidType, types.MsgKeyInvalidType, name)
		}
		return nil
	}
	if v.Kind != kind {
		if typed {
			return keyErr(types.ReasonKeyTypeMismatch, types.MsgIndexKeyTypeMismatch, name)
		}
		return nil
	}
	if shape {
		switch {
		case v.Kind == types.KindS && v.S == "" && update:
			return keyErr(types.ReasonKeyEmpty, types.MsgIndexKeyEmptyUpdate, name)
		case v.Kind == types.KindS && v.S == "":
			return keyErr(types.ReasonKeyEmpty, types.MsgIndexKeyEmptyPut+"IndexName: "+ix.Name+", IndexKey: "+name, name)
		case v.Kind == types.KindB && len(v.B) == 0 && update:
			return keyErr(types.ReasonKeyEmpty, MsgIndexKeyEmptyBinaryUpdate, name)
		case v.Kind == types.KindB && len(v.B) == 0:
			return keyErr(types.ReasonKeyEmpty, MsgIndexKeyEmptyBinaryPut+"IndexName: "+ix.Name+", IndexKey: "+name, name)
		}
	}
	if typed && types.ValueSize(v) > max {
		return keyErr(types.ReasonKeyTooLarge, types.MsgIndexKeyTooLarge, name)
	}
	return nil
}

// keyErr returns a *types.Error, which the engine sends as a
// ValidationException (and a transaction can classify by Reason).
func keyErr(r types.Reason, msg, name string) error {
	return &types.Error{Code: types.CodeValidation, Reason: r, Message: msg, Name: name}
}
