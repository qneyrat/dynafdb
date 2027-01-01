package engine

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Key attributes in the expressions of a request, once its table is known:
// a nested path into one (pk.x, sk[0]) is refused, and so is an update that
// gives an index key a value of another type. The rules are the service's,
// measured by the ExtendDB suite (tests/test_key_attribute_paths.py,
// tests/test_index_key_validation_on_update.py). Package expr finds the
// paths; this file says which attributes are keys, and in which order.

// checkReadPaths refuses a nested path of a filter or a projection into a
// key attribute of the table or of the index read (nil: the table alone):
// the first in the text, "Key: x". but names keys it leaves out.
func checkReadPaths(x any, t *catalog.Table, ix *catalog.Index, but ...string) error {
	k := expr.NestedKey(x, func(n string) bool {
		return (isTableKey(t, n) || ix != nil && ix.IsKeyAttr(n)) && !slices.Contains(but, n)
	})
	return keyPathError(k)
}

// checkWritePaths refuses a nested path of a condition, or of an update
// outside of its functions and arithmetics, into a key attribute: the first
// in the text of the table's, then of each index's, by index name ("Key: x"
// for all).
func checkWritePaths(x any, t *catalog.Table) error {
	k := expr.NestedKey(x, func(n string) bool { return isTableKey(t, n) })
	for _, ix := range indexesByName(t) {
		if k == "" {
			k = expr.NestedKey(x, ix.IsKeyAttr)
		}
	}
	return keyPathError(k)
}

// checkOperandPaths refuses a nested path inside a function or an arithmetic
// of an update into a key attribute of an index ("IndexKey: x"): the
// partition key of the table when a local index uses it, then the sort keys
// of the local indexes, then the keys of the global ones. The other paths of
// this kind into the table's key are read as any other: they are absent.
func checkOperandPaths(u *expr.Update, t *catalog.Table) error {
	k := ""
	if len(t.LSIs) > 0 {
		k = expr.NestedOperandKey(u, func(n string) bool { return n == t.KeySchema.PartitionKey })
	}
	for _, global := range []bool{false, true} {
		for _, ix := range indexesByName(t) {
			if k == "" && ix.Global == global {
				k = expr.NestedOperandKey(u, ix.IsKeyAttr)
			}
		}
	}
	if k != "" {
		return validation(fmt.Sprintf(msgKeyScalar, "IndexKey", k))
	}
	return nil
}

// checkUpdatePaths checks every path of an update.
func checkUpdatePaths(u *expr.Update, t *catalog.Table) error {
	if err := checkWritePaths(u, t); err != nil {
		return err
	}
	return checkOperandPaths(u, t)
}

// TransactKeyFault checks what one action of a transaction does to keys, in
// the key pass of TransactWriteItems (ExtendDB suite,
// tests/test_transact_write_phase_order.py, test_key_attribute_paths.py,
// test_index_key_validation_on_update.py). item is the Item of a Put or the
// Key of the others; cond and u are its expressions, nil without. In order:
// the key against the key schema, an update of a key attribute, the type an
// update gives to an index key, the nested paths into keys (the update's
// targets, the condition's, then those inside functions of the update), the
// index keys of a Put; and last an empty key value. reason tells whether the
// fault is a ValidationError cancellation reason or fails the whole request.
func (e *Engine) TransactKeyFault(t *catalog.Table, kind WriteKind, item types.Item, cond expr.Condition, u *expr.Update) (reason bool, _ error) {
	kerr := types.TransactKeyError(item, t.KeySchema, kind == WritePut)
	if types.IsKeySchemaFault(kerr) {
		return true, clientError(kerr)
	}
	if u != nil {
		if err := expr.CheckUpdateKeys(u, t.KeySchema); err != nil {
			return true, clientError(err)
		}
		if err := checkIndexKeyTypes(u, t); err != nil {
			return true, err
		}
		if err := checkWritePaths(u, t); err != nil {
			return true, err
		}
	}
	if cond != nil {
		if err := checkWritePaths(cond, t); err != nil {
			return true, err
		}
	}
	if u != nil {
		if err := checkOperandPaths(u, t); err != nil {
			return true, err
		}
	}
	var te *types.Error
	if errors.As(kerr, &te) {
		return te.Reason == types.ReasonKeyTooLarge, clientError(kerr)
	}
	return false, nil
}

func keyPathError(k string) error {
	if k == "" {
		return nil
	}
	return clientError(expr.KeyPathError(k))
}

func isTableKey(t *catalog.Table, name string) bool {
	return name == t.KeySchema.PartitionKey || t.KeySchema.HasSortKey() && name == t.KeySchema.SortKey
}

func indexesByName(t *catalog.Table) []*catalog.Index {
	out := t.Indexes()
	slices.SortFunc(out, func(a, b *catalog.Index) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// checkIndexKeyTypes refuses an update that gives an index key a value whose
// type the statement alone shows to be wrong: a literal, the operand of ADD
// or DELETE, a list_append, an arithmetic. It holds whatever the item, so it
// comes before the condition. A value read from the item, or from
// if_not_exists, is judged on the new item (the ItemValidator of package
// index, types.MsgIndexKeyComputed).
func checkIndexKeyTypes(u *expr.Update, t *catalog.Table) error {
	for _, ix := range indexesByName(t) {
		if ix.Status == catalog.StatusDeleting {
			continue
		}
		for _, a := range slices.Concat(ix.HashAttrs(), ix.RangeAttrs()) {
			if isTableKey(t, a.Name) {
				continue
			}
			for _, act := range u.Actions {
				if len(act.Path) != 1 || act.Path[0].Name != a.Name {
					continue
				}
				if got, ok := staticKind(act.Value); ok && got != a.Kind {
					return clientError(types.IndexKeyTypeError(a.Name, a.Kind, got, ix.Name))
				}
			}
		}
	}
	return nil
}

// staticKind is the type of an update value when the statement alone gives
// it.
func staticKind(o expr.Operand) (types.Kind, bool) {
	switch o := o.(type) {
	case *expr.ValueOperand:
		return o.Value.Kind, true
	case *expr.ArithOperand:
		return types.KindN, true
	case *expr.FuncOperand:
		return types.KindL, o.Func == expr.FuncListAppend
	}
	return 0, false
}
