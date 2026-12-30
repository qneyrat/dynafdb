package engine

import (
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Query on a GSI with a multi-attribute key (several HASH or several RANGE
// attributes): the key condition rules are expr.CheckMultiKeyLeaves', the
// entries keys.GSIMultiKey's.

// multiQueryRange returns the raw key range of a checked multi-attribute
// key condition: the prefix of the HASH values and the leading RANGE
// equalities, narrowed by the condition on the last RANGE attribute used.
func multiQueryRange(t *catalog.Table, ix *catalog.Index, kc *expr.MultiKeyCondition) ([]byte, []byte, error) {
	prefix, err := keys.GSIMultiPrefix(t.Prefix, ix.Num, kc.HashValues(), kc.RangeEq())
	if err != nil {
		return nil, nil, err
	}
	last := kc.Last()
	if last == nil {
		b, e := keys.ComponentRange(prefix)
		return b, e, nil
	}
	op, err := sortOp(last.Op)
	if err != nil {
		return nil, nil, err
	}
	v, v2 := last.Bounds()
	return keys.SortKeyRange(prefix, op, v, v2)
}
