package engine

import (
	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Query on a GSI with a multi-attribute key (several HASH or several RANGE
// attributes): the key condition rules are expr.CheckMultiKeyLeaves', the
// entries keys.GSIMultiKey's.

// legacyMultiKeyCondition checks translated KeyConditions against a
// multi-attribute key, with the rules of a KeyConditionExpression (DynamoDB
// Local answers both alike). An operator that cannot be used on a key
// (CONTAINS, IN, NE...) is Op 0, a NULL or NOT_NULL has no value: the RANGE
// checks report them, a HASH attribute without EQ is named in the HASH
// message.
func legacyMultiKeyCondition(conds map[string]expr.Condition, raw map[string]api.Condition, ix *catalog.Index) (*expr.MultiKeyCondition, error) {
	leaves := make([]expr.KeyLeaf, 0, len(conds))
	for _, name := range sortedNames(raw) {
		c := raw[name]
		l := expr.KeyLeaf{Name: name, Values: c.AttributeValueList}
		switch *c.ComparisonOperator {
		case api.ComparisonOperatorEq:
			l.Op = expr.KeyEQ
		case api.ComparisonOperatorLt:
			l.Op = expr.KeyLT
		case api.ComparisonOperatorLe:
			l.Op = expr.KeyLE
		case api.ComparisonOperatorGt:
			l.Op = expr.KeyGT
		case api.ComparisonOperatorGe:
			l.Op = expr.KeyGE
		case api.ComparisonOperatorBetween:
			l.Op = expr.KeyBetween
		case api.ComparisonOperatorBeginsWith:
			l.Op = expr.KeyBeginsWith
		}
		leaves = append(leaves, l)
	}
	kc, err := expr.CheckMultiKeyLeaves(leaves, ix.HashAttrs(), ix.RangeAttrs())
	return kc, clientError(err)
}

// checkMultiKeyConditionValues is checkKeyConditionValues for a
// multi-attribute key: an empty string or binary value (HASH attributes,
// then RANGE attributes, in key schema order), then the RANGE values added
// up (a BETWEEN counting its larger bound) over 1024 bytes,
// MsgRangeKeysTooLarge. The aggregate is the real service's rule (the
// ExtendDB suite measured "a = 600 bytes AND b = 600 bytes" refused);
// DynamoDB Local only checks the last RANGE condition. As for a single
// partition key, the HASH values are not limited here (DynamoDB Local; the
// real service refuses one over 2048 bytes or a total over 2048).
func checkMultiKeyConditionValues(kc *expr.MultiKeyCondition, ix *catalog.Index) error {
	for _, l := range kc.Hash {
		if err := emptyKeyValue(l.Name, l.Values[0], ix); err != nil {
			return err
		}
	}
	total := 0
	for _, l := range kc.Range {
		size := 0
		for _, v := range l.Values {
			if err := emptyKeyValue(l.Name, v, ix); err != nil {
				return err
			}
			size = max(size, types.ValueSize(v))
		}
		total += size
	}
	if total > types.MaxSortKeySize {
		return validation(MsgRangeKeysTooLarge)
	}
	return nil
}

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
