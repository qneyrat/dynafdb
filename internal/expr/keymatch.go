// Package expr: what a storage engine needs from a checked KeyConditionExpression to
// build a key range, and the matching test of a single key.

package expr

import (
	"bytes"
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Bounds returns the operand values of the sort key condition: v for every operator,
// and v2, the upper bound, for KeyBetween (zero AV otherwise). With
// keys.SortKeyRange, an engine builds the range as
//
//	keys.SortKeyRange(prefix, keys.SortOp(s.Op), v, v2)
//
// since KeyOp and keys.SortOp list the same operators with the same values (EQ, LT,
// LE, GT, GE, BETWEEN, begins_with from 1 to 7). The values have the sort key's
// declared type (CheckKeyCondition verified it). begins_with only reaches here with
// an S or B sort key.
func (s *SortKeyCondition) Bounds() (v, v2 types.AV) {
	if len(s.Values) > 0 {
		v = s.Values[0]
	}
	if s.Op == KeyBetween && len(s.Values) > 1 {
		v2 = s.Values[1]
	}
	return v, v2
}

// Match reports whether a sort key value satisfies the condition, with the same
// order as Eval (S by UTF-8 bytes, N numerically, B as unsigned bytes). A value of
// another type never matches.
func (s *SortKeyCondition) Match(sk types.AV) bool {
	v, v2 := s.Bounds()
	switch s.Op {
	case KeyEQ:
		return types.Equal(sk, v)
	case KeyBeginsWith:
		switch {
		case sk.Kind == types.KindS && v.Kind == types.KindS:
			return strings.HasPrefix(sk.S, v.S)
		case sk.Kind == types.KindB && v.Kind == types.KindB:
			return bytes.HasPrefix(sk.B, v.B)
		}
		return false
	case KeyBetween:
		a, ok1 := compareOrdered(v, sk)
		b, ok2 := compareOrdered(sk, v2)
		return ok1 && ok2 && a <= 0 && b <= 0
	}
	c, ok := compareOrdered(sk, v)
	if !ok {
		return false
	}
	switch s.Op {
	case KeyLT:
		return c < 0
	case KeyLE:
		return c <= 0
	case KeyGT:
		return c > 0
	case KeyGE:
		return c >= 0
	}
	return false
}

// Match reports whether item (a nil item never matches) has the partition key value
// and a sort key satisfying the sort condition, if any.
func (k *KeyCondition) Match(item types.Item) bool {
	pk, ok := item[k.PartitionKey]
	if !ok || !types.Equal(pk, k.PartitionValue) {
		return false
	}
	if k.Sort == nil {
		return true
	}
	sk, ok := item[k.Sort.Name]
	return ok && k.Sort.Match(sk)
}
