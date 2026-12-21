// Package expr: key conditions on a global secondary index whose key has
// several HASH or several RANGE attributes (multi-attribute keys).

package expr

import (
	"slices"
	"strings"

	"github.com/qneyrat/dynafdb/internal/types"
)

// Messages of the multi-attribute key rules (DynamoDB Local, word for word).
const (
	msgKeyHashEq       = "HASH key attributes %s must have equality conditions specified in the query"
	msgKeyRangeEq      = "RANGE key attributes %s must have equality conditions specified in the query because a condition is present on key attribute %s"
	msgKeyNotIndexable = "Attempted conditional constraint is not an indexable operation"
	msgKeyRangeScalar  = "Only scalar types can be used as Range Key values"
)

// KeyLeaf is one condition of a key condition: an attribute, its operator
// and its operand values (two for KeyBetween). Op 0 stands for a legacy
// KeyConditions operator that is not indexable (CONTAINS, IN, ...), and no
// Values for a legacy operator without argument (NULL, NOT_NULL); a
// KeyConditionExpression never yields either.
type KeyLeaf struct {
	Name   string
	Op     KeyOp
	Values []types.AV
}

// KeyLeaves returns the conditions of a key condition returned by
// ParseKeyCondition, in textual order, with the checks CheckKeyCondition
// makes before it looks at the key schema: operators (only AND, the
// comparisons, BETWEEN and begins_with), operands, and a second condition
// on one attribute ("KeyConditionExpressions must only contain one condition
// per key").
func KeyLeaves(cond Condition) ([]KeyLeaf, error) {
	byName := map[string]keyLeaf{}
	var order []string
	var collect func(c Condition) error
	collect = func(c Condition) error {
		if a, ok := c.(*AndCondition); ok {
			if err := collect(a.Left); err != nil {
				return err
			}
			return collect(a.Right)
		}
		n := len(byName)
		if err := walkKey(c, byName); err != nil {
			return err
		}
		if len(byName) > n {
			for name := range byName {
				if !slices.Contains(order, name) {
					order = append(order, name)
				}
			}
		}
		return nil
	}
	if err := collect(cond); err != nil {
		return nil, err
	}
	out := make([]KeyLeaf, 0, len(order))
	for _, n := range order {
		l := byName[n]
		out = append(out, KeyLeaf{Name: l.name, Op: l.op, Values: l.values})
	}
	return out, nil
}

// MultiKeyCondition is a key condition checked against a multi-attribute
// key: the value of every HASH attribute and the conditions on a leading run
// of the RANGE attributes, every one an equality but possibly the last.
type MultiKeyCondition struct {
	// Hash holds the HASH attributes with their values (Op KeyEQ), in key
	// schema order.
	Hash []KeyLeaf
	// Range holds the conditions on the first len(Range) RANGE attributes,
	// in key schema order: KeyEQ for all but the last one, which may have
	// any sort key operator.
	Range []KeyLeaf
}

// RangeEq returns the values of the leading RANGE equalities, every
// condition of Range but the last.
func (k *MultiKeyCondition) RangeEq() []types.AV {
	var out []types.AV
	for i := 0; i+1 < len(k.Range); i++ {
		out = append(out, k.Range[i].Values[0])
	}
	return out
}

// HashValues returns the values of the HASH attributes, in key schema order.
func (k *MultiKeyCondition) HashValues() []types.AV {
	out := make([]types.AV, len(k.Hash))
	for i, l := range k.Hash {
		out[i] = l.Values[0]
	}
	return out
}

// Last returns the condition on the last RANGE attribute used, or nil when
// the key condition names HASH attributes only.
func (k *MultiKeyCondition) Last() *SortKeyCondition {
	if len(k.Range) == 0 {
		return nil
	}
	l := k.Range[len(k.Range)-1]
	return &SortKeyCondition{Name: l.Name, Op: l.Op, Values: l.Values}
}

// Match reports whether item (a nil item never matches) satisfies every
// condition, with the order of SortKeyCondition.Match.
func (k *MultiKeyCondition) Match(item types.Item) bool {
	for _, l := range append(append([]KeyLeaf(nil), k.Hash...), k.Range...) {
		v, ok := item[l.Name]
		if !ok || !(&SortKeyCondition{Name: l.Name, Op: l.Op, Values: l.Values}).Match(v) {
			return false
		}
	}
	return true
}

// CheckMultiKeyCondition validates a condition returned by ParseKeyCondition
// against a multi-attribute key, whose HASH and RANGE attributes are given
// in key schema order. See CheckMultiKeyLeaves for the rules.
func CheckMultiKeyCondition(cond Condition, hash, rng []types.KeyAttr) (*MultiKeyCondition, error) {
	for _, a := range append(append([]types.KeyAttr(nil), hash...), rng...) {
		if err := CheckKeyPaths(cond, types.KeySchema{PartitionKey: a.Name}); err != nil {
			return nil, err
		}
	}
	leaves, err := KeyLeaves(cond)
	if err != nil {
		return nil, err
	}
	return CheckMultiKeyLeaves(leaves, hash, rng)
}

// CheckMultiKeyLeaves checks the conditions of a Query (KeyLeaves, or the
// legacy KeyConditions) against a multi-attribute key, in DynamoDB Local's
// order (probed 2026-12-21, engine testdata/oracle_mgsi.json):
//
//  1. more conditions than key attributes: "Query key condition not
//     supported";
//  2. HASH attributes without a condition, listed in key schema order:
//     "HASH key attributes h1, h2 must have equality conditions specified
//     in the query"; when every one has a condition, those whose operator
//     is not = ("h1 > :x" on HASH h1, h2 names h2 only);
//  3. a HASH value of another type than declared: "Condition parameter type
//     does not match schema type";
//  4. the first RANGE attribute with a condition after RANGE attributes
//     without one: "RANGE key attributes <those> must have equality
//     conditions specified in the query because a condition is present on
//     key attribute <it>"; when there is no such gap, the same message for
//     the last RANGE attribute with a condition, naming the ones before it
//     whose operator is not = ("a > :a AND b > :b AND c = :c": a, b
//     because of c);
//  5. per RANGE condition, in key schema order: no value (legacy), a value
//     of another type, an operator that is not indexable (legacy);
//  6. a condition on an attribute outside the index key: "Query condition
//     missed key schema element" (the real service appends ": " and the
//     first RANGE attribute without a condition; DynamoDB Local does not).
//
// Values are not checked for emptiness or size here (the engine does it
// next).
func CheckMultiKeyLeaves(leaves []KeyLeaf, hash, rng []types.KeyAttr) (*MultiKeyCondition, error) {
	if len(leaves) > len(hash)+len(rng) {
		return nil, errorf(msgKeyNotSupported)
	}
	byName := make(map[string]KeyLeaf, len(leaves))
	for _, l := range leaves {
		byName[l.Name] = l
	}
	var absent, notEq []string
	for _, a := range hash {
		switch l, ok := byName[a.Name]; {
		case !ok:
			absent = append(absent, a.Name)
		case l.Op != KeyEQ:
			notEq = append(notEq, a.Name)
		}
	}
	if len(absent) == 0 {
		absent = notEq
	}
	if len(absent) > 0 {
		return nil, errorf(msgKeyHashEq, strings.Join(absent, ", "))
	}
	out := &MultiKeyCondition{}
	for _, a := range hash {
		l := byName[a.Name]
		if len(l.Values) != 1 || l.Values[0].Kind != a.Kind {
			return nil, errorf(msgKeyTypeMismatch)
		}
		out.Hash = append(out.Hash, l)
	}
	// A gap among the RANGE attributes: the first attribute with a
	// condition after attributes without one.
	last := -1
	for i, a := range rng {
		if _, ok := byName[a.Name]; !ok {
			continue
		}
		last = i
		var absent []string
		for _, b := range rng[:i] {
			if _, ok := byName[b.Name]; !ok {
				absent = append(absent, b.Name)
			}
		}
		if len(absent) > 0 {
			return nil, errorf(msgKeyRangeEq, strings.Join(absent, ", "), a.Name)
		}
	}
	// Then the operators other than = before the last attribute used.
	if last > 0 {
		var notEq []string
		for _, b := range rng[:last] {
			if byName[b.Name].Op != KeyEQ {
				notEq = append(notEq, b.Name)
			}
		}
		if len(notEq) > 0 {
			return nil, errorf(msgKeyRangeEq, strings.Join(notEq, ", "), rng[last].Name)
		}
	}
	for _, a := range rng {
		l, ok := byName[a.Name]
		if !ok {
			break
		}
		if len(l.Values) == 0 {
			return nil, errorf(msgKeyRangeScalar)
		}
		for _, v := range l.Values {
			if v.Kind != a.Kind {
				return nil, errorf(msgKeyTypeMismatch)
			}
		}
		if l.Op == 0 {
			return nil, errorf(msgKeyNotIndexable)
		}
		out.Range = append(out.Range, l)
	}
	if len(out.Hash)+len(out.Range) < len(leaves) {
		return nil, errorf(msgKeyMissed)
	}
	return out, nil
}
