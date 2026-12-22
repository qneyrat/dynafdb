package linearizability

import "fmt"

// K is the number of items of a history.
const K = 3

// Groups is the number of GSI partition values of a history.
const Groups = 3

// Item is the model of one table item: its number V and its GSI group G
// (the item is in the GSI partition "<history>-g<G>").
type Item struct {
	V int64
	G int8
}

// State is the model of a history's K items.
type State [K]Item

// The operations of the model, as transitions. Every write sets V and G
// together except the ADD operations, which keep G.

// Get is a strongly consistent GetItem of item i that returned out.
func Get(i int, out Item) func(State) (bool, State) {
	return func(s State) (bool, State) { return s[i] == out, s }
}

// GetAll is a TransactGetItems of every item that returned out.
func GetAll(out State) func(State) (bool, State) {
	return func(s State) (bool, State) { return s == out, s }
}

// Query is a Query of the GSI partition of group g that returned, for
// each item, whether it was there and its V.
func Query(g int8, present [K]bool, v [K]int64) func(State) (bool, State) {
	return func(s State) (bool, State) {
		for i := range K {
			if (s[i].G == g) != present[i] || present[i] && s[i].V != v[i] {
				return false, s
			}
		}
		return true, s
	}
}

// Put is a PutItem of item i (or a write whose outcome is unknown).
func Put(i int, it Item) func(State) (bool, State) {
	return func(s State) (bool, State) {
		s[i] = it
		return true, s
	}
}

// CAS is an UpdateItem of item i to it with the condition V = old: ok
// reports whether it succeeded (false: ConditionalCheckFailed); unknown
// when the outcome is unknown.
func CAS(i int, old int64, it Item, ok, unknown bool) func(State) (bool, State) {
	return func(s State) (bool, State) {
		hold := s[i].V == old
		switch {
		case unknown:
			if hold {
				s[i] = it
			}
			return true, s
		case ok:
			if !hold {
				return false, s
			}
			s[i] = it
			return true, s
		default:
			return !hold, s
		}
	}
}

// Add is an UpdateItem ADD V :d of item i (not idempotent: a replay that
// applies it twice is a violation).
func Add(i int, d int64) func(State) (bool, State) {
	return func(s State) (bool, State) {
		s[i].V += d
		return true, s
	}
}

// TxPut is a TransactWriteItems that puts items i and j and checks V = old
// on item c (ConditionCheck): i, j and c are distinct.
func TxPut(i, j, c int, old int64, ii, ij Item, ok, unknown bool) func(State) (bool, State) {
	return func(s State) (bool, State) {
		hold := s[c].V == old
		switch {
		case unknown:
			if hold {
				s[i], s[j] = ii, ij
			}
			return true, s
		case ok:
			if !hold {
				return false, s
			}
			s[i], s[j] = ii, ij
			return true, s
		default:
			return !hold, s
		}
	}
}

// BatchPut is one PutRequest of a BatchWriteItem, of item i: a request
// processed by a successful call, or any request of a call that failed
// (its outcome is unknown: the request may or may not have been applied,
// at any point after the call). A BatchWriteItem is not atomic: each
// request is its own transition, and a request returned in
// UnprocessedItems has none (it must not have taken effect: a read that
// sees its value, which no other operation writes, is a violation).
func BatchPut(i int, it Item) func(State) (bool, State) { return Put(i, it) }

// PutPair is an unconditional write of items i and j that claims to be
// atomic (the negative control writes them one after the other).
func PutPair(i, j int, ii, ij Item) func(State) (bool, State) {
	return func(s State) (bool, State) {
		s[i], s[j] = ii, ij
		return true, s
	}
}

// TxMove is a TransactWriteItems that moves d from item i to item j (ADD
// -d with the condition V >= d on i, ADD d on j).
func TxMove(i, j int, d int64, ok, unknown bool) func(State) (bool, State) {
	return func(s State) (bool, State) {
		hold := s[i].V >= d
		switch {
		case unknown:
			if hold {
				s[i].V -= d
				s[j].V += d
			}
			return true, s
		case ok:
			if !hold {
				return false, s
			}
			s[i].V -= d
			s[j].V += d
			return true, s
		default:
			return !hold, s
		}
	}
}

// Describe renders a history for a failure dump.
func Describe(ops []Op[State]) string {
	out := ""
	for i, o := range ops {
		ret := fmt.Sprint(o.Return)
		if o.Return == Unknown {
			ret = "?"
		}
		out += fmt.Sprintf("  %2d [%d, %s] %s\n", i, o.Call, ret, o.Desc)
	}
	return out
}
