package linearizability

import "testing"

func op(call, ret int64, f func(State) (bool, State), desc string) Op[State] {
	return Op[State]{Call: call, Return: ret, Step: f, Desc: desc}
}

// The model and checker reject each anomaly the FDB test looks for, and
// accept the matching valid histories (negative and positive controls).
func TestCheckerControls(t *testing.T) {
	var zero State
	one := Item{V: 1, G: 1}
	two := Item{V: 2, G: 2}
	cases := []struct {
		name string
		ops  []Op[State]
		want bool
	}{
		{"stale read", []Op[State]{op(1, 2, Put(0, one), "put"), op(3, 4, Get(0, Item{}), "get 0")}, false},
		{"concurrent read old", []Op[State]{op(1, 4, Put(0, one), "put"), op(2, 3, Get(0, Item{}), "get 0"), op(5, 6, Get(0, one), "get 1")}, true},
		{"value goes back", []Op[State]{op(1, 4, Put(0, one), "put"), op(2, 3, Get(0, one), "get 1"), op(5, 6, Get(0, Item{}), "get 0")}, false},
		{"double CAS", []Op[State]{op(1, 2, CAS(0, 0, one, true, false), "cas"), op(3, 4, CAS(0, 0, two, true, false), "cas")}, false},
		{"CAS failed on a match", []Op[State]{op(1, 2, CAS(0, 0, one, false, false), "cas failed")}, false},
		{"unknown CAS applied", []Op[State]{op(1, Unknown, CAS(0, 0, one, false, true), "cas ?"), op(3, 4, Get(0, one), "get")}, true},
		{"unknown CAS not applied", []Op[State]{op(1, Unknown, CAS(0, 0, one, false, true), "cas ?"), op(3, 4, Get(0, Item{}), "get")}, true},
		{"torn transaction", []Op[State]{op(1, 4, TxPut(0, 1, 2, 0, one, two, true, false), "tx"), op(2, 3, GetAll(State{one, {}, {}}), "getall")}, false},
		{"whole transaction", []Op[State]{op(1, 4, TxPut(0, 1, 2, 0, one, two, true, false), "tx"), op(2, 3, GetAll(State{one, two, {}}), "getall")}, true},
		{"transaction despite its condition", []Op[State]{op(1, 2, Put(2, one), "put c"), op(3, 4, TxPut(0, 1, 2, 0, one, two, true, false), "tx")}, false},
		{"stale GSI", []Op[State]{op(1, 2, Put(0, one), "put g1"), op(3, 4, Query(0, [K]bool{true, true, true}, [K]int64{0, 0, 0}), "query g0")}, false},
		{"fresh GSI", []Op[State]{op(1, 2, Put(0, one), "put g1"), op(3, 4, Query(0, [K]bool{false, true, true}, [K]int64{0, 0, 0}), "query g0"),
			op(5, 6, Query(1, [K]bool{true, false, false}, [K]int64{1, 0, 0}), "query g1")}, true},
		{"ADD applied twice", []Op[State]{op(1, Unknown, Add(0, 5), "add ?"), op(3, 4, Get(0, Item{V: 10}), "get 10")}, false},
		{"ADD applied once", []Op[State]{op(1, Unknown, Add(0, 5), "add ?"), op(3, 4, Get(0, Item{V: 5}), "get 5")}, true},
		{"move loses money", []Op[State]{op(1, 2, Put(0, Item{V: 10}), "put"), op(3, 6, TxMove(0, 1, 4, true, false), "move"),
			op(4, 5, GetAll(State{{V: 6}, {}, {}}), "getall")}, false},
		{"move whole", []Op[State]{op(1, 2, Put(0, Item{V: 10}), "put"), op(3, 6, TxMove(0, 1, 4, true, false), "move"),
			op(4, 5, GetAll(State{{V: 6}, {V: 4}, {}}), "getall")}, true},
		// BatchWriteItem: item 0 processed, item 1 returned in
		// UnprocessedItems (no transition), item 2 of a failed call.
		{"unprocessed request applied", []Op[State]{op(1, 4, BatchPut(0, one), "batch 0 (1 unprocessed)"), op(5, 6, GetAll(State{one, two, {}}), "getall")}, false},
		{"unprocessed request not applied", []Op[State]{op(1, 4, BatchPut(0, one), "batch 0 (1 unprocessed)"), op(5, 6, GetAll(State{one, {}, {}}), "getall")}, true},
		{"processed request lost", []Op[State]{op(1, 4, BatchPut(0, one), "batch 0"), op(5, 6, Get(0, Item{}), "get 0")}, false},
		{"batch requests apply separately", []Op[State]{op(1, 6, BatchPut(0, one), "batch 0"), op(1, 6, BatchPut(1, two), "batch 1"),
			op(2, 3, GetAll(State{one, {}, {}}), "getall")}, true},
		{"failed batch applied later", []Op[State]{op(1, Unknown, BatchPut(2, one), "batch 2 ?"), op(3, 4, Get(2, Item{}), "get 0"), op(5, 6, Get(2, one), "get 1")}, true},
		{"failed batch applied twice", []Op[State]{op(1, Unknown, BatchPut(2, one), "batch 2 ?"), op(3, 4, Get(2, one), "get 1"),
			op(5, 6, Put(2, two), "put"), op(7, 8, Get(2, one), "get 1")}, false},
	}
	for _, c := range cases {
		if got := Check(c.ops, zero); got != c.want {
			t.Errorf("%s: linearizable = %v, want %v\n%s", c.name, got, c.want, Describe(c.ops))
		}
	}
	if Overlapping([]Op[State]{op(1, 2, Get(0, Item{}), ""), op(3, 4, Get(0, Item{}), "")}) {
		t.Error("sequential history reported as overlapping")
	}
	if !Overlapping([]Op[State]{op(1, 3, Get(0, Item{}), ""), op(2, 4, Get(0, Item{}), "")}) {
		t.Error("concurrent history not reported")
	}
}
