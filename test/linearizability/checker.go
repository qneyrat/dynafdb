package linearizability

import (
	"math"
	"sort"
)

// Op is one operation of a history: its invocation and response times and
// the transition it made. Return is Unknown when the client could not tell
// whether the operation took effect; such an operation may be linearized
// anywhere after Call (at the end, it has no observable effect, so Step
// only needs to describe the case where it took effect).
type Op[S comparable] struct {
	Call, Return int64
	// Step applies the operation to a state: ok is false when the observed
	// output (a read's value, a condition's outcome) is impossible from s.
	Step func(s S) (ok bool, next S)
	// Desc describes the operation for failure dumps.
	Desc string
}

// Unknown is the Return of an operation whose outcome is unknown.
const Unknown = math.MaxInt64

// entry is a call or return event of the doubly linked history list.
type entry struct {
	op         int
	isCall     bool
	match      *entry // the return entry of a call
	prev, next *entry
}

type memo[S comparable] struct {
	lin string
	s   S
}

// Check reports whether a history is linearizable from init: the
// Wing & Gong search with Lowe's memoization of (linearized set, state),
// as in Porcupine. Times must be distinct except for Unknown returns.
func Check[S comparable](ops []Op[S], init S) bool {
	type ev struct {
		t    int64
		call bool
		op   int
	}
	evs := make([]ev, 0, 2*len(ops))
	for i, o := range ops {
		evs = append(evs, ev{o.Call, true, i}, ev{o.Return, false, i})
	}
	sort.SliceStable(evs, func(a, b int) bool {
		if evs[a].t != evs[b].t {
			return evs[a].t < evs[b].t
		}
		return evs[a].call && !evs[b].call // a call before a return at the same time
	})
	head := &entry{}
	cur := head
	calls := make([]*entry, len(ops))
	rets := make([]*entry, len(ops))
	for _, e := range evs {
		n := &entry{op: e.op, isCall: e.call, prev: cur}
		cur.next = n
		cur = n
		if e.call {
			calls[e.op] = n
		} else {
			rets[e.op] = n
		}
	}
	for i := range ops {
		calls[i].match = rets[i]
	}
	lift := func(e *entry) {
		e.prev.next = e.next
		if e.next != nil {
			e.next.prev = e.prev
		}
		m := e.match
		m.prev.next = m.next
		if m.next != nil {
			m.next.prev = m.prev
		}
	}
	unlift := func(e *entry) {
		m := e.match
		m.prev.next = m
		if m.next != nil {
			m.next.prev = m
		}
		e.prev.next = e
		if e.next != nil {
			e.next.prev = e
		}
	}
	lin := make([]byte, (len(ops)+7)/8)
	seen := map[memo[S]]bool{}
	type frame struct {
		e     *entry
		state S
	}
	var stack []frame
	state := init
	e := head.next
	for head.next != nil {
		if e.isCall {
			ok, ns := ops[e.op].Step(state)
			if ok {
				lin[e.op/8] |= 1 << (e.op % 8)
				k := memo[S]{string(lin), ns}
				if !seen[k] {
					seen[k] = true
					stack = append(stack, frame{e, state})
					state = ns
					lift(e)
					e = head.next
					continue
				}
				lin[e.op/8] &^= 1 << (e.op % 8)
			}
			e = e.next
			continue
		}
		// A return reached before its call was linearized: backtrack.
		if len(stack) == 0 {
			return false
		}
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = f.state
		lin[f.e.op/8] &^= 1 << (f.e.op % 8)
		unlift(f.e)
		e = f.e.next
	}
	return true
}

// Overlapping reports whether at least two operations of a history are
// concurrent (their intervals intersect): a history without overlap is
// sequential and proves little.
func Overlapping[S comparable](ops []Op[S]) bool {
	idx := make([]int, len(ops))
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(a, b int) bool { return ops[idx[a]].Call < ops[idx[b]].Call })
	var maxRet int64 = math.MinInt64
	for _, i := range idx {
		if ops[i].Call < maxRet {
			return true
		}
		maxRet = max(maxRet, ops[i].Return)
	}
	return false
}
