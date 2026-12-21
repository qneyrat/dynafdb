package txn_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// A small linearizability checker (Wing & Gong with Lowe's memoization, as
// in Porcupine) for one register with read, write and compare-and-set.

type opKind uint8

const (
	opRead opKind = iota
	opWrite
	opCAS
)

type regOp struct {
	kind     opKind
	arg, old int64 // write/CAS value, CAS expected value
	out      int64 // read result
	ok       bool  // CAS outcome
	unknown  bool  // outcome unknown: may or may not have happened
	call     int64
	ret      int64 // math.MaxInt64 when unknown
	client   int
}

// step applies op to state; false when op's observed output is impossible.
func (o *regOp) step(state int64) (bool, int64) {
	switch o.kind {
	case opRead:
		return o.out == state, state
	case opWrite:
		return true, o.arg
	default:
		if o.unknown {
			if state == o.old {
				return true, o.arg
			}
			return true, state
		}
		if o.ok {
			return state == o.old, o.arg
		}
		return state != o.old, state
	}
}

type entry struct {
	op         int
	isCall     bool
	time       int64
	match      *entry // the return entry of a call
	prev, next *entry
}

// checkRegister reports whether the history of one register is
// linearizable from the initial state.
func checkRegister(ops []regOp, initial int64) bool {
	type ev struct {
		t    int64
		call bool
		op   int
	}
	evs := make([]ev, 0, 2*len(ops))
	for i, o := range ops {
		evs = append(evs, ev{o.call, true, i}, ev{o.ret, false, i})
	}
	// Returns before calls at equal times are impossible here (times are
	// unique), sort by time.
	sortEvents := func() {
		for i := 1; i < len(evs); i++ {
			for j := i; j > 0 && evs[j].t < evs[j-1].t; j-- {
				evs[j], evs[j-1] = evs[j-1], evs[j]
			}
		}
	}
	sortEvents()
	head := &entry{}
	cur := head
	calls := make([]*entry, len(ops))
	rets := make([]*entry, len(ops))
	for _, e := range evs {
		n := &entry{op: e.op, isCall: e.call, time: e.t, prev: cur}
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
	words := (len(ops) + 63) / 64
	lin := make([]uint64, words)
	cacheKey := func(state int64) string {
		b := make([]byte, 8*words+8)
		for i, w := range lin {
			binary.LittleEndian.PutUint64(b[8*i:], w)
		}
		binary.LittleEndian.PutUint64(b[8*words:], uint64(state))
		return string(b)
	}
	cache := map[string]bool{}
	type frame struct {
		e     *entry
		state int64
	}
	var stack []frame
	state := initial
	e := head.next
	for head.next != nil {
		if e.isCall {
			ok, ns := ops[e.op].step(state)
			if ok {
				lin[e.op/64] |= 1 << (e.op % 64)
				k := cacheKey(ns)
				if !cache[k] {
					cache[k] = true
					stack = append(stack, frame{e, state})
					state = ns
					lift(e)
					e = head.next
					continue
				}
				lin[e.op/64] &^= 1 << (e.op % 64)
			}
			e = e.next
		} else {
			if len(stack) == 0 {
				return false
			}
			f := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			state = f.state
			lin[f.e.op/64] &^= 1 << (f.e.op % 64)
			unlift(f.e)
			e = f.e.next
		}
	}
	return true
}

func TestCheckerSanity(t *testing.T) {
	// write 1 completes, then a read returns 0: not linearizable.
	bad := []regOp{{kind: opWrite, arg: 1, call: 1, ret: 2}, {kind: opRead, out: 0, call: 3, ret: 4}}
	if checkRegister(bad, 0) {
		t.Fatal("stale read accepted")
	}
	// Concurrent write and read may see either value.
	good := []regOp{{kind: opWrite, arg: 1, call: 1, ret: 4}, {kind: opRead, out: 0, call: 2, ret: 3}, {kind: opRead, out: 1, call: 5, ret: 6}}
	if !checkRegister(good, 0) {
		t.Fatal("valid history rejected")
	}
	// Two successful CAS from the same old value cannot both succeed.
	cas := []regOp{{kind: opCAS, old: 0, arg: 1, ok: true, call: 1, ret: 2}, {kind: opCAS, old: 0, arg: 2, ok: true, call: 3, ret: 4}}
	if checkRegister(cas, 0) {
		t.Fatal("double CAS accepted")
	}
	// An unknown CAS may have happened (or not).
	unk := []regOp{{kind: opCAS, old: 0, arg: 1, unknown: true, call: 1, ret: math.MaxInt64}, {kind: opRead, out: 1, call: 3, ret: 4}, {kind: opRead, out: 1, call: 5, ret: 6}}
	if !checkRegister(unk, 0) {
		t.Fatal("unknown CAS that happened rejected")
	}
	unk2 := []regOp{{kind: opCAS, old: 0, arg: 1, unknown: true, call: 1, ret: math.MaxInt64}, {kind: opRead, out: 1, call: 3, ret: 4}, {kind: opRead, out: 0, call: 5, ret: 6}}
	if checkRegister(unk2, 0) {
		t.Fatal("value going back accepted")
	}
}

// TestLinearizable runs concurrent conditional writes (CAS), blind writes
// and reads on a few registers through TransactWriteItems and
// TransactGetItems, with injected conflicts and commit_unknown_result, and
// checks every register's history.
func TestLinearizable(t *testing.T) {
	const (
		registers = 4
		clients   = 8
		perClient = 300
	)
	ctx := context.Background()
	e := newEnv(t, "lin")
	for r := 0; r < registers; r++ {
		if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("lin"), Item: types.Item{"pk": types.S(fmt.Sprint("r", r)), "v": types.N("0")}}); err != nil {
			t.Fatal(err)
		}
	}
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	var clock atomic.Int64
	tick := func() int64 { return clock.Add(1) }
	hist := make([][]regOp, registers)
	var mu sync.Mutex
	var wg sync.WaitGroup
	var counts [8]atomic.Int64 // ok, ccf, conflict, unknown, reads, writes, cas, token
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(c) + time.Now().UnixNano()))
			last := make([]int64, registers) // last value this client saw
			for i := 0; i < perClient; i++ {
				r := rng.Intn(registers)
				pk := fmt.Sprint("r", r)
				switch p := rng.Float64(); {
				case p < 0.15:
					f.UnknownNext(1)
				case p < 0.25:
					f.ConflictNext(1)
				}
				o := regOp{client: c}
				val := int64(c*100000 + i + 1)
				var err error
				o.call = tick()
				switch k := rng.Intn(10); {
				case k < 3:
					o.kind = opRead
					counts[4].Add(1)
					var out *api.TransactGetItemsOutput
					out, err = e.x.TransactGetItems(ctx, &api.TransactGetItemsInput{TransactItems: []api.TransactGetItem{{Get: &api.Get{TableName: api.Ptr("lin"), Key: key(pk)}}}})
					if err == nil {
						fmt.Sscan(out.Responses[0].Item["v"].N, &o.out)
						last[r] = o.out
					}
				case k < 5:
					o.kind, o.arg = opWrite, val
					counts[5].Add(1)
					in := &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{{Put: &api.Put{TableName: api.Ptr("lin"),
						Item: types.Item{"pk": types.S(pk), "v": types.N(fmt.Sprint(val))}}}}}
					if rng.Intn(2) == 0 {
						in.ClientRequestToken = api.Ptr(fmt.Sprintf("w-%d-%d", c, i))
						counts[7].Add(1)
					}
					_, err = e.x.TransactWriteItems(ctx, in, nil)
				default:
					o.kind, o.arg, o.old = opCAS, val, last[r]
					counts[6].Add(1)
					in := &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{{Update: &api.Update{TableName: api.Ptr("lin"), Key: key(pk),
						UpdateExpression: api.Ptr("SET v = :new"), ConditionExpression: api.Ptr("v = :old"),
						ExpressionAttributeValues: types.Values{":new": types.N(fmt.Sprint(val)), ":old": types.N(fmt.Sprint(o.old))}}}}}
					if rng.Intn(2) == 0 {
						in.ClientRequestToken = api.Ptr(fmt.Sprintf("c-%d-%d", c, i))
						counts[7].Add(1)
					}
					_, err = e.x.TransactWriteItems(ctx, in, nil)
					o.ok = err == nil
					if err == nil {
						last[r] = val
					}
				}
				o.ret = tick()
				if err != nil {
					codes := reasonCodes(err)
					switch {
					case len(codes) == 1 && codes[0] == "ConditionalCheckFailed" && o.kind == opCAS:
						counts[1].Add(1) // definite failure: observed v != old
					case len(codes) == 1 && codes[0] == "TransactionConflict":
						counts[2].Add(1) // definitely not applied, nothing observed
						continue
					case o.kind == opRead:
						if _, ok := protocol.AsError(err); ok {
							t.Errorf("read: %v", err)
						}
						continue // a failed read has no effect
					default:
						if pe, ok := protocol.AsError(err); ok {
							t.Errorf("client %d op %d: %v", c, i, pe)
							return
						}
						counts[3].Add(1)
						o.unknown, o.ret = true, math.MaxInt64
					}
				} else {
					counts[0].Add(1)
				}
				mu.Lock()
				hist[r] = append(hist[r], o)
				mu.Unlock()
			}
		}(c)
	}
	wg.Wait()
	e.db.SetFaults(nil)
	total := 0
	for r, h := range hist {
		total += len(h)
		if !checkRegister(h, 0) {
			t.Errorf("register %d: history of %d operations is not linearizable", r, len(h))
		}
	}
	if total < 2000 {
		t.Errorf("only %d operations checked", total)
	}
	t.Logf("%d operations checked: ok %d, cas failed %d, conflict %d, unknown %d; reads %d writes %d cas %d (token %d); injected unknown %d conflicts %d, marker hits %d",
		total, counts[0].Load(), counts[1].Load(), counts[2].Load(), counts[3].Load(), counts[4].Load(), counts[5].Load(), counts[6].Load(), counts[7].Load(),
		f.InjectedUnknown.Load(), f.InjectedConflicts.Load(), f.MarkerHits.Load())
}

// TestTransfersAtomic moves amounts between accounts with conditional
// two-item transactions under injected faults; every TransactGetItems of
// all accounts (one consistent read version) sees the same total.
func TestTransfersAtomic(t *testing.T) {
	const accounts, clients, perClient, initial = 5, 6, 60, 100
	ctx := context.Background()
	e := newEnv(t, "acc")
	for a := 0; a < accounts; a++ {
		if _, err := e.eng.PutItem(ctx, &api.PutItemInput{TableName: api.Ptr("acc"), Item: types.Item{"pk": types.S(fmt.Sprint("a", a)), "n": types.N(fmt.Sprint(initial))}}); err != nil {
			t.Fatal(err)
		}
	}
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	var reads []api.TransactGetItem
	for a := 0; a < accounts; a++ {
		reads = append(reads, api.TransactGetItem{Get: &api.Get{TableName: api.Ptr("acc"), Key: key(fmt.Sprint("a", a))}})
	}
	var wg sync.WaitGroup
	var moved, cancelled atomic.Int64
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(c)))
			for i := 0; i < perClient; i++ {
				if rng.Intn(5) == 0 {
					f.UnknownNext(1)
				}
				from, to := rng.Intn(accounts), rng.Intn(accounts-1)
				if to >= from {
					to++
				}
				amt := fmt.Sprint(1 + rng.Intn(30))
				_, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{TransactItems: []api.TransactWriteItem{
					{Update: &api.Update{TableName: api.Ptr("acc"), Key: key(fmt.Sprint("a", from)), UpdateExpression: api.Ptr("SET n = n - :a"),
						ConditionExpression: api.Ptr("n >= :a"), ExpressionAttributeValues: types.Values{":a": types.N(amt)}}},
					{Update: &api.Update{TableName: api.Ptr("acc"), Key: key(fmt.Sprint("a", to)), UpdateExpression: api.Ptr("SET n = n + :a"),
						ExpressionAttributeValues: types.Values{":a": types.N(amt)}}},
				}}, nil)
				switch {
				case err == nil:
					moved.Add(1)
				case reasonCodes(err) != nil:
					cancelled.Add(1)
				default:
					t.Error(err)
					return
				}
				out, err := e.x.TransactGetItems(ctx, &api.TransactGetItemsInput{TransactItems: reads})
				if err != nil {
					t.Error(err)
					return
				}
				sum := 0
				for _, r := range out.Responses {
					var n int
					fmt.Sscan(r.Item["n"].N, &n)
					if n < 0 {
						t.Errorf("negative balance %d", n)
					}
					sum += n
				}
				if sum != accounts*initial {
					t.Errorf("total %d, want %d", sum, accounts*initial)
					return
				}
			}
		}(c)
	}
	wg.Wait()
	t.Logf("%d transfers, %d cancelled, injected unknown %d, marker hits %d", moved.Load(), cancelled.Load(), f.InjectedUnknown.Load(), f.MarkerHits.Load())
}
