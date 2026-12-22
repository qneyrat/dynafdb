package placement

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Entry states.
const (
	// StateBound: the name belongs to Cell. The table may exist there or
	// not yet (CreateTable in flight, crashed, or failed: the reconciler
	// releases unused bindings after a grace period).
	StateBound = "BOUND"
	// StateMoving: the table is being moved from Cell to To (migration).
	// The router waits for the move to end (backoff, bounded by the
	// request's retry budget) when the source refuses a request.
	StateMoving = "MOVING"
)

// Entry is the placement of one table name in the directory.
type Entry struct {
	Name string `json:"name"`
	Cell string `json:"cell"`
	// Epoch is the read version of the directory transaction that wrote
	// the binding: it increases each time the name is bound again (after
	// a release, or by a move), and the cells refuse a creation under an
	// epoch older than the one they know for the name (Binder).
	Epoch int64  `json:"epoch"`
	State string `json:"state"`
	// To is the target cell of a move (StateMoving).
	To string `json:"to,omitempty"`
	// Group is the co-location group of the principal that bound it.
	Group string `json:"group,omitempty"`
	// At is the time of the last change (Unix ms).
	At int64 `json:"at"`
	// Token identifies the Bind call that wrote the entry: after an unknown
	// commit result the retried transaction recognises its own binding.
	Token string `json:"token,omitempty"`
	// Pinned: bound by an operator (Pin) before the table exists; the
	// reconciler keeps it while no table holds it.
	Pinned bool `json:"pinned,omitempty"`
}

// same reports whether a and b place a name identically (nil = unbound).
func same(a, b *Entry) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Cell == b.Cell && a.Epoch == b.Epoch && a.State == b.State
}

// CellInfo is a cell registered in the directory (RegisterCells).
type CellInfo struct {
	Name string `json:"name"`
	// Seen is the last time a process serving it started (Unix ms).
	Seen int64 `json:"seen"`
	// Tables counts the names bound to the cell.
	Tables int64 `json:"-"`
}

// Directory maps table names to cells. It lives in the "placement"
// directory of the global root (a small FDB cluster of its own, or the
// cluster of a cell). Keys:
//
//	('t', name)   -> Entry (JSON)
//	('h', group)  -> home cell of a co-location group
//	('n', cell)   -> number of names bound to the cell (atomic add)
//	('c', cell)   -> CellInfo (JSON)
//	('rr')        -> round-robin counter (atomic add)
type Directory struct {
	db  *fdbx.DB
	sub directory.DirectorySubspace
	now func() time.Time
}

// OpenDirectory opens (or creates) the directory under db's root.
func OpenDirectory(ctx context.Context, db *fdbx.DB) (*Directory, error) {
	sub, err := db.Dir(ctx, "placement")
	if err != nil {
		return nil, err
	}
	return &Directory{db: db, sub: sub, now: time.Now}, nil
}

// DB is the database of the directory.
func (d *Directory) DB() *fdbx.DB { return d.db }

func (d *Directory) entryKey(name string) fdb.Key { return d.sub.Pack(tuple.Tuple{"t", name}) }
func (d *Directory) homeKey(group string) fdb.Key { return d.sub.Pack(tuple.Tuple{"h", group}) }
func (d *Directory) countKey(cell string) fdb.Key { return d.sub.Pack(tuple.Tuple{"n", cell}) }
func (d *Directory) cellKey(cell string) fdb.Key  { return d.sub.Pack(tuple.Tuple{"c", cell}) }
func (d *Directory) rrKey() fdb.Key               { return d.sub.Pack(tuple.Tuple{"rr"}) }

func (d *Directory) getTx(tr fdb.ReadTransaction, name string) (*Entry, error) {
	v, err := tr.Get(d.entryKey(name)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var e Entry
	if err := json.Unmarshal(v, &e); err != nil {
		return nil, fmt.Errorf("placement: entry of %q: %w", name, err)
	}
	return &e, nil
}

func (d *Directory) putTx(tr fdb.Transaction, e *Entry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	tr.Set(d.entryKey(e.Name), b)
	return nil
}

// Get reads the entry of name (nil when unbound), bypassing every cache.
func (d *Directory) Get(ctx context.Context, name string) (*Entry, error) {
	return fdbx.Read(ctx, d.db, func(tr fdb.ReadTransaction) (*Entry, error) { return d.getTx(tr, name) })
}

// Chooser picks the cell of a new binding in the directory transaction
// (Policy.Choose with the request filled in).
type Chooser func(tr fdb.Transaction) (string, error)

// Bind returns the entry of name, binding it first with choose when it is
// unbound. created tells whether this call wrote the binding (also after
// an unknown commit result: the entry carries the call's token).
func (d *Directory) Bind(ctx context.Context, name, group string, choose Chooser) (e *Entry, created bool, err error) {
	token := protocol.NewUUID()
	type res struct {
		e       *Entry
		created bool
	}
	r, err := fdbx.Run(ctx, d.db, func(tr fdb.Transaction) (res, error) {
		cur, err := d.getTx(tr, name)
		if err != nil {
			return res{}, err
		}
		if cur != nil {
			return res{cur, cur.Token == token}, nil
		}
		cell, err := choose(tr)
		if err != nil {
			return res{}, err
		}
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return res{}, err
		}
		e := &Entry{Name: name, Cell: cell, Epoch: rv, State: StateBound, Group: group, At: d.now().UnixMilli(), Token: token}
		if err := d.putTx(tr, e); err != nil {
			return res{}, err
		}
		fdbx.AddInt64(tr, d.countKey(cell), 1)
		return res{e, true}, nil
	})
	return r.e, r.created, err
}

// Pin binds name to cell before its creation (dynafdbctl placement pin):
// the binding is marked Pinned, so that the reconciler does not release
// it while the table does not exist. A name already bound elsewhere is
// returned as it is (moving a table is a migration).
func (d *Directory) Pin(ctx context.Context, name, cell string) (*Entry, bool, error) {
	e, created, err := d.Bind(ctx, name, "", func(fdb.Transaction) (string, error) { return cell, nil })
	if err != nil || e.Cell != cell || e.Pinned {
		return e, created, err
	}
	e, err = d.Update(ctx, name, func(cur *Entry, _ int64) (*Entry, error) {
		if cur == nil || cur.Cell != cell || cur.Epoch != e.Epoch {
			return cur, nil
		}
		cur.Pinned = true
		return cur, nil
	})
	return e, created, err
}

// Release removes the binding of name if it is still the one of epoch
// (compare and delete: idempotent). Call it only once the cell has
// refused every future creation under that epoch (Binder.ReleaseTx).
func (d *Directory) Release(ctx context.Context, name string, epoch int64) (bool, error) {
	return fdbx.Run(ctx, d.db, func(tr fdb.Transaction) (bool, error) {
		cur, err := d.getTx(tr, name)
		if err != nil || cur == nil || cur.Epoch != epoch {
			return false, err
		}
		tr.Clear(d.entryKey(name))
		fdbx.AddInt64(tr, d.countKey(cur.Cell), -1)
		return true, nil
	})
}

// Update changes the entry of name in a transaction (migration: MOVING,
// then the new cell and epoch). fn gets a copy of the current entry (nil
// when unbound) and the transaction's read version (the new epoch, when
// the cell changes); it returns the entry to write (nil deletes it) or an
// error. Counters follow the cell.
func (d *Directory) Update(ctx context.Context, name string, fn func(cur *Entry, readVersion int64) (*Entry, error)) (*Entry, error) {
	return fdbx.Run(ctx, d.db, func(tr fdb.Transaction) (*Entry, error) {
		cur, err := d.getTx(tr, name)
		if err != nil {
			return nil, err
		}
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return nil, err
		}
		var arg *Entry
		if cur != nil {
			c := *cur
			arg = &c
		}
		next, err := fn(arg, rv)
		if err != nil {
			return nil, err
		}
		if cur != nil {
			fdbx.AddInt64(tr, d.countKey(cur.Cell), -1)
		}
		if next == nil {
			tr.Clear(d.entryKey(name))
			return nil, nil
		}
		next.Name = name
		next.At = d.now().UnixMilli()
		if next.State == "" {
			next.State = StateBound
		}
		if err := d.putTx(tr, next); err != nil {
			return nil, err
		}
		fdbx.AddInt64(tr, d.countKey(next.Cell), 1)
		return next, nil
	})
}

// List returns up to limit entries after name after (exclusive), in name
// order, and whether more exist.
func (d *Directory) List(ctx context.Context, after string, limit int) ([]*Entry, bool, error) {
	type page struct {
		es   []*Entry
		more bool
	}
	p, err := fdbx.Read(ctx, d.db, func(tr fdb.ReadTransaction) (page, error) {
		return d.listTx(tr, after, limit)
	})
	return p.es, p.more, err
}

func (d *Directory) listTx(tr fdb.ReadTransaction, after string, limit int) (struct {
	es   []*Entry
	more bool
}, error) {
	var p struct {
		es   []*Entry
		more bool
	}
	sub := d.sub.Sub("t")
	b, e := sub.FDBRangeKeys()
	begin := b.FDBKey()
	if after != "" {
		begin = append(d.entryKey(after), 0)
	}
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: e}, fdb.RangeOptions{Limit: limit + 1, Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
	if err != nil {
		return p, err
	}
	for _, kv := range kvs {
		var en Entry
		if err := json.Unmarshal(kv.Value, &en); err != nil {
			return p, fmt.Errorf("placement: entry %x: %w", kv.Key, err)
		}
		p.es = append(p.es, &en)
	}
	if len(p.es) > limit {
		p.es, p.more = p.es[:limit], true
	}
	return p, nil
}

// Counts returns the number of names bound to each cell (snapshot).
func (d *Directory) Counts(tr fdb.ReadTransaction) (map[string]int64, error) {
	b, e := d.sub.Sub("n").FDBRangeKeys()
	kvs, err := fdbx.ReadAll(tr.Snapshot(), b.FDBKey(), e.FDBKey())
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for _, kv := range kvs {
		t, err := d.sub.Unpack(kv.Key)
		if err != nil || len(t) != 2 {
			continue
		}
		if c, ok := t[1].(string); ok {
			out[c] = fdbx.DecodeInt64(kv.Value)
		}
	}
	return out, nil
}

// Home returns the home cell of a co-location group ("" when none), with
// a read conflict when tr writes: two first tables of a group bound at
// once agree on one home.
func (d *Directory) Home(tr fdb.ReadTransaction, group string) (string, error) {
	v, err := tr.Get(d.homeKey(group)).Get()
	return string(v), err
}

// SetHomeTx sets the home cell of a group.
func (d *Directory) SetHomeTx(tr fdb.Transaction, group, cell string) {
	tr.Set(d.homeKey(group), []byte(cell))
}

// SetHome sets (cell != "") or removes the home cell of a group (admin).
func (d *Directory) SetHome(ctx context.Context, group, cell string) error {
	_, err := fdbx.Run(ctx, d.db, func(tr fdb.Transaction) (struct{}, error) {
		if cell == "" {
			tr.Clear(d.homeKey(group))
		} else {
			d.SetHomeTx(tr, group, cell)
		}
		return struct{}{}, nil
	})
	return err
}

// Homes lists the co-location groups and their home cell.
func (d *Directory) Homes(ctx context.Context) (map[string]string, error) {
	return fdbx.Read(ctx, d.db, func(tr fdb.ReadTransaction) (map[string]string, error) {
		b, e := d.sub.Sub("h").FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		out := map[string]string{}
		for _, kv := range kvs {
			t, err := d.sub.Unpack(kv.Key)
			if err != nil || len(t) != 2 {
				continue
			}
			if g, ok := t[1].(string); ok {
				out[g] = string(kv.Value)
			}
		}
		return out, nil
	})
}

// nextRoundRobin returns a counter value for round robin (no conflict:
// concurrent binds may get the same value).
func (d *Directory) nextRoundRobin(tr fdb.Transaction) (int64, error) {
	v, err := tr.Snapshot().Get(d.rrKey()).Get()
	if err != nil {
		return 0, err
	}
	fdbx.AddInt64(tr, d.rrKey(), 1)
	return fdbx.DecodeInt64(v), nil
}

// RegisterCells records the cells a process serves (dynafdbctl placement
// cells lists them).
func (d *Directory) RegisterCells(ctx context.Context, names []string) error {
	now := d.now().UnixMilli()
	_, err := fdbx.Run(ctx, d.db, func(tr fdb.Transaction) (struct{}, error) {
		for _, n := range names {
			b, err := json.Marshal(CellInfo{Name: n, Seen: now})
			if err != nil {
				return struct{}{}, err
			}
			tr.Set(d.cellKey(n), b)
		}
		return struct{}{}, nil
	})
	return err
}

// Cells lists the registered cells with their number of bound names (a
// cell with bindings but never registered is listed too).
func (d *Directory) Cells(ctx context.Context) ([]CellInfo, error) {
	return fdbx.Read(ctx, d.db, func(tr fdb.ReadTransaction) ([]CellInfo, error) {
		b, e := d.sub.Sub("c").FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		counts, err := d.Counts(tr)
		if err != nil {
			return nil, err
		}
		byName := map[string]*CellInfo{}
		var out []CellInfo
		for _, kv := range kvs {
			var c CellInfo
			if err := json.Unmarshal(kv.Value, &c); err != nil {
				continue
			}
			c.Tables = counts[c.Name]
			out = append(out, c)
		}
		for i := range out {
			byName[out[i].Name] = &out[i]
		}
		for n, k := range counts {
			if byName[n] == nil && k != 0 {
				out = append(out, CellInfo{Name: n, Tables: k})
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		return out, nil
	})
}
