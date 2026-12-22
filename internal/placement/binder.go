package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// ExtName is the descriptor extension (catalog.Table.Ext) where a table
// created under placement records the epoch of its binding.
const ExtName = "placement"

// Ext is the content of Table.Ext[ExtName].
type Ext struct {
	Epoch int64 `json:"epoch"`
}

// Binding is the cell's own record of a name ('b', name) in the cell's
// "placement" directory. Live: tables of that name may be created in this
// cell under Epoch. Not live (a tombstone): the binding of Epoch was
// released (or the table moved away, Moved naming the target): no table
// may be created under Epoch or an older epoch any more.
type Binding struct {
	Epoch int64  `json:"epoch"`
	Live  bool   `json:"live"`
	At    int64  `json:"at"` // Unix ms of the last change
	Moved string `json:"moved,omitempty"`
}

// ErrNotBound is the error of a creation refused by a cell's create guard:
// the name has no live binding there (released, moved, or never bound).
// The router binds again and retries; it never reaches a client.
type ErrNotBound struct{ Name, Cell string }

func (e *ErrNotBound) Error() string {
	return fmt.Sprintf("placement: table %q is not bound to cell %q", e.Name, e.Cell)
}

// ErrStaleEpoch is returned by Ensure when the cell knows a newer epoch for
// the name, or a tombstone of this one: the directory entry used is out of
// date (or its release did not finish).
type ErrStaleEpoch struct {
	Name, Cell string
	Epoch      int64
	Known      Binding
}

func (e *ErrStaleEpoch) Error() string {
	return fmt.Sprintf("placement: epoch %d of table %q is stale in cell %q (cell has epoch %d, live %v)", e.Epoch, e.Name, e.Cell, e.Known.Epoch, e.Known.Live)
}

// Binder keeps a cell's bindings and guards its table creations.
type Binder struct {
	cell string
	db   *fdbx.DB
	cat  *catalog.Catalog
	sub  directory.DirectorySubspace
	now  func() time.Time
}

// NewBinder opens the "placement" directory of the cell of cat.
func NewBinder(ctx context.Context, cell string, cat *catalog.Catalog) (*Binder, error) {
	sub, err := cat.DB().Dir(ctx, "placement")
	if err != nil {
		return nil, err
	}
	return &Binder{cell: cell, db: cat.DB(), cat: cat, sub: sub, now: time.Now}, nil
}

// Cell is the cell's name.
func (b *Binder) Cell() string { return b.cell }

func (b *Binder) key(name string) fdb.Key { return b.sub.Pack(tuple.Tuple{"b", name}) }

// GetTx reads the binding of name (nil when the cell never saw it), with a
// read conflict when tr writes.
func (b *Binder) GetTx(tr fdb.ReadTransaction, name string) (*Binding, error) {
	v, err := tr.Get(b.key(name)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var x Binding
	if err := json.Unmarshal(v, &x); err != nil {
		return nil, fmt.Errorf("placement: binding of %q in %s: %w", name, b.cell, err)
	}
	return &x, nil
}

func (b *Binder) putTx(tr fdb.Transaction, name string, x Binding) error {
	x.At = b.now().UnixMilli()
	v, err := json.Marshal(x)
	if err != nil {
		return err
	}
	tr.Set(b.key(name), v)
	return nil
}

// Guard is the catalog's create guard: a table is created only under a
// live binding of its name, read in the creating transaction (a release
// committed before conflicts with it, one committed after finds the
// descriptor and keeps the binding). It stamps the epoch in the
// descriptor (Ext).
func (b *Binder) Guard() catalog.CreateGuard {
	return func(tr fdb.Transaction, t *catalog.Table) error {
		x, err := b.GetTx(tr, t.Name)
		if err != nil {
			return err
		}
		if x == nil || !x.Live {
			return &ErrNotBound{Name: t.Name, Cell: b.cell}
		}
		return t.SetExt(ExtName, Ext{Epoch: x.Epoch})
	}
}

// EnsureTx makes the binding of name live under epoch: a newer epoch
// replaces an older binding (live or not); the same live epoch is kept; a
// tombstone of this epoch or a newer epoch is ErrStaleEpoch.
func (b *Binder) EnsureTx(tr fdb.Transaction, name string, epoch int64) error {
	cur, err := b.GetTx(tr, name)
	if err != nil {
		return err
	}
	switch {
	case cur == nil || cur.Epoch < epoch:
		return b.putTx(tr, name, Binding{Epoch: epoch, Live: true})
	case cur.Epoch == epoch && cur.Live:
		return nil
	default:
		return &ErrStaleEpoch{Name: name, Cell: b.cell, Epoch: epoch, Known: *cur}
	}
}

// Ensure is EnsureTx in its own transaction (idempotent).
func (b *Binder) Ensure(ctx context.Context, name string, epoch int64) error {
	_, err := fdbx.Run(ctx, b.db, func(tr fdb.Transaction) (struct{}, error) {
		return struct{}{}, b.EnsureTx(tr, name, epoch)
	})
	return err
}

// ReleaseTx ends the binding of name under epoch in this cell when the cell
// has no table of that name (in any status: a DELETING table still holds
// its name, as with one cell): it writes a tombstone, after which no
// creation under epoch can commit, and reports true; the directory entry
// may then be removed. It reports false, changing nothing, when a table
// of that name exists. A binding already at a newer epoch is left alone
// (true: epoch is dead here anyway).
func (b *Binder) ReleaseTx(tr fdb.Transaction, name string, epoch int64) (bool, error) {
	t, err := b.cat.ReadForUpdate(tr, name)
	if err != nil {
		return false, err
	}
	if t != nil {
		return false, nil
	}
	cur, err := b.GetTx(tr, name)
	if err != nil {
		return false, err
	}
	if cur != nil && cur.Epoch > epoch {
		return true, nil
	}
	if cur != nil && !cur.Live && cur.Epoch == epoch {
		return true, nil
	}
	return true, b.putTx(tr, name, Binding{Epoch: epoch, Live: false})
}

// TombstoneTx ends the binding of name in this cell whatever the
// descriptor (migration: the table is fenced and moves to cell moved).
// Creations under epoch or older are refused from then on.
func (b *Binder) TombstoneTx(tr fdb.Transaction, name string, epoch int64, moved string) error {
	cur, err := b.GetTx(tr, name)
	if err != nil {
		return err
	}
	if cur != nil && cur.Epoch > epoch {
		epoch = cur.Epoch
	}
	return b.putTx(tr, name, Binding{Epoch: epoch, Live: false, Moved: moved})
}

// GCTombstones removes up to limit tombstones older than before, after
// name after; it returns the last name looked at ("" at the end).
func (b *Binder) GCTombstones(ctx context.Context, before time.Time, after string, limit int) (string, int, error) {
	type res struct {
		last string
		n    int
	}
	r, err := fdbx.Run(ctx, b.db, func(tr fdb.Transaction) (res, error) {
		sub := b.sub.Sub("b")
		bk, ek := sub.FDBRangeKeys()
		begin := bk.FDBKey()
		if after != "" {
			begin = append(b.key(after), 0)
		}
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: ek}, fdb.RangeOptions{Limit: limit}).GetSliceWithError()
		if err != nil {
			return res{}, err
		}
		var out res
		for _, kv := range kvs {
			t, err := b.sub.Unpack(kv.Key)
			if err != nil || len(t) != 2 {
				continue
			}
			name, _ := t[1].(string)
			out.last = name
			var x Binding
			if json.Unmarshal(kv.Value, &x) != nil || x.Live || x.At >= before.UnixMilli() {
				continue
			}
			tr.Clear(kv.Key)
			out.n++
		}
		if len(kvs) < limit {
			out.last = ""
		}
		return out, nil
	})
	return r.last, r.n, err
}

// isNotBound reports whether err is a create guard refusal.
func isNotBound(err error) bool {
	var nb *ErrNotBound
	return errors.As(err, &nb)
}

func isStale(err error) bool {
	var se *ErrStaleEpoch
	return errors.As(err, &se)
}
