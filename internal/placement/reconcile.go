package placement

import (
	"context"
	"encoding/json"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// KindReconcile is the periodic job that releases the bindings left
// without a table (a CreateTable that crashed between the directory and
// the cell, or failed and could not release; a DeleteTable whose drop
// finished later) and forgets old tombstones in the cells.
const KindReconcile = "placement.reconcile"

// reconcilePage is the number of directory entries (or tombstones) one
// step looks at.
const reconcilePage = 100

type reconcileState struct {
	// Phase 0 walks the directory, phase 1+i the tombstones of cell i.
	Phase int    `json:"phase"`
	After string `json:"after,omitempty"`
}

// Register adds the reconciler to a jobs registry (that of the first cell:
// the job runs once for the whole router, whichever worker takes it).
// Its steps run transactions on the directory and the cells besides the
// queue's own: each is idempotent (compare-and-delete, tombstones), so a
// step replayed after a lost lease does no harm.
func (r *Router) Register(reg *jobs.Registry) {
	reg.Register(KindReconcile, jobs.Handler{Step: r.reconcileStep})
	reg.Schedule(jobs.Schedule{Kind: KindReconcile, Every: r.cfg.ReconcileEvery})
}

func (r *Router) reconcileStep(ctx context.Context, _ fdb.Transaction, t *jobs.Task) (jobs.Step, error) {
	var st reconcileState
	if len(t.State) > 0 {
		if err := json.Unmarshal(t.State, &st); err != nil {
			return jobs.Step{}, err
		}
	}
	next, done, err := r.reconcileOnce(ctx, st, time.Now())
	if err != nil || done {
		return jobs.Step{Done: done}, err
	}
	b, err := json.Marshal(next)
	return jobs.Step{State: b}, err
}

// reconcileOnce runs one page of the reconciliation from st; done at the
// end of the last phase.
func (r *Router) reconcileOnce(ctx context.Context, st reconcileState, now time.Time) (reconcileState, bool, error) {
	if st.Phase == 0 {
		es, more, err := r.dir.List(ctx, st.After, reconcilePage)
		if err != nil {
			return st, false, err
		}
		if err := r.releaseUnused(ctx, es, now); err != nil {
			return st, false, err
		}
		if more && len(es) > 0 {
			return reconcileState{Phase: 0, After: es[len(es)-1].Name}, false, nil
		}
		return reconcileState{Phase: 1}, len(r.cells) == 0, nil
	}
	i := st.Phase - 1
	if i >= len(r.cells) {
		return st, true, nil
	}
	last, _, err := r.cells[i].binder.GCTombstones(ctx, now.Add(-r.cfg.TombstoneTTL), st.After, reconcilePage)
	if err != nil {
		return st, false, err
	}
	if last != "" {
		return reconcileState{Phase: st.Phase, After: last}, false, nil
	}
	if i+1 >= len(r.cells) {
		return st, true, nil
	}
	return reconcileState{Phase: st.Phase + 1}, false, nil
}

// releaseUnused releases the bound entries older than the grace period
// whose cell holds no table of their name (one read per cell, then one
// release per stale binding).
func (r *Router) releaseUnused(ctx context.Context, es []*Entry, now time.Time) error {
	byCell := map[*cellRef][]*Entry{}
	for _, e := range es {
		if e.State != StateBound || e.Pinned || now.Sub(time.UnixMilli(e.At)) < r.cfg.ReconcileGrace {
			continue
		}
		if c := r.byName[e.Cell]; c != nil {
			byCell[c] = append(byCell[c], e)
		}
	}
	for c, list := range byCell {
		absent, err := fdbx.Read(ctx, c.srv.Catalog.DB(), func(tr fdb.ReadTransaction) ([]*Entry, error) {
			var out []*Entry
			for _, e := range list {
				t, err := c.srv.Catalog.Lookup(tr, e.Name)
				if err != nil {
					return nil, err
				}
				if t == nil {
					out = append(out, e)
				}
			}
			return out, nil
		})
		if err != nil {
			return err
		}
		for _, e := range absent {
			if r.releaseIfUnused(ctx, e.Name, e) {
				r.log.Info("placement: released unused binding", "table", e.Name, "cell", e.Cell, "epoch", e.Epoch)
			}
		}
	}
	return nil
}

// Reconcile runs a whole reconciliation now (tests, dynafdbctl).
func (r *Router) Reconcile(ctx context.Context) error {
	st := reconcileState{}
	now := time.Now()
	for {
		next, done, err := r.reconcileOnce(ctx, st, now)
		if err != nil || done {
			return err
		}
		st = next
	}
}
