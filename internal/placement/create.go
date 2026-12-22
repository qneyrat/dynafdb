package placement

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// maxBindAttempts bounds the bind / ensure / create loop of a creation (a
// concurrent release or move makes it start over).
const maxBindAttempts = 8

// choose returns the Chooser of a new table for the router's policy.
func (r *Router) choose(p Policy, name, group string) Chooser {
	return func(tr fdb.Transaction) (string, error) {
		return p.Choose(tr, r.dir, Request{Table: name, Group: group, Cells: r.names})
	}
}

// createTable routes CreateTable and ImportTable: the name is bound in the
// directory (policy, co-location), the binding made live in the chosen
// cell, then the cell creates the table, its create guard checking the
// binding in the creating transaction. Two creations of one name reach the
// same cell, whose own uniqueness check decides between them exactly as
// with one cell (ResourceInUseException). A creation this call bound and
// that failed releases the name again (best effort; the reconciler
// releases what is left after a crash).
func (r *Router) createTable(nameOf func(refs) string) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (any, error) {
		name := nameOf(readRefs(req.Body))
		if !catalog.ValidTableName(name) {
			// Invalid or missing: the cell refuses it (its validation order).
			return r.dispatchDefault(ctx, req)
		}
		return r.createIn(ctx, req, name, r.cfg.Policy, nil)
	}
}

// createIn binds name with policy p and runs req (a creation of name) in
// the bound cell. When the name is already bound to another cell than the
// one p imposes (Fixed: restores), elsewhere decides: it gets the cell
// holding the name and the entry, and returns the answer to send.
func (r *Router) createIn(ctx context.Context, req *protocol.Request, name string, p Policy,
	elsewhere func(ctx context.Context, holder *cellRef, e *Entry) (any, error, bool)) (any, error) {
	group := GroupOf(req.Principal)
	var (
		out any
		err error
	)
	deadline := time.Now().Add(r.budget())
	wait := 10 * time.Millisecond
	for attempt := 0; attempt < maxBindAttempts; attempt++ {
		e, mine, berr := r.dir.Bind(ctx, name, group, r.choose(p, name, group))
		if berr != nil {
			return nil, r.mapErr(berr)
		}
		if mine {
			r.stats.Binds.Add(1)
		}
		r.cache.put(name, e)
		if e.State == StateMoving {
			// The table exists, it is being moved: the name is taken.
			return nil, takenErr(req.Operation, name)
		}
		c, cerr := r.cellOf(e)
		if cerr != nil {
			return nil, cerr
		}
		if f, ok := p.(Fixed); ok && string(f) != e.Cell && elsewhere != nil {
			o, err, done := elsewhere(ctx, c, e)
			if done {
				return o, err
			}
			continue // the other binding was released: bind again
		}
		if eerr := c.binder.Ensure(ctx, name, e.Epoch); eerr != nil {
			var se *ErrStaleEpoch
			if errors.As(eerr, &se) {
				if se.Known.Moved != "" {
					// Fenced by a move whose directory step is not visible
					// yet: never release, look again shortly.
					if !sleepUntil(ctx, &wait, deadline) {
						return nil, protocol.NewServiceUnavailable("")
					}
					continue
				}
				// The cell released this epoch (or knows a newer one):
				// finish the release in the directory and bind again.
				_, _ = r.dir.Release(ctx, name, e.Epoch)
				continue
			}
			return nil, r.mapErr(eerr)
		}
		out, err = c.srv.Dispatch(ctx, req)
		if isNotBound(err) {
			continue // released meanwhile (reconciler, failed creation)
		}
		if err != nil && mine {
			r.releaseIfUnused(ctx, name, e)
		}
		return out, err
	}
	r.log.Warn("placement: creation kept losing its binding", "table", name)
	return nil, protocol.NewServiceUnavailable("")
}

// takenErr is the answer of a creation whose name belongs to a table being
// moved: the table exists.
func takenErr(op, name string) error {
	switch op {
	case "RestoreTableFromBackup", "RestoreTableToPointInTime":
		return backup.TargetTaken(&catalog.Table{Name: name, Status: catalog.StatusActive}, name)
	}
	return protocol.NewResourceInUseException(catalog.MsgTableExists)
}

// releaseIfUnused releases the binding e of name when its cell holds no
// table of that name: the cell writes a tombstone first (no creation under
// e.Epoch can commit after it), then the directory entry is removed if it
// is still e. Errors are logged: the reconciler retries later.
func (r *Router) releaseIfUnused(ctx context.Context, name string, e *Entry) bool {
	c := r.byName[e.Cell]
	if c == nil {
		return false
	}
	ok, err := fdbx.Run(ctx, c.srv.Catalog.DB(), func(tr fdb.Transaction) (bool, error) {
		return c.binder.ReleaseTx(tr, name, e.Epoch)
	})
	if err != nil || !ok {
		if err != nil {
			r.log.Warn("placement: release in cell", "table", name, "cell", e.Cell, "err", err)
		}
		return false
	}
	done, err := r.dir.Release(ctx, name, e.Epoch)
	if err != nil {
		r.log.Warn("placement: release in directory", "table", name, "err", err)
		return false
	}
	if done {
		r.stats.Releases.Add(1)
	}
	r.cache.put(name, nil)
	return true
}

// deleteTable routes DeleteTable to the table's cell, then releases the
// name once the table is gone from it (at once when the drop finished in
// the request, which is the usual case; the reconciler does it after a
// drop kept DELETING by a backup in progress).
func (r *Router) deleteTable(ctx context.Context, req *protocol.Request) (any, error) {
	name := tableOf(str(readRefs(req.Body).TableName))
	if name == "" {
		return r.dispatchDefault(ctx, req)
	}
	out, err, e := r.routeOne(ctx, req, name)
	if err == nil && e != nil && e.State == StateBound {
		r.releaseIfUnused(ctx, name, e)
	}
	return out, err
}

// restoreFromBackup routes RestoreTableFromBackup to the cell that holds
// the backup (the cell of the table named in its ARN, else any cell that
// knows it), and creates the target table there.
func (r *Router) restoreFromBackup(ctx context.Context, req *protocol.Request) (any, error) {
	x := readRefs(req.Body)
	src := r.findBackupCell(ctx, req, str(x.BackupArn))
	return r.restoreIn(ctx, req, src, str(x.TargetTableName))
}

// restoreToPointInTime routes RestoreTableToPointInTime to the cell of the
// source table and creates the target table there.
func (r *Router) restoreToPointInTime(ctx context.Context, req *protocol.Request) (any, error) {
	x := readRefs(req.Body)
	source := str(x.SourceTableName)
	if source == "" {
		source = tableFromARN(str(x.SourceTableArn))
	}
	src := r.cells[0]
	if source != "" {
		e, err := r.locate(ctx, source)
		if err != nil {
			return nil, r.mapErr(err)
		}
		if c, err := r.cellOf(e); err == nil {
			src = c
		}
	}
	return r.restoreIn(ctx, req, src, str(x.TargetTableName))
}

// restoreIn runs a restore whose data is in cell src and whose new table is
// target. A target bound to another cell: the restore runs in src
// unbound, which validates everything and stops at the create guard;
// then the target's own cell decides: a table there is the answer the
// restore gives for a taken name (backup.TargetTaken), no table means a
// stale binding, released before binding again to src.
func (r *Router) restoreIn(ctx context.Context, req *protocol.Request, src *cellRef, target string) (any, error) {
	if !catalog.ValidTableName(target) {
		return src.srv.Dispatch(ctx, req)
	}
	return r.createIn(ctx, req, target, Fixed(src.name), func(ctx context.Context, holder *cellRef, e *Entry) (any, error, bool) {
		out, err := src.srv.Dispatch(ctx, req)
		if !isNotBound(err) {
			return out, err, true // a validation error, or the backup/source is missing
		}
		cur, lerr := fdbx.Read(ctx, holder.srv.Catalog.DB(), func(tr fdb.ReadTransaction) (*catalog.Table, error) {
			return holder.srv.Catalog.Lookup(tr, target)
		})
		if lerr != nil {
			return nil, r.mapErr(lerr), true
		}
		if cur != nil {
			return nil, backup.TargetTaken(cur, target), true
		}
		if !r.releaseIfUnused(ctx, target, e) {
			return nil, protocol.NewServiceUnavailable(""), true
		}
		return nil, nil, false
	})
}

// findBackupCell returns the cell that knows a backup ARN (DescribeBackup
// answers it), the cell of its table first; the default cell when none
// does (it then refuses the restore with its own error).
func (r *Router) findBackupCell(ctx context.Context, req *protocol.Request, arn string) *cellRef {
	order := r.cells
	if name := tableFromARN(arn); name != "" {
		if e, err := r.locate(ctx, name); err == nil {
			if c, err := r.cellOf(e); err == nil {
				order = append([]*cellRef{c}, r.cells...)
			}
		}
	}
	body, _ := json.Marshal(map[string]string{"BackupArn": arn})
	probe := withBody(req, body)
	probe.Operation = "DescribeBackup"
	probe.Target = protocol.TargetPrefixDynamoDB + "DescribeBackup"
	seen := map[*cellRef]bool{}
	for _, c := range order {
		if seen[c] {
			continue
		}
		seen[c] = true
		if _, err := c.srv.Dispatch(ctx, probe); err == nil {
			return c
		}
	}
	return r.cells[0]
}

// adopt binds the tables the cells hold without a live binding (created
// by a single-cell process before the cells were put behind a router), to
// the cell that holds them. A name held by two cells is logged and left to
// the operator. Once every table is bound, a start costs one read per 100
// tables and cell.
func (r *Router) adopt(ctx context.Context) error {
	for _, c := range r.cells {
		after := ""
		for {
			type page struct {
				names   []string
				unbound []string
				more    bool
			}
			p, err := fdbx.Read(ctx, c.srv.Catalog.DB(), func(tr fdb.ReadTransaction) (page, error) {
				names, more, err := c.srv.Catalog.ListNames(tr, after, 100)
				if err != nil {
					return page{}, err
				}
				p := page{names: names, more: more}
				for _, n := range names {
					b, err := c.binder.GetTx(tr, n)
					if err != nil {
						return page{}, err
					}
					if b == nil || !b.Live {
						p.unbound = append(p.unbound, n)
					}
				}
				return p, nil
			})
			if err != nil {
				return err
			}
			for _, n := range p.unbound {
				e, created, err := r.dir.Bind(ctx, n, "", func(fdb.Transaction) (string, error) { return c.name, nil })
				if err != nil {
					return err
				}
				if e.Cell != c.name {
					r.log.Error("placement: table exists in two cells; the directory keeps the first", "table", n, "bound", e.Cell, "also", c.name)
					continue
				}
				if err := c.binder.Ensure(ctx, n, e.Epoch); err != nil && !isStale(err) {
					return err
				}
				if created {
					r.log.Info("placement: adopted table", "table", n, "cell", c.name)
				}
			}
			if !p.more || len(p.names) == 0 {
				break
			}
			after = p.names[len(p.names)-1]
		}
	}
	return nil
}
