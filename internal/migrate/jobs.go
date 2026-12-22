package migrate

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Job kinds. Copy and catch-up run in the target cell's queue: their steps
// read the source (snapshot reads, no effect there) and write the target
// in the step's transaction, with the task's lease and progress, after
// checking the Inbound record: a step is applied at most once, and
// nothing is written for a move that was aborted or has moved on.
const (
	// KindCopy copies the source's items into the target, one task per
	// segment of the item space (params: copyParams).
	KindCopy = "migrate.copy"
	// KindCatchup replays one round of the source's journal into the
	// target, one task per journal shard (params: roundParams).
	KindCatchup = "migrate.catchup"
	// KindCleanup removes, in every cell, the data of tables that moved
	// away longer than the grace period ago.
	KindCleanup = "migrate.cleanup"
)

// OriginOp is engine.Origin.Op of the writes of a move (Service set).
const OriginOp = "MigrateTable"

type copyParams struct {
	ID      string `json:"id"`
	Table   string `json:"table"`
	TableID string `json:"tableId"`
	From    string `json:"from"`
}

type roundParams struct {
	ID      string            `json:"id"`
	Table   string            `json:"table"`
	TableID string            `json:"tableId"`
	From    string            `json:"from"`
	Round   int               `json:"round"`
	Begin   keys.Versionstamp `json:"begin"`
	End     keys.Versionstamp `json:"end"`
}

// taskStats is the State of a copy or catch-up task.
type taskStats struct {
	Items int64 `json:"items,omitempty"`
	Bytes int64 `json:"bytes,omitempty"`
}

func decodeParams[T any](j *jobs.Job) (T, error) {
	var p T
	if err := json.Unmarshal(j.Params, &p); err != nil {
		return p, fmt.Errorf("migrate: job %s params: %w", j.ID, err)
	}
	return p, nil
}

func addStats(task *jobs.Task, items, bytes int64) (json.RawMessage, error) {
	var st taskStats
	if len(task.State) > 0 {
		if err := json.Unmarshal(task.State, &st); err != nil {
			return nil, err
		}
	}
	st.Items += items
	st.Bytes += bytes
	return json.Marshal(st)
}

func (m *Migrator) moveTx(tr fdb.Transaction) *engine.Tx {
	return engine.NewTx(tr, engine.Origin{Op: OriginOp, Service: true}, m.cfg.Now())
}

func (m *Migrator) copyStep(c *cell) func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
	return func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		p, err := decodeParams[copyParams](task.Job)
		if err != nil {
			return jobs.Step{}, err
		}
		in, err := c.inbound(tr, p.TableID)
		if err != nil {
			return jobs.Step{}, err
		}
		if in == nil || in.ID != p.ID || in.State != inCopying {
			return jobs.Step{Done: true}, nil
		}
		src := m.cells[p.From]
		if src == nil {
			return jobs.Step{}, fmt.Errorf("migrate: unknown source cell %q", p.From)
		}
		begin := task.Begin
		if task.Cursor != nil {
			begin = task.Cursor
		}
		view := &catalog.Table{Name: in.Name, ID: p.TableID, Prefix: in.SrcPrefix, KeySchema: in.Desc.KeySchema}
		type page struct {
			items []types.Item
			bytes int64
			next  []byte
		}
		pg, err := fdbx.Read(ctx, src.db, func(rt fdb.ReadTransaction) (page, error) {
			var pg page
			res, err := engine.ScanItems(rt, view, engine.RangeOptions{Begin: begin, End: task.End, Limit: m.cfg.StepItems, MaxBytes: m.cfg.StepBytes, Snapshot: true},
				func(r engine.ItemRecord) (bool, error) {
					pg.items = append(pg.items, r.Item)
					pg.bytes += int64(r.Size)
					return true, nil
				})
			if err != nil {
				return pg, err
			}
			if res.More {
				pg.next = res.ResumeBegin
			}
			return pg, nil
		})
		if err != nil {
			return jobs.Step{}, err
		}
		if err := c.srv.Backup().PutItemsTx(ctx, m.moveTx(tr), in.Desc, pg.items, true); err != nil {
			return jobs.Step{}, err
		}
		st, err := addStats(task, int64(len(pg.items)), pg.bytes)
		if err != nil {
			return jobs.Step{}, err
		}
		return jobs.Step{Cursor: pg.next, State: st, Done: pg.next == nil}, nil
	}
}

func (m *Migrator) catchupStep(c *cell) func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
	return func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		p, err := decodeParams[roundParams](task.Job)
		if err != nil {
			return jobs.Step{}, err
		}
		in, err := c.inbound(tr, p.TableID)
		if err != nil {
			return jobs.Step{}, err
		}
		if in == nil || in.ID != p.ID || in.State != inCopying || in.Round != p.Round {
			return jobs.Step{Done: true}, nil
		}
		src := m.cells[p.From]
		if src == nil {
			return jobs.Step{}, fmt.Errorf("migrate: unknown source cell %q", p.From)
		}
		bs := src.srv.Backup()
		begin := task.Cursor
		if begin == nil {
			begin = bs.JournalKey(p.TableID, task.Index, p.Begin)
		}
		type page struct {
			ch   []backup.Change
			next []byte
			more bool
		}
		pg, err := fdbx.Read(ctx, src.db, func(rt fdb.ReadTransaction) (page, error) {
			ch, next, more, err := bs.ReadJournal(rt.Snapshot(), p.TableID, task.Index, begin, p.End, m.cfg.StepRecords, m.cfg.StepBytes)
			return page{ch, next, more}, err
		})
		if err != nil {
			return jobs.Step{}, err
		}
		if err := c.srv.Backup().ApplyChangesTx(ctx, m.moveTx(tr), in.Desc, pg.ch); err != nil {
			return jobs.Step{}, err
		}
		st, err := addStats(task, int64(len(pg.ch)), 0)
		if err != nil {
			return jobs.Step{}, err
		}
		if !pg.more {
			return jobs.Step{State: st, Done: true}, nil
		}
		return jobs.Step{Cursor: pg.next, State: st}, nil
	}
}

// sumTasks adds up the stats of a job's tasks.
func sumTasks(ctx context.Context, q *jobs.Queue, id string) (taskStats, error) {
	var out taskStats
	ts, err := q.Tasks(ctx, id)
	if err != nil {
		return out, err
	}
	for _, t := range ts {
		var st taskStats
		if len(t.State) > 0 && json.Unmarshal(t.State, &st) == nil {
			out.Items += st.Items
			out.Bytes += st.Bytes
		}
	}
	return out, nil
}

// cleanupStep removes one moved-away table per step whose grace period
// is over.
func (m *Migrator) cleanupStep(c *cell) func(context.Context, fdb.Transaction, *jobs.Task) (jobs.Step, error) {
	return func(_ context.Context, tr fdb.Transaction, _ *jobs.Task) (jobs.Step, error) {
		outs, err := c.outbounds(tr.Snapshot())
		if err != nil {
			return jobs.Step{}, err
		}
		cutoff := m.cfg.Now().Add(-m.cfg.CleanupGrace).UnixMilli()
		for id, o := range outs {
			if o.State != outMovedAway || o.MovedMs > cutoff {
				continue
			}
			done, err := m.cleanupTx(c, tr, id, o)
			if err != nil {
				return jobs.Step{}, err
			}
			if done {
				return jobs.Step{}, nil // one per step; the next step looks again
			}
		}
		return jobs.Step{Done: true}, nil
	}
}

// cleanupTx removes from cell c what table id left there when it moved
// away (o): prefix and counters, stream records and boundaries, journal
// and PITR history, then the Outbound record. It reports false, changing
// nothing, while something still needs them (a backup being taken, a
// restore reading the history) or when the table is back in c.
func (m *Migrator) cleanupTx(c *cell, tr fdb.Transaction, id string, o *Outbound) (bool, error) {
	in, err := c.inbound(tr, id)
	if err != nil {
		return false, err
	}
	cur, err := c.cat.ReadForUpdate(tr, o.Name)
	if err != nil {
		return false, err
	}
	if in != nil || (cur != nil && cur.ID == id) {
		return false, nil
	}
	ok, err := c.srv.Backup().ForgetTableTx(tr, id)
	if err != nil || !ok {
		return false, err
	}
	if err := c.cat.ClearMovedTx(tr, o.Name, id); err != nil {
		return false, err
	}
	if err := c.streams.ForgetTx(tr, id); err != nil {
		return false, err
	}
	tr.Clear(c.outKey(id))
	tr.Clear(c.fvKey(id))
	return true, nil
}
