package index

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Job kinds of the index package.
const (
	// KindBackfill fills a GSI created by UpdateTable, one task per segment
	// of the table's item space, then sets it ACTIVE (params: JobParams).
	KindBackfill = "index.backfill"
	// KindDrop removes a DELETING GSI from its table's descriptor (params:
	// JobParams).
	KindDrop = "index.drop"
)

// JobParams identify the index a job works on: the table by name and ID
// (a table deleted and recreated under the same name is another table),
// the index by name and Num (never reused).
type JobParams struct {
	Table   string `json:"table"`
	TableID string `json:"tableId"`
	Index   string `json:"index"`
	Num     uint64 `json:"num"`
}

// Defaults of Manager.
const (
	DefaultSegments  = 16
	DefaultStepItems = 500
	DefaultStepBytes = 1 << 20
)

// Manager runs online GSI creation and deletion: it provides the catalog
// hooks (CatalogHooks) and the job handlers (Register).
type Manager struct {
	Catalog *catalog.Catalog
	// Segments is the number of backfill tasks (ranges of the item space
	// taken by different workers); default DefaultSegments.
	Segments int
	// StepItems and StepBytes bound the items one backfill step reads
	// (one transaction); defaults DefaultStepItems and DefaultStepBytes.
	StepItems, StepBytes int
}

func (m *Manager) segments() int {
	if m.Segments > 0 {
		return m.Segments
	}
	return DefaultSegments
}

// CatalogHooks returns the hooks to install with Catalog.SetIndexHooks.
//
// OnCreate enqueues the KindBackfill job in the UpdateTable transaction:
// the GSI is answered CREATING with Backfilling false, like DynamoDB; the
// job sets Backfilling at its first step and ACTIVE at the end.
//
// OnDelete runs after the catalog cleared the GSI's key space and removed
// it from the descriptor: it puts the index back with status DELETING (so
// UpdateTable and DescribeTable answer DELETING, like DynamoDB) and
// enqueues the KindDrop job, which removes it. Writes ignore DELETING
// indexes, and reads refuse them.
//
// Without a job queue (Catalog.Jobs nil) both do nothing: a created GSI
// stays CREATING and a deleted one disappears at once.
func (m *Manager) CatalogHooks() catalog.IndexHooks {
	return catalog.IndexHooks{
		OnCreate: func(tr fdb.Transaction, t *catalog.Table, ix *catalog.Index) error {
			if m.Catalog.Jobs == nil {
				return nil
			}
			n := m.segments()
			ranges := make([][2][]byte, n)
			for i := range n {
				b, e, err := keys.SegmentRange(t.Prefix, i, n)
				if err != nil {
					return err
				}
				ranges[i] = [2][]byte{b, e}
			}
			_, err := m.Catalog.Jobs.EnqueueTx(tr, KindBackfill, params(t, ix), ranges)
			return err
		},
		OnDelete: func(tr fdb.Transaction, t *catalog.Table, ix *catalog.Index) error {
			if m.Catalog.Jobs == nil {
				return nil
			}
			d := *ix
			d.Status, d.Backfilling = catalog.StatusDeleting, false
			t.GSIs = append(t.GSIs, &d)
			_, err := m.Catalog.Jobs.EnqueueTx(tr, KindDrop, params(t, ix), nil)
			return err
		},
	}
}

func params(t *catalog.Table, ix *catalog.Index) JobParams {
	return JobParams{Table: t.Name, TableID: t.ID, Index: ix.Name, Num: ix.Num}
}

// Register adds the handlers of KindBackfill and KindDrop to reg.
func (m *Manager) Register(reg *jobs.Registry) {
	reg.Register(KindBackfill, jobs.Handler{Step: m.backfillStep, OnComplete: m.backfillDone})
	reg.Register(KindDrop, jobs.Handler{Step: m.dropStep})
}

// find returns the GSI of p in t when t is still the same table.
func find(t *catalog.Table, p JobParams) *catalog.Index {
	if t == nil || t.ID != p.TableID {
		return nil
	}
	for _, ix := range t.GSIs {
		if ix.Name == p.Index && ix.Num == p.Num {
			return ix
		}
	}
	return nil
}

func decodeParams(j *jobs.Job) (JobParams, error) {
	var p JobParams
	if err := json.Unmarshal(j.Params, &p); err != nil {
		return p, fmt.Errorf("index: job %s params: %w", j.ID, err)
	}
	return p, nil
}

// backfillStep writes the entries of one batch of items of the task's
// range. The items are read with normal reads, so a concurrent write of
// one of them makes this step retry; writes made meanwhile maintain the
// CREATING index themselves (Hook), and their entry changes are blind
// writes that commute with the backfill's: the index ends exact. Items
// that do not conform to the index (Conforms) are skipped.
func (m *Manager) backfillStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	t, err := m.Catalog.Lookup(tr, p.Table) // read conflict on the descriptor
	if err != nil {
		return jobs.Step{}, err
	}
	ix := find(t, p)
	if ix == nil || ix.Status != catalog.StatusCreating || t.Status == catalog.StatusDeleting {
		return jobs.Step{Done: true}, nil // index or table gone: nothing to fill
	}
	if !ix.Backfilling {
		// First step of the job: show Backfilling true. The work starts
		// at the next step (do not read the metadata version after Save).
		_, err := m.Catalog.MutateTx(tr, p.Table, func(_ fdb.Transaction, t *catalog.Table) error {
			if g := find(t, p); g != nil {
				g.Backfilling = true
			}
			return nil
		})
		return jobs.Step{Cursor: task.Cursor, State: task.State}, err
	}
	begin := task.Begin
	if task.Cursor != nil {
		begin = task.Cursor
	}
	limit, maxBytes := m.StepItems, m.StepBytes
	if limit <= 0 {
		limit = DefaultStepItems
	}
	if maxBytes <= 0 {
		maxBytes = DefaultStepBytes
	}
	res, err := engine.ScanItems(tr, t, engine.RangeOptions{Begin: begin, End: task.End, Limit: limit, MaxBytes: maxBytes},
		func(r engine.ItemRecord) (bool, error) {
			k, ok, err := EntryKey(t, ix, r.Item)
			if err != nil || !ok {
				return err == nil, err
			}
			tr.Set(fdb.Key(k), nil)
			return true, nil
		})
	if err != nil {
		return jobs.Step{}, err
	}
	if !res.More {
		return jobs.Step{Done: true}, nil
	}
	return jobs.Step{Cursor: res.ResumeBegin}, nil
}

// backfillDone sets the index ACTIVE in the transaction that ends the last
// task.
func (m *Manager) backfillDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decodeParams(j)
	if err != nil {
		return err
	}
	cur, err := m.Catalog.ReadForUpdate(tr, p.Table)
	if err != nil {
		return err
	}
	if ix := find(cur, p); ix == nil || ix.Status != catalog.StatusCreating {
		return nil
	}
	_, err = m.Catalog.MutateTx(tr, p.Table, func(_ fdb.Transaction, t *catalog.Table) error {
		if ix := find(t, p); ix != nil {
			ix.Status, ix.Backfilling = catalog.StatusActive, false
		}
		return nil
	})
	return err
}

// dropStep removes a DELETING GSI from the descriptor and clears its key
// space again (nothing writes it once DELETING; the catalog cleared it in
// the UpdateTable transaction).
func (m *Manager) dropStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decodeParams(task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	cur, err := m.Catalog.ReadForUpdate(tr, p.Table)
	if err != nil {
		return jobs.Step{}, err
	}
	if ix := find(cur, p); ix == nil || ix.Status != catalog.StatusDeleting {
		return jobs.Step{Done: true}, nil
	}
	b, e := keys.ComponentRange(keys.GSISpace(cur.Prefix, p.Num))
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	_, err = m.Catalog.MutateTx(tr, p.Table, func(_ fdb.Transaction, t *catalog.Table) error {
		out := t.GSIs[:0]
		for _, g := range t.GSIs {
			if g.Name != p.Index || g.Num != p.Num {
				out = append(out, g)
			}
		}
		t.GSIs = out
		return nil
	})
	return jobs.Step{Done: true}, err
}
