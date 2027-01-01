package globaltables

import (
	"context"
	"encoding/json"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Conversion of a regional table to STRONG (decision D18). A STRONG table
// lives in the multi-region cell; a table of the region's own cell gets
// there by being created again in that cell, which dynafdb only does for
// an EMPTY table (moving items between cells is the migration's business,
// not available yet: MsgStrongNotEmpty). In order:
//
//  1. regional cell, one marked transaction (UpdateTable): the table is
//     still empty (its item counters are read, so a concurrent write makes
//     the transaction retry and see it), it becomes DELETING (invisible to
//     the data plane, its name kept) with State.Converting = the new ID,
//     and a KindConvert job is enqueued;
//  2. multi-region cell: the table is created under that ID (CreateTableAs:
//     a replay finds its own table), STRONG, replicas CREATING, and a
//     KindReplica actStrong job settles them;
//  3. regional cell: the DELETING table is dropped (DropTx).
//
// UpdateTable runs 2 and 3 itself before answering; the job finishes them
// after a crash. Between 1 and 2 requests on the table are answered
// ResourceNotFoundException (one transaction of the multi-region cell, a
// few milliseconds; the front then finds the table there). If the name is
// taken in the multi-region cell (a table another region owns), 2 fails:
// the regional table becomes ACTIVE again and the job ends.

type convertParams struct {
	Table string                `json:"table"`
	ID    string                `json:"id"`
	NewID string                `json:"newId"`
	Input *api.CreateTableInput `json:"input"`
	State *State                `json:"state"`
	// Kept from the regional table: tags, deletion protection, creation
	// date (the new table has another TableId and stream ARN).
	Tags      []catalog.Tag `json:"tags,omitempty"`
	Protected bool          `json:"protected,omitempty"`
	Created   time.Time     `json:"created,omitzero"`
}

func (s *Service) convertToStrong(ctx context.Context, c *cell, t0 *catalog.Table, p *plan) (*api.UpdateTableOutput, error) {
	sc := s.cell(Strong)
	if sc == nil {
		return nil, validation(MsgStrongNoCell)
	}
	now := s.now()
	st := &State{Group: protocol.NewUUID(), Version: api.GlobalTableVersion2019, Mode: ModeStrong,
		Replicas: []Replica{newReplica(s.cfg.Region, now, StatusActive)}}
	for _, u := range p.creates {
		st.Replicas = append(st.Replicas, newReplica(*u.Create.RegionName, now, StatusCreating))
	}
	if p.witnessCreate != "" {
		st.Witnesses = []Witness{{Region: p.witnessCreate, Status: StatusCreating}}
	}
	cp := convertParams{Table: t0.Name, ID: t0.ID, NewID: catalog.NewID(), Input: createInput(c.cat, t0, false), State: st,
		Tags: t0.Tags, Protected: t0.DeletionProtection, Created: t0.CreatedAt}
	_, err := catalog.RunMarked(ctx, c.cat, t0, func(tr fdb.Transaction) (struct{}, error) {
		cur, err := c.cat.ReadForUpdate(tr, t0.Name)
		if err != nil {
			return struct{}{}, err
		}
		if cur == nil || cur.ID != t0.ID || cur.Status == catalog.StatusDeleting {
			return struct{}{}, catalog.TableNotFound(t0.Name)
		}
		if cur.Status != catalog.StatusActive || Get(cur) != nil {
			return struct{}{}, protocol.NewResourceInUseException(MsgBusy + cur.Name)
		}
		items, _, err := c.cat.Stats(tr, cur)
		if err != nil {
			return struct{}{}, err
		}
		if items > 0 {
			return struct{}{}, validation(MsgStrongNotEmpty)
		}
		// Stats reads the counters in snapshot: a read conflict on the whole
		// key space of the table makes any write committed since our read
		// version (an item, its counters) abort this transaction, which then
		// sees it. A write committing after us conflicts on the descriptor
		// and finds the table DELETING.
		end, err := fdb.Strinc(cur.Prefix)
		if err != nil {
			return struct{}{}, err
		}
		if err := tr.AddReadConflictRange(fdb.KeyRange{Begin: fdb.Key(cur.Prefix), End: fdb.Key(end)}); err != nil {
			return struct{}{}, err
		}
		t := cur.Clone()
		t.Status = catalog.StatusDeleting
		if err := Put(t, &State{Group: st.Group, Converting: cp.NewID}); err != nil {
			return struct{}{}, err
		}
		if err := c.cat.Save(tr, t); err != nil {
			return struct{}{}, err
		}
		_, err = c.cat.Jobs.EnqueueTx(tr, KindConvert, cp, nil)
		return struct{}{}, err
	})
	if err != nil {
		return nil, err
	}
	if err := s.convert(ctx, c, sc, cp); err != nil {
		return nil, err
	}
	t, items, size, err := lookup(ctx, sc.cat, t0.Name)
	if err != nil {
		return nil, err
	}
	if t == nil || t.ID != cp.NewID {
		return nil, catalog.TableNotFound(t0.Name)
	}
	return &api.UpdateTableOutput{TableDescription: sc.cat.Describe(t, items, size)}, nil
}

// convert runs steps 2 and 3 (idempotent).
func (s *Service) convert(ctx context.Context, c, sc *cell, cp convertParams) error {
	_, err := sc.cat.CreateTableAs(ctx, cp.Input, cp.NewID, func(tr fdb.Transaction, t *catalog.Table) error {
		cp.keep(t)
		if err := Put(t, clone(cp.State)); err != nil {
			return err
		}
		_, err := sc.cat.Jobs.EnqueueTx(tr, KindReplica, replicaParams{Action: actStrong, Table: t.Name, ID: t.ID, Group: cp.State.Group, Region: s.cfg.Region}, nil)
		return err
	})
	if protocol.IsError(err, "ResourceInUseException") {
		// The name is taken in the multi-region cell: undo step 1.
		_, rerr := fdbx.Run(ctx, c.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
			return struct{}{}, s.undoConvert(tr, c, cp)
		})
		if rerr != nil {
			return rerr
		}
		return validation(msgTableInRegion(cp.Table, "the multi-Region strongly consistent cell"))
	}
	if err != nil {
		return err
	}
	_, err = fdbx.Run(ctx, c.cat.DB(), func(tr fdb.Transaction) (struct{}, error) {
		return struct{}{}, c.cat.DropTx(tr, cp.Table, cp.ID)
	})
	if err != nil {
		return err
	}
	s.strongChanged(ctx, cp.Table)
	return nil
}

// keep sets on the new descriptor what the conversion keeps.
func (cp convertParams) keep(t *catalog.Table) {
	t.Status = catalog.StatusUpdating
	t.Tags = append([]catalog.Tag(nil), cp.Tags...)
	t.DeletionProtection = cp.Protected
	if !cp.Created.IsZero() {
		t.CreatedAt = cp.Created
	}
}

func (s *Service) undoConvert(tr fdb.Transaction, c *cell, cp convertParams) error {
	cur, err := c.cat.ReadForUpdate(tr, cp.Table)
	if err != nil || cur == nil || cur.ID != cp.ID || cur.Status != catalog.StatusDeleting {
		return err
	}
	if st := Get(cur); st == nil || st.Converting != cp.NewID {
		return nil
	}
	t := cur.Clone()
	t.Status = catalog.StatusActive
	if err := Put(t, nil); err != nil {
		return err
	}
	return c.cat.Save(tr, t)
}

func (s *Service) convertJob(c *cell) jobs.Handler {
	return jobs.Handler{MaxFailures: 1000, Step: func(ctx context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
		var cp convertParams
		if err := json.Unmarshal(task.Job.Params, &cp); err != nil || cp.Input == nil || cp.State == nil {
			return jobs.Step{Done: true}, nil
		}
		cur, err := c.cat.ReadForUpdate(tr, cp.Table)
		if err != nil {
			return jobs.Step{}, err
		}
		if cur == nil || cur.ID != cp.ID || cur.Status != catalog.StatusDeleting {
			return jobs.Step{Done: true}, nil // done (dropped) or undone
		}
		sc := s.cell(Strong)
		if sc == nil {
			return jobs.Step{Done: true}, s.undoConvert(tr, c, cp)
		}
		_, err = sc.cat.CreateTableAs(ctx, cp.Input, cp.NewID, func(tr fdb.Transaction, t *catalog.Table) error {
			cp.keep(t)
			if err := Put(t, clone(cp.State)); err != nil {
				return err
			}
			_, err := sc.cat.Jobs.EnqueueTx(tr, KindReplica, replicaParams{Action: actStrong, Table: t.Name, ID: t.ID, Group: cp.State.Group, Region: s.cfg.Region}, nil)
			return err
		})
		if protocol.IsError(err, "ResourceInUseException") {
			return jobs.Step{Done: true}, s.undoConvert(tr, c, cp)
		}
		if err != nil {
			s.cfg.Logger.Warn("globaltables: conversion, multi-region cell", "table", cp.Table, "err", err)
			s.wait(ctx)
			return jobs.Step{}, nil
		}
		if err := c.cat.DropTx(tr, cp.Table, cp.ID); err != nil {
			return jobs.Step{}, err
		}
		return jobs.Step{Done: true}, nil
	}}
}
