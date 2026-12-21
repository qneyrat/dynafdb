package ttl

import (
	"context"
	"errors"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

var errStale = errors.New("ttl: stale job")

// backfillTable returns the table of a backfill job when that enabling is
// still the current one (read with a conflict on the descriptor, so a
// concurrent disable or re-enable makes the step retry and stop).
func (s *Service) backfillTable(tr fdb.Transaction, p BackfillParams) (*catalog.Table, error) {
	t, err := s.Catalog.Table(tr, p.Table)
	if protocol.IsError(err, "ResourceNotFoundException") {
		return nil, errStale
	}
	if err != nil {
		return nil, err
	}
	if t.ID != p.ID || !t.TTL.Enabled || StateOf(t).Gen != p.Gen {
		return nil, errStale
	}
	return t, nil
}

// BackfillHandler is the handler of KindBackfill: each task indexes the
// items of one segment of the table, Config.BackfillBatch items per step,
// with normal reads (a concurrent write of an item makes the step retry,
// so the entry always matches the committed item). The transaction that
// ends the last task sets the status ENABLED.
func (s *Service) BackfillHandler() jobs.Handler {
	return jobs.Handler{
		Step: func(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
			var p BackfillParams
			if err := decodeParams(task.Job.Params, &p); err != nil {
				return jobs.Step{}, err
			}
			t, err := s.backfillTable(tr, p)
			if errors.Is(err, errStale) {
				return jobs.Step{Done: true}, nil
			}
			if err != nil {
				return jobs.Step{}, err
			}
			begin := task.Begin
			if task.Cursor != nil {
				begin = task.Cursor
			}
			now := s.cfg.Now()
			res, err := engine.ScanItems(tr, t, engine.RangeOptions{Begin: begin, End: task.End, Limit: s.cfg.BackfillBatch, MaxBytes: s.cfg.MaxBytes},
				func(r engine.ItemRecord) (bool, error) { return true, indexItem(tr, t, r.Item, now) })
			if err != nil {
				return jobs.Step{}, err
			}
			if !res.More {
				return jobs.Step{Done: true}, nil
			}
			return jobs.Step{Cursor: res.ResumeBegin}, nil
		},
		OnComplete: func(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
			var p BackfillParams
			if err := decodeParams(j.Params, &p); err != nil {
				return err
			}
			_, err := s.Catalog.MutateTx(tr, p.Table, func(_ fdb.Transaction, t *catalog.Table) error {
				st := StateOf(t)
				if t.ID != p.ID || !t.TTL.Enabled || st.Gen != p.Gen || st.Status != string(api.TimeToLiveStatusEnabling) {
					return errStale
				}
				st.Status = string(api.TimeToLiveStatusEnabled)
				return t.SetExt(ExtName, st)
			})
			if errors.Is(err, errStale) || protocol.IsError(err, "ResourceNotFoundException") {
				return nil
			}
			return err
		},
	}
}
