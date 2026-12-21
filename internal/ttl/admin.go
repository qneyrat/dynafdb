package ttl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// ErrNotEnabling refuses Reset on a table whose TTL is not ENABLING.
var ErrNotEnabling = errors.New("ttl: TTL is not ENABLING")

// Reset unblocks a table whose TTL is stuck in ENABLING (its KindBackfill
// job FAILED, was aborted or lost), in one descriptor change
// (catalog.Mutate: idempotency marker, caches invalidated at commit):
//
//   - disable false: the enabling starts over. The generation is
//     incremented, which makes any backfill of the previous one stop at
//     its next step, and a new KindBackfill job is enqueued (q) in the
//     same transaction; TTL stays ENABLING until it ends. Entries already
//     written stay (the backfill sets them again, blind writes).
//   - disable true: TTL is turned off as UpdateTimeToLive would (the TTL
//     index cleared with one ClearRange), status DISABLED. The generation
//     is kept, so a later enabling gets a new one and a stale backfill
//     cannot mark it ENABLED.
//
// Unfinished backfill jobs of the table's earlier generations are then
// marked ABORTED. It returns the new state; a table whose TTL is not
// ENABLING is refused (ErrNotEnabling).
func (s *Service) Reset(ctx context.Context, q *jobs.Queue, table string, disable bool) (State, error) {
	var out State
	t, err := s.Catalog.Mutate(ctx, table, func(tr fdb.Transaction, t *catalog.Table) error {
		st := StateOf(t)
		if !t.TTL.Enabled || st.Status != string(api.TimeToLiveStatusEnabling) {
			return fmt.Errorf("%w (table %s: %s)", ErrNotEnabling, table, Status(t))
		}
		if disable {
			out = st
			out.Status = string(api.TimeToLiveStatusDisabled)
			return disableTx(tr, t)
		}
		st.Gen++
		ranges := make([][2][]byte, backfillSegments)
		for i := range ranges {
			b, e, err := keys.SegmentRange(t.Prefix, i, backfillSegments)
			if err != nil {
				return err
			}
			ranges[i] = [2][]byte{b, e}
		}
		if _, err := q.EnqueueTx(tr, KindBackfill, BackfillParams{Table: t.Name, ID: t.ID, Gen: st.Gen}, ranges); err != nil {
			return err
		}
		out = st
		return t.SetExt(ExtName, st)
	})
	if err != nil {
		return State{}, err
	}
	return out, abortStaleBackfills(ctx, q, t.ID, out)
}

// abortStaleBackfills marks ABORTED the unfinished (PENDING or FAILED)
// backfill jobs of table id older than the current generation (all of
// them after a disable).
func abortStaleBackfills(ctx context.Context, q *jobs.Queue, id string, st State) error {
	list, err := q.List(ctx)
	if err != nil {
		return err
	}
	for _, j := range list {
		if j.Kind != KindBackfill || (j.Finished() && j.Status != jobs.StatusFailed) {
			continue
		}
		var p BackfillParams
		if err := json.Unmarshal(j.Params, &p); err != nil || p.ID != id {
			continue
		}
		if st.Status != string(api.TimeToLiveStatusDisabled) && p.Gen >= st.Gen {
			continue
		}
		if _, err := q.Abort(ctx, j.ID, "TTL reset by an operator"); err != nil {
			return err
		}
	}
	return nil
}
