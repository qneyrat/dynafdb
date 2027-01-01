package engine

import (
	"context"
	"encoding/json"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
)

// Idempotency marker garbage collection.
const (
	// KindMarkerGC is the job that clears old idempotency markers.
	KindMarkerGC = "engine.marker-gc"
	// MarkerTTL is how long a marker is kept: far longer than any retry
	// loop of the request that wrote it (5 s transactions).
	MarkerTTL = 10 * time.Minute
	// MarkerGCEvery is the period of the marker GC job.
	MarkerGCEvery = 5 * time.Minute
	markerGCBatch = 1000
)

type markerGCState struct {
	Table string `json:"table"`           // table being swept ("" before the first)
	After []byte `json:"after,omitempty"` // last marker key looked at
}

// MarkerGCHandler clears the markers older than MarkerTTL: those of the cell
// (catalog.CellMarkerKey), then those of every table (keys.TagMarker), a
// batch per step.
func (e *Engine) MarkerGCHandler() jobs.Handler {
	return jobs.Handler{Step: func(_ context.Context, tr fdb.Transaction, t *jobs.Task) (jobs.Step, error) {
		var st markerGCState
		if len(t.State) > 0 {
			if err := json.Unmarshal(t.State, &st); err != nil {
				return jobs.Step{}, err
			}
		}
		now := time.Now
		if e.MarkerGCNow != nil {
			now = e.MarkerGCNow
		}
		cutoff := now().Add(-MarkerTTL)
		snap := tr.Snapshot()
		if st.Table == "" {
			e.Catalog.ClearCellMarkers(tr, cutoff)
			names, _, err := e.Catalog.ListNames(snap, "", 1)
			if err != nil {
				return jobs.Step{}, err
			}
			if len(names) == 0 {
				return jobs.Step{Done: true}, nil
			}
			st.Table = names[0]
		}
		next := func() (jobs.Step, error) {
			names, _, err := e.Catalog.ListNames(snap, st.Table, 1)
			if err != nil {
				return jobs.Step{}, err
			}
			if len(names) == 0 {
				return jobs.Step{Done: true}, nil
			}
			raw, _ := json.Marshal(markerGCState{Table: names[0]})
			return jobs.Step{State: raw}, nil
		}
		tb, err := e.Catalog.Lookup(snap, st.Table)
		if err != nil {
			return jobs.Step{}, err
		}
		if tb == nil || !tb.Active() {
			return next()
		}
		b, en := keys.SpaceRange(tb.Prefix, keys.TagMarker)
		// Markers of Write and BatchWriteItem have time-ordered IDs
		// (MarkerID): one ClearRange drops the expired ones, and the scan
		// below only visits the others (UUID IDs: control plane, TTL, older
		// data), which sort before them.
		tb0, tc := catalog.TimedMarkerRange(tb.Prefix, cutoff)
		if st.After == nil {
			tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(tb0), End: fdb.Key(tc)})
		}
		en = tb0
		if st.After != nil {
			b = append(append([]byte(nil), st.After...), 0x00)
		}
		kvs, err := snap.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(en)}, fdb.RangeOptions{Limit: markerGCBatch}).GetSliceWithError()
		if err != nil {
			return jobs.Step{}, err
		}
		for _, kv := range kvs {
			// The first piece of a marker is at its MarkerKey and holds the
			// time; the other pieces (large responses) follow it.
			if _, err := keys.DecodeMarkerKey(tb.Prefix, kv.Key); err != nil {
				continue
			}
			if ts, ok := fdbx.MarkerTime(kv.Value); !ok || ts.Before(cutoff) {
				mb, me := fdbx.MarkerRange(kv.Key)
				tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(mb), End: fdb.Key(me)})
			}
		}
		if len(kvs) < markerGCBatch {
			return next()
		}
		raw, _ := json.Marshal(markerGCState{Table: st.Table, After: kvs[len(kvs)-1].Key})
		return jobs.Step{State: raw}, nil
	}}
}

// MarkerID returns a fresh, time-ordered idempotency marker ID
// (catalog.MarkerID).
func MarkerID(now time.Time) string { return catalog.MarkerID(now) }
