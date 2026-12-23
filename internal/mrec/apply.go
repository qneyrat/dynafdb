package mrec

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Inter-region operations of the replicator (globaltables.PathPrefix +
// op, signed like the control plane's).
const (
	opApply = "mrec-apply" // versions to apply (last writer wins)
	opLink  = "mrec-link"  // pin a link before a backfill (links.go)
	opDump  = "mrec-dump"  // items and stamps of a table (verification tools)
)

// version is one item version on the wire: its key, its image (absent:
// deleted) and its stamp.
type version struct {
	Key   []byte `json:"k"`           // types.EncodeItem of the key attributes
	Item  []byte `json:"i,omitempty"` // types.EncodeItem of the item; nil when deleted
	Stamp []byte `json:"s"`
}

type applyRequest struct {
	Table    string    `json:"table"`
	Group    string    `json:"group"`
	Backfill bool      `json:"backfill,omitempty"`
	Versions []version `json:"versions"`
}

type applyResponse struct {
	Applied int `json:"applied"`
	Stale   int `json:"stale"`
}

// codeNotMember is the error code of a region whose table is not (or no
// longer) a replica of the group.
const codeNotMember = "NotMember"

func notMember(name string) error {
	return globaltables.NewPeerError(http.StatusConflict, codeNotMember, "table "+name+" is not a replica of this group")
}

// target returns the local replica of a group (any status but DELETING),
// read with a conflict.
func (r *Replicator) target(tr fdb.Transaction, name, group string) (*catalog.Table, error) {
	t, err := r.cat.Lookup(tr, name)
	if err != nil {
		return nil, err
	}
	if t == nil || t.Status == catalog.StatusDeleting {
		return nil, notMember(name)
	}
	st := globaltables.Get(t)
	if st == nil || st.Group != group || (!st.Eventual() && !st.Legacy()) {
		return nil, notMember(name)
	}
	return t, nil
}

func keyOnly(ks types.KeySchema, item types.Item) types.Item {
	k := types.Item{ks.PartitionKey: item[ks.PartitionKey]}
	if ks.HasSortKey() {
		k[ks.SortKey] = item[ks.SortKey]
	}
	return k
}

type decoded struct {
	key, item types.Item
	suffix    []byte
	stamp     Stamp
}

// serveApply applies versions sent by a peer, in one transaction: a
// version older than (or the same as) the stored stamp is ignored (last
// writer wins; a replay changes nothing), a newer one is written through
// engine.Apply, so that indexes, TTL entries, counters and this region's
// stream see it like any write. A deletion of an absent item only stores
// its tombstone. The capacity is charged to the throttling of this region
// (debt, never refused).
func (r *Replicator) serveApply(ctx context.Context, caller string, body []byte) (any, error) {
	var req applyRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	// One version per key (the newest), then chunks applied in parallel
	// transactions: versions of different keys are independent (last
	// writer wins per item), and the sender advances its cursors only
	// once every chunk succeeded.
	var out applyResponse
	at := map[string]int{}
	vs := make([]version, 0, len(req.Versions))
	for _, w := range req.Versions {
		s, err := decodeStamp(w.Stamp)
		if err != nil {
			return nil, err
		}
		if i, ok := at[string(w.Key)]; ok {
			out.Stale++
			if cur, _ := decodeStamp(vs[i].Stamp); cur.Less(s) {
				vs[i] = w
			}
			continue
		}
		at[string(w.Key)] = len(vs)
		vs = append(vs, w)
	}
	n := r.cfg.ApplyChunk
	var (
		mu    sync.Mutex
		wg    sync.WaitGroup
		first error
		sem   = make(chan struct{}, 4)
	)
	for i := 0; i < len(vs); i += n {
		chunk := applyRequest{Table: req.Table, Group: req.Group, Backfill: req.Backfill, Versions: vs[i:min(i+n, len(vs))]}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			res, err := r.applyChunk(ctx, caller, chunk)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if first == nil {
					first = err
				}
				return
			}
			out.Applied += res.Applied
			out.Stale += res.Stale
		}()
	}
	wg.Wait()
	if first != nil {
		return nil, first
	}
	return out, nil
}

// applyChunk applies versions of distinct keys in one transaction.
func (r *Replicator) applyChunk(ctx context.Context, caller string, req applyRequest) (applyResponse, error) {
	var (
		used []capacity.Usage
		lat  []float64
		top  uint64
	)
	res, err := fdbx.Run(ctx, r.cat.DB(), func(tr fdb.Transaction) (applyResponse, error) {
		used, lat, top = used[:0], lat[:0], 0
		var out applyResponse
		t, err := r.target(tr, req.Table, req.Group)
		if err != nil {
			return out, err
		}
		vs := make([]decoded, 0, len(req.Versions))
		at := map[string]int{}
		for _, w := range req.Versions {
			s, err := decodeStamp(w.Stamp)
			if err != nil {
				return out, err
			}
			key, err := types.DecodeItem(w.Key)
			if err != nil {
				return out, err
			}
			var item types.Item
			if !s.Deleted {
				if item, err = types.DecodeItem(w.Item); err != nil {
					return out, err
				}
			}
			suffix, err := itemSuffix(t, key)
			if err != nil {
				return out, err
			}
			d := decoded{key: keyOnly(t.KeySchema, key), item: item, suffix: suffix, stamp: s}
			if i, ok := at[string(suffix)]; ok { // keep the newest of one key
				out.Stale++
				if vs[i].stamp.Less(s) {
					vs[i] = d
				}
				continue
			}
			at[string(suffix)] = len(vs)
			vs = append(vs, d)
		}
		futs := make([]fdb.FutureByteSlice, len(vs))
		klist := make([]types.Item, len(vs))
		for i, d := range vs {
			futs[i] = tr.Get(versionKey(t, d.suffix))
			klist[i] = d.key
		}
		olds, err := engine.ReadItems(tr, t, klist)
		if err != nil {
			return out, err
		}
		tx := engine.NewTx(tr, engine.Origin{Op: OriginOp}, r.now())
		stamps := scratchStamps(tx)
		now := r.now()
		for i, d := range vs {
			raw, err := futs[i].Get()
			if err != nil {
				return out, err
			}
			if raw != nil {
				cur, err := decodeStamp(raw)
				if err != nil {
					return out, err
				}
				if !cur.Less(d.stamp) {
					out.Stale++
					continue
				}
			}
			stamps[string(versionKey(t, d.suffix))] = d.stamp
			tx.Origin.Service = d.stamp.Service
			var res *engine.WriteResult
			switch {
			case d.stamp.Deleted && olds[i].Item == nil:
				writeStamp(tr, t, d.suffix, d.stamp, now.UnixMilli())
			case d.stamp.Deleted:
				op := &engine.WriteOp{Kind: engine.WriteDelete, Table: t, Key: d.key}
				res, err = r.eng.Apply(ctx, tx, &engine.Checked{Op: op, Table: t, Old: olds[i]})
			default:
				op := &engine.WriteOp{Kind: engine.WritePut, Table: t, Key: d.key, Item: d.item}
				res, err = r.eng.Apply(ctx, tx, &engine.Checked{Op: op, Table: t, Old: olds[i], New: d.item, NewSize: types.ItemSize(d.item)})
			}
			if err != nil {
				return out, err
			}
			if res != nil {
				used = append(used, capacity.Usage{Kind: capacity.Write, Consumed: res.Consumed})
			}
			if d.stamp.HLC > top {
				top = d.stamp.HLC
			}
			if !req.Backfill {
				lat = append(lat, now.Sub(d.stamp.Time()).Seconds())
			}
			out.Applied++
		}
		return out, nil
	})
	if err != nil {
		return res, err
	}
	r.clock.Observe(top)
	if r.lim != nil && len(used) > 0 {
		r.lim.Settle(nil, used)
	}
	r.m.applied(caller, r.region(), res, lat)
	return res, nil
}
