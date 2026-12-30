package index

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Operator actions on indexes (dynafdbctl index abort, index check).

// ErrIndexActive refuses Abort on an ACTIVE index (UpdateTable deletes it).
var ErrIndexActive = errors.New("index: the index is ACTIVE; delete it with UpdateTable")

// Abort removes a GSI stuck in CREATING (backfill FAILED or aborted) or in
// DELETING (drop job lost) from its table, with its key space (one
// ClearRange), in one descriptor change (catalog.Mutate: idempotency
// marker, caches of every API process invalidated at commit). Writes in
// flight conflict on the descriptor and retry without the index. Its jobs
// (KindBackfill, KindDrop) still PENDING or FAILED are then marked ABORTED
// when q is not nil; a backfill left running would end at its next step
// anyway (the index is gone). It returns the removed index, or nil when
// the table has no GSI of that name (nothing to do). An ACTIVE index is
// refused (ErrIndexActive).
func Abort(ctx context.Context, c *catalog.Catalog, q *jobs.Queue, table, name string) (*catalog.Index, error) {
	t0, err := fdbx.Read(ctx, c.DB(), func(tr fdb.ReadTransaction) (*catalog.Table, error) { return c.Lookup(tr, table) })
	if err != nil {
		return nil, err
	}
	if t0 == nil {
		return nil, catalog.TableNotFound(table)
	}
	ix := t0.Index(name)
	if ix == nil || !ix.Global {
		return nil, nil
	}
	if ix.Status == catalog.StatusActive {
		return nil, ErrIndexActive
	}
	var removed *catalog.Index
	_, err = c.Mutate(ctx, table, func(tr fdb.Transaction, t *catalog.Table) error {
		removed = nil
		cur := t.Index(name)
		if cur == nil || !cur.Global {
			return nil
		}
		if cur.Status == catalog.StatusActive {
			return ErrIndexActive
		}
		removed = catalog.RemoveGSI(tr, t, name)
		return nil
	})
	if err != nil || removed == nil || q == nil {
		return removed, err
	}
	p := JobParams{Table: t0.Name, TableID: t0.ID, Index: removed.Name, Num: removed.Num}
	return removed, abortJobs(ctx, q, p)
}

// abortJobs marks the unfinished jobs of an index ABORTED.
func abortJobs(ctx context.Context, q *jobs.Queue, p JobParams) error {
	list, err := q.List(ctx)
	if err != nil {
		return err
	}
	for _, j := range list {
		if (j.Kind != KindBackfill && j.Kind != KindDrop) || (j.Finished() && j.Status != jobs.StatusFailed) {
			continue
		}
		jp, err := decodeParams(j)
		if err != nil || jp.TableID != p.TableID || jp.Num != p.Num {
			continue
		}
		if _, err := q.Abort(ctx, j.ID, "index "+p.Index+" aborted by an operator"); err != nil {
			return err
		}
	}
	return nil
}

// CheckOptions tune Check.
type CheckOptions struct {
	// Repair fixes what is found, in the transaction that found it:
	// missing entries are set, orphan entries cleared.
	Repair bool
	// Batch is the number of entries, then items, per transaction
	// (default 500).
	Batch int
	// MaxSamples bounds Report.Samples (default 20).
	MaxSamples int
}

// Finding is one inconsistency found by Check.
type Finding struct {
	// Kind is "missing" (an item that conforms to the index has no entry)
	// or "orphan" (an entry whose base item is absent, does not conform,
	// or has another entry key; or an entry that does not decode).
	Kind string `json:"kind"`
	// Key is the table key of the item (nil for an entry that does not
	// decode).
	Key types.Item `json:"key,omitempty"`
	// Entry is the raw entry key, in hexadecimal.
	Entry string `json:"entry"`
	// Reason details an orphan: "no item", "item not indexed", "other
	// entry key", "undecodable".
	Reason string `json:"reason,omitempty"`
}

// Report is the result of Check.
type Report struct {
	Table   string `json:"table"`
	Index   string `json:"index"`
	Status  string `json:"status"`
	Entries int    `json:"entries"`
	Items   int    `json:"items"`
	// Missing and Orphans count the inconsistencies found, Repaired those
	// fixed (Repair).
	Missing  int       `json:"missing"`
	Orphans  int       `json:"orphans"`
	Repaired int       `json:"repaired"`
	Samples  []Finding `json:"samples,omitempty"`
	// ItemsChecked is false for a CREATING index: its backfill has not set
	// every entry yet, so only orphans are looked for.
	ItemsChecked bool `json:"itemsChecked"`
}

// Consistent reports whether nothing was found.
func (r *Report) Consistent() bool { return r.Missing == 0 && r.Orphans == 0 }

// Check compares a secondary index (GSI or LSI) with its table in two
// passes, each made of short transactions:
//
//  1. entries: every entry of the index's key space is decoded, its base
//     item read in the same transaction (parallel reads) and the item's
//     expected entry key (EntryKey) compared byte for byte; an entry
//     without item, for an item that does not conform, or with another
//     key is an orphan;
//  2. items (ACTIVE indexes only): every item of the table is read, and
//     the expected entry of each conforming item looked up in the same
//     transaction; an absent one is missing.
//
// Each verdict compares reads of a single transaction, so a write
// running concurrently cannot produce a false finding: the table may be
// in use. With Repair the fix is written in the same transaction (normal
// reads: a concurrent write of the same item makes it retry). The
// descriptor is read again in every transaction; Check stops with an error
// if the table or the index changed (dropped, recreated).
func Check(ctx context.Context, c *catalog.Catalog, table, name string, o CheckOptions) (*Report, error) {
	if o.Batch <= 0 {
		o.Batch = 500
	}
	if o.MaxSamples <= 0 {
		o.MaxSamples = 20
	}
	t0, err := fdbx.Read(ctx, c.DB(), func(tr fdb.ReadTransaction) (*catalog.Table, error) { return c.Lookup(tr, table) })
	if err != nil {
		return nil, err
	}
	if t0 == nil || !t0.Active() {
		return nil, catalog.TableNotFound(table)
	}
	ix0 := t0.Index(name)
	if ix0 == nil {
		return nil, fmt.Errorf("index: table %s has no index %s", table, name)
	}
	if ix0.Status == catalog.StatusDeleting {
		return nil, fmt.Errorf("index: %s is DELETING", name)
	}
	status := ix0.Status
	if status == "" {
		status = catalog.StatusActive // LSIs have no status
	}
	rep := &Report{Table: table, Index: name, Status: status, ItemsChecked: status != catalog.StatusCreating}
	ck := &checker{c: c, table: table, id: t0.ID, num: ix0.Num, name: name, o: o, rep: rep}

	var space []byte
	if ix0.Global {
		space = keys.GSISpace(t0.Prefix, ix0.Num)
	} else {
		space = keys.LSISpace(t0.Prefix, ix0.Num)
	}
	begin, end := keys.ComponentRange(space)
	for begin != nil {
		begin, err = ck.entries(ctx, begin, end)
		if err != nil {
			return rep, err
		}
	}
	if !rep.ItemsChecked {
		return rep, nil
	}
	begin, end = keys.SpaceRange(t0.Prefix, keys.TagItem)
	for begin != nil {
		begin, err = ck.items(ctx, begin, end)
		if err != nil {
			return rep, err
		}
	}
	return rep, nil
}

type checker struct {
	c     *catalog.Catalog
	table string
	id    string
	num   uint64
	name  string
	o     CheckOptions
	rep   *Report
}

// errChanged stops Check when the table or the index changed.
var errChanged = errors.New("index: the table or the index changed during the check")

// current returns the descriptor and the index in tr, or errChanged.
func (k *checker) current(tr fdb.ReadTransaction) (*catalog.Table, *catalog.Index, error) {
	t, err := k.c.Lookup(tr, k.table)
	if err != nil {
		return nil, nil, err
	}
	if t == nil || t.ID != k.id || !t.Active() {
		return nil, nil, errChanged
	}
	ix := t.Index(k.name)
	if ix == nil || ix.Num != k.num || ix.Status == catalog.StatusDeleting {
		return nil, nil, errChanged
	}
	return t, ix, nil
}

// batch is the outcome of one transaction, merged into the report only
// once it committed (a retried transaction starts over).
type batch struct {
	next             []byte
	entries, items   int
	missing, orphans int
	repaired         int
	samples          []Finding
}

func (k *checker) merge(b batch) {
	r := k.rep
	r.Entries += b.entries
	r.Items += b.items
	r.Missing += b.missing
	r.Orphans += b.orphans
	r.Repaired += b.repaired
	for _, f := range b.samples {
		if len(r.Samples) < k.o.MaxSamples {
			r.Samples = append(r.Samples, f)
		}
	}
}

func (k *checker) run(ctx context.Context, fn func(tr fdb.Transaction) (batch, error)) ([]byte, error) {
	// Without Repair, fn writes nothing and the commit is a no-op.
	b, err := fdbx.Run(ctx, k.c.DB(), fn)
	if err != nil {
		return nil, err
	}
	k.merge(b)
	return b.next, nil
}

// entries checks up to Batch entries from begin and returns where to
// resume (nil at the end).
func (k *checker) entries(ctx context.Context, begin, end []byte) ([]byte, error) {
	return k.run(ctx, func(tr fdb.Transaction) (batch, error) {
		var b batch
		t, ix, err := k.current(tr)
		if err != nil {
			return b, err
		}
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)},
			fdb.RangeOptions{Limit: k.o.Batch, Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
		if err != nil {
			return b, err
		}
		if len(kvs) == k.o.Batch {
			b.next = append(append([]byte(nil), kvs[len(kvs)-1].Key...), 0x00)
		}
		type entry struct {
			raw []byte
			key types.Item
		}
		var decoded []entry
		for _, kv := range kvs {
			b.entries++
			key, err := decodeEntry(t, ix, kv.Key)
			if err != nil {
				k.orphan(tr, &b, kv.Key, nil, "undecodable")
				continue
			}
			decoded = append(decoded, entry{raw: append([]byte(nil), kv.Key...), key: types.KeyOf(key, t.KeySchema)})
		}
		tkeys := make([]types.Item, len(decoded))
		for i, e := range decoded {
			tkeys[i] = e.key
		}
		stored, err := engine.ReadItems(tr, t, tkeys)
		if err != nil {
			return b, err
		}
		for i, e := range decoded {
			item := stored[i].Item
			if item == nil {
				k.orphan(tr, &b, e.raw, e.key, "no item")
				continue
			}
			want, ok, err := EntryKey(t, ix, item)
			if err != nil {
				return b, err
			}
			switch {
			case !ok:
				k.orphan(tr, &b, e.raw, e.key, "item not indexed")
			case !bytes.Equal(want, e.raw):
				k.orphan(tr, &b, e.raw, e.key, "other entry key")
			}
		}
		return b, nil
	})
}

func (k *checker) orphan(tr fdb.Transaction, b *batch, raw []byte, key types.Item, reason string) {
	b.orphans++
	b.samples = append(b.samples, Finding{Kind: "orphan", Key: key, Entry: fmt.Sprintf("%x", raw), Reason: reason})
	if k.o.Repair {
		tr.Clear(fdb.Key(raw))
		b.repaired++
	}
}

// items checks the entries of up to Batch items from begin and returns
// where to resume (nil at the end).
func (k *checker) items(ctx context.Context, begin, end []byte) ([]byte, error) {
	return k.run(ctx, func(tr fdb.Transaction) (batch, error) {
		var b batch
		t, ix, err := k.current(tr)
		if err != nil {
			return b, err
		}
		type expected struct {
			key   types.Item
			entry []byte
			f     fdb.FutureByteSlice
		}
		var want []expected
		res, err := engine.ScanItems(tr, t, engine.RangeOptions{Begin: begin, End: end, Limit: k.o.Batch, MaxBytes: 4 << 20},
			func(r engine.ItemRecord) (bool, error) {
				b.items++
				ek, ok, err := EntryKey(t, ix, r.Item)
				if err != nil || !ok {
					return err == nil, err
				}
				want = append(want, expected{key: types.KeyOf(r.Item, t.KeySchema), entry: ek, f: tr.Get(fdb.Key(ek))})
				return true, nil
			})
		if err != nil {
			return b, err
		}
		for _, w := range want {
			v, err := w.f.Get()
			if err != nil {
				return b, err
			}
			if v != nil {
				continue
			}
			b.missing++
			b.samples = append(b.samples, Finding{Kind: "missing", Key: w.key, Entry: fmt.Sprintf("%x", w.entry)})
			if k.o.Repair {
				tr.Set(fdb.Key(w.entry), nil)
				b.repaired++
			}
		}
		if res.More {
			b.next = res.ResumeBegin
		}
		return b, nil
	})
}

func decodeEntry(t *catalog.Table, ix *catalog.Index, k []byte) (types.Item, error) {
	if ix.IsMulti() {
		return keys.DecodeGSIMultiKey(t.Prefix, ix.Num, ix.HashAttrs(), ix.RangeAttrs(), t.KeySchema, k)
	}
	if ix.Global {
		return keys.DecodeGSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, k)
	}
	return keys.DecodeLSIKey(t.Prefix, ix.Num, ix.KeySchema, t.KeySchema, k)
}

// MarshalReport renders a report as indented JSON (dynafdbctl).
func MarshalReport(r *Report) ([]byte, error) { return json.MarshalIndent(r, "", "  ") }
