package mrec

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Verification support: the stamps of a table (Dump, opDump) and, with
// Config.Audit, the record of every local write (ReadAudit), so that a
// checker can verify that every region kept, for each item, the version
// of greatest stamp among all the writes made anywhere.

const subAudit byte = 'a'

// writeAudit records a local write: stamp, item suffix, new image.
func writeAudit(tr fdb.Transaction, t *catalog.Table, n uint16, s Stamp, suffix []byte, item types.Item) {
	p := repl(t, subAudit)
	off := len(p)
	for i := 0; i < 10; i++ {
		p = append(p, 0xFF)
	}
	p = append(p, byte(n>>8), byte(n))
	enc := s.encode()
	v := binary.BigEndian.AppendUint16(nil, uint16(len(enc)))
	v = append(v, enc...)
	v = binary.BigEndian.AppendUint16(v, uint16(len(suffix)))
	v = append(v, suffix...)
	if item != nil {
		v = append(v, types.EncodeItem(item)...)
	}
	tr.SetVersionstampedKey(fdb.Key(keys.AppendVersionstampOffset(p, off)), v)
}

// ItemVersion is an item (nil when deleted) and its stamp.
type ItemVersion struct {
	Key   types.Item
	Item  types.Item
	Stamp Stamp
}

// AuditRecord is one local write recorded with Config.Audit.
type AuditRecord struct {
	ItemVersion
	Suffix string
}

// ReadAudit returns the writes recorded in this region for table (oldest
// first). Audit records are kept until the table is dropped.
func (r *Replicator) ReadAudit(ctx context.Context, table string) ([]AuditRecord, error) {
	return r.readAudit(ctx, table, nil)
}

// readAudit is ReadAudit; allow, when not nil, checks the table in every
// read transaction (its error is returned).
func (r *Replicator) readAudit(ctx context.Context, table string, allow func(*catalog.Table) error) ([]AuditRecord, error) {
	var out []AuditRecord
	var begin fdb.Key
	var id string // the table of the first page: a table created again since ends the read
	for {
		page, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) {
			t, err := r.cat.Lookup(tr, table)
			if err == nil && allow != nil {
				err = allow(t)
			}
			if err != nil || t == nil {
				return nil, err
			}
			if id == "" {
				id = t.ID
			} else if t.ID != id {
				return nil, nil
			}
			b := repl(t, subAudit)
			e, _ := keys.Strinc(b)
			if begin == nil {
				begin = fdb.Key(b)
			}
			return tr.Snapshot().GetRange(fdb.KeyRange{Begin: begin, End: fdb.Key(e)}, fdb.RangeOptions{Limit: 2000}).GetSliceWithError()
		})
		if err != nil {
			return nil, err
		}
		t, err := r.lookup(ctx, table)
		if err != nil || t == nil || t.ID != id {
			return out, err
		}
		for _, kv := range page {
			rec, err := decodeAudit(t, kv.Value)
			if err != nil {
				return nil, err
			}
			out = append(out, rec)
		}
		if len(page) < 2000 {
			return out, nil
		}
		begin = append(append(fdb.Key(nil), page[len(page)-1].Key...), 0)
	}
}

func decodeAudit(t *catalog.Table, v []byte) (AuditRecord, error) {
	var rec AuditRecord
	if len(v) < 2 {
		return rec, errors.New("mrec: bad audit record")
	}
	n := int(binary.BigEndian.Uint16(v))
	if len(v) < 2+n+2 {
		return rec, errors.New("mrec: bad audit record")
	}
	s, err := decodeStamp(v[2 : 2+n])
	if err != nil {
		return rec, err
	}
	v = v[2+n:]
	m := int(binary.BigEndian.Uint16(v))
	if len(v) < 2+m {
		return rec, errors.New("mrec: bad audit record")
	}
	suffix := v[2 : 2+m]
	rec.Stamp, rec.Suffix = s, string(suffix)
	if rec.Key, err = decodeSuffix(t, suffix); err != nil {
		return rec, err
	}
	if rest := v[2+m:]; len(rest) > 0 {
		if rec.Item, err = types.DecodeItem(rest); err != nil {
			return rec, err
		}
	}
	return rec, nil
}

func (r *Replicator) lookup(ctx context.Context, table string) (*catalog.Table, error) {
	return fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (*catalog.Table, error) { return r.cat.Lookup(tr, table) })
}

// Dump returns every item of table with its stamp (zero for an item
// without one), and every tombstone, by item suffix.
func (r *Replicator) Dump(ctx context.Context, table string) (map[string]ItemVersion, error) {
	out := map[string]ItemVersion{}
	var after []byte
	for {
		page, next, err := r.dumpPage(ctx, table, after, 1000, nil)
		if err != nil {
			return nil, err
		}
		for k, v := range page {
			out[k] = v
		}
		if next == nil {
			return out, nil
		}
		after = next
	}
}

// dumpPage reads up to limit stamps after suffix after (and the items
// without a stamp in the same key interval). allow, when not nil, checks
// the table in the read transaction (its error is returned).
func (r *Replicator) dumpPage(ctx context.Context, table string, after []byte, limit int, allow func(*catalog.Table) error) (map[string]ItemVersion, []byte, error) {
	type res struct {
		page map[string]ItemVersion
		next []byte
	}
	got, err := fdbx.Read(ctx, r.cat.DB(), func(tr fdb.ReadTransaction) (res, error) {
		tr = tr.Snapshot()
		out := res{page: map[string]ItemVersion{}}
		t, err := r.cat.Lookup(tr, table)
		if err == nil && allow != nil {
			err = allow(t)
		}
		if err != nil || t == nil {
			return out, err
		}
		vs := keys.Space(t.Prefix, keys.TagVersion)
		b := append(append([]byte(nil), vs...), after...)
		isp := keys.ItemSpace(t.Prefix)
		ib := append(append([]byte(nil), isp...), after...)
		if after != nil {
			b = append(b, 0)      // the first stamp key after suffix after
			ib = append(ib, 0xFF) // after every chunk of that item
		}
		e, _ := keys.Strinc(vs)
		kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)}, fdb.RangeOptions{Limit: limit}).GetSliceWithError()
		if err != nil {
			return out, err
		}
		ie, _ := keys.Strinc(isp)
		if len(kvs) == limit {
			last := kvs[len(kvs)-1].Key[len(vs):]
			out.next = append([]byte(nil), last...)
			ie = append(append(append([]byte(nil), isp...), last...), 0xFF)
		}
		_, err = engine.ScanItems(tr, t, engine.RangeOptions{Begin: ib, End: ie, Snapshot: true}, func(rec engine.ItemRecord) (bool, error) {
			suffix := string(rec.Prefix[len(t.Prefix)+1:])
			out.page[suffix] = ItemVersion{Key: keyOnly(t.KeySchema, rec.Item), Item: rec.Item}
			return true, nil
		})
		if err != nil {
			return out, err
		}
		for _, kv := range kvs {
			suffix := string(kv.Key[len(vs):])
			s, err := decodeStamp(kv.Value)
			if err != nil {
				return out, err
			}
			iv := out.page[suffix]
			iv.Stamp = s
			if iv.Key == nil {
				if iv.Key, err = decodeSuffix(t, []byte(suffix)); err != nil {
					return out, err
				}
			}
			out.page[suffix] = iv
		}
		return out, nil
	})
	return got.page, got.next, err
}

type dumpRequest struct {
	Table string `json:"table"`
	After []byte `json:"after,omitempty"`
	Limit int    `json:"limit,omitempty"`
	Audit bool   `json:"audit,omitempty"`
}

type dumpEntry struct {
	Suffix []byte `json:"suffix"`
	version
}

type dumpResponse struct {
	Entries []dumpEntry `json:"entries"`
	Next    []byte      `json:"next,omitempty"`
}

// serveDump answers opDump: a page of Dump, or (Audit) the whole audit
// record of the table. For verification tools (test/mrec). Only a table
// of the caller's: an MREC or 2017 replica (not being dropped) whose
// group has the caller as a replica, checked in every read transaction;
// any other table, or none, answers NotMember (nothing of a regional
// table, or of another group's, is read for a peer).
func (r *Replicator) serveDump(ctx context.Context, caller string, body []byte) (any, error) {
	var req dumpRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	allow := func(t *catalog.Table) error {
		if t == nil || t.Status == catalog.StatusDeleting {
			return notMember(req.Table)
		}
		st := globaltables.Get(t)
		if st == nil || (!st.Eventual() && !st.Legacy()) || st.Replica(caller) == nil {
			return notMember(req.Table)
		}
		return nil
	}
	out := dumpResponse{}
	if req.Audit {
		recs, err := r.readAudit(ctx, req.Table, allow)
		if err != nil {
			return nil, err
		}
		for _, rec := range recs {
			out.Entries = append(out.Entries, dumpEntry{Suffix: []byte(rec.Suffix), version: wire(rec.ItemVersion)})
		}
		return out, nil
	}
	if req.Limit <= 0 || req.Limit > 1000 {
		req.Limit = 1000
	}
	page, next, err := r.dumpPage(ctx, req.Table, req.After, req.Limit, allow)
	if err != nil {
		return nil, err
	}
	for s, iv := range page {
		out.Entries = append(out.Entries, dumpEntry{Suffix: []byte(s), version: wire(iv)})
	}
	out.Next = next
	return out, nil
}

func wire(iv ItemVersion) version {
	v := version{Key: types.EncodeItem(iv.Key), Stamp: iv.Stamp.encode()}
	if iv.Item != nil {
		v.Item = types.EncodeItem(iv.Item)
	}
	return v
}
