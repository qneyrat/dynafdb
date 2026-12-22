package backup

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Store keeps images: the items of a table at one point, by primary key.
// An image is named by an ID chosen by the caller (deterministic: a backup
// ID, "pitr-<tableID>-<n>", ...), and every operation is idempotent: a
// put or delete replayed after a failure gives the same image. The image's
// key schema is passed in because the store does not keep descriptors.
//
// The backup jobs use the FoundationDB store (FDBStore) through its
// transactional methods, so that the work of a step and its progress
// commit together; an object store (S3, for export and import) implements
// this interface with deterministic object names instead.
type Store interface {
	// Put stores whole items (replacing any item with the same key).
	Put(ctx context.Context, image string, ks types.KeySchema, items []types.Item) error
	// Delete removes items by key (missing ones are ignored).
	Delete(ctx context.Context, image string, ks types.KeySchema, itemKeys []types.Item) error
	// Scan calls fn for up to limit items in key order, starting after the
	// cursor (nil: from the start), and returns the cursor of the next
	// call (nil when the image has no more items).
	Scan(ctx context.Context, image string, ks types.KeySchema, cursor []byte, limit int, fn func(item types.Item, size int) error) ([]byte, error)
	// Stats returns the number of items and their total DynamoDB size.
	Stats(ctx context.Context, image string) (items, bytes int64, err error)
	// Drop removes the image.
	Drop(ctx context.Context, image string) error
}

// FDBStore is the Store kept in the cell's "backups" directory: an image
// is an item space laid out exactly like a table's (keys.ItemKey) after the
// image prefix, so engine.ScanItems reads it.
type FDBStore struct {
	db *fdbx.DB
	l  layout
}

var _ Store = (*FDBStore)(nil)

// view is a pseudo-table over an image, for the engine and keys packages.
func (s *FDBStore) view(image string, ks types.KeySchema) *catalog.Table {
	return &catalog.Table{Prefix: s.l.imagePrefix(image), KeySchema: ks}
}

// PutTx writes item (of DynamoDB size size) into image in tr and keeps the
// image counters. fresh says the caller knows the key is not in the image
// (a copy into a new image); otherwise the stored item is read first so
// that the counters stay exact when it is replaced.
func (s *FDBStore) PutTx(tr fdb.Transaction, image string, ks types.KeySchema, item types.Item, size int, fresh bool) error {
	v := s.view(image, ks)
	var oldSize int
	exists := false
	if !fresh {
		old, err := engine.ReadItem(tr, v, item)
		if err != nil {
			return err
		}
		exists, oldSize = old.Item != nil, old.Size
	}
	b, e, err := keys.ItemRange(v.Prefix, ks, item)
	if err != nil {
		return err
	}
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	for i, c := range keys.SplitChunks(types.EncodeItem(item)) {
		k, err := keys.ItemKey(v.Prefix, ks, item, i)
		if err != nil {
			return err
		}
		tr.Set(fdb.Key(k), c)
	}
	if !exists {
		fdbx.AddInt64(tr, s.l.imageCountKey(image, "c"), 1)
	}
	if d := int64(size - oldSize); d != 0 {
		fdbx.AddInt64(tr, s.l.imageCountKey(image, "b"), d)
	}
	return nil
}

// DeleteTx removes the item with key from image in tr.
func (s *FDBStore) DeleteTx(tr fdb.Transaction, image string, ks types.KeySchema, key types.Item) error {
	v := s.view(image, ks)
	old, err := engine.ReadItem(tr, v, key)
	if err != nil || old.Item == nil {
		return err
	}
	b, e, err := keys.ItemRange(v.Prefix, ks, key)
	if err != nil {
		return err
	}
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	fdbx.AddInt64(tr, s.l.imageCountKey(image, "c"), -1)
	fdbx.AddInt64(tr, s.l.imageCountKey(image, "b"), -int64(old.Size))
	return nil
}

// DropTx clears an image and its counters in tr (one ClearRange).
func (s *FDBStore) DropTx(tr fdb.Transaction, image string) {
	p := s.l.imagePrefix(image)
	b, e := keys.ComponentRange(p)
	if e2, err := keys.Strinc(p); err == nil {
		e = e2
	}
	tr.ClearRange(fdb.KeyRange{Begin: fdb.Key(b), End: fdb.Key(e)})
	cb, ce := s.l.sub.Sub("n", image).FDBRangeKeys()
	tr.ClearRange(fdb.KeyRange{Begin: cb, End: ce})
}

// StatsTx reads the image counters.
func (s *FDBStore) StatsTx(tr fdb.ReadTransaction, image string) (items, bytes int64, err error) {
	c, err := tr.Get(s.l.imageCountKey(image, "c")).Get()
	if err != nil {
		return 0, 0, err
	}
	b, err := tr.Get(s.l.imageCountKey(image, "b")).Get()
	if err != nil {
		return 0, 0, err
	}
	return fdbx.DecodeInt64(c), fdbx.DecodeInt64(b), nil
}

// SegmentRange is the raw key range of segment i of n of an image's item
// space (keys.SegmentRange): the tasks of a copy out of the image.
func (s *FDBStore) SegmentRange(image string, i, n int) ([]byte, []byte, error) {
	return keys.SegmentRange(s.l.imagePrefix(image), i, n)
}

// ScanTx reads items of image in [begin, end) (raw keys, from SegmentRange
// or a previous result) with engine.ScanItems.
func (s *FDBStore) ScanTx(tr fdb.ReadTransaction, image string, ks types.KeySchema, o engine.RangeOptions, fn func(engine.ItemRecord) (bool, error)) (engine.ScanResult, error) {
	return engine.ScanItems(tr, s.view(image, ks), o, fn)
}

// Put implements Store.
func (s *FDBStore) Put(ctx context.Context, image string, ks types.KeySchema, items []types.Item) error {
	_, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (struct{}, error) {
		for _, it := range items {
			if err := s.PutTx(tr, image, ks, it, types.ItemSize(it), false); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

// Delete implements Store.
func (s *FDBStore) Delete(ctx context.Context, image string, ks types.KeySchema, itemKeys []types.Item) error {
	_, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (struct{}, error) {
		for _, k := range itemKeys {
			if err := s.DeleteTx(tr, image, ks, k); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

// Scan implements Store: one snapshot read transaction per call.
func (s *FDBStore) Scan(ctx context.Context, image string, ks types.KeySchema, cursor []byte, limit int, fn func(types.Item, int) error) ([]byte, error) {
	b, e, err := keys.SegmentRange(s.l.imagePrefix(image), 0, 1)
	if err != nil {
		return nil, err
	}
	if cursor != nil {
		b = cursor
	}
	type page struct {
		items []engine.ItemRecord
		res   engine.ScanResult
	}
	p, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (page, error) {
		var p page
		res, err := s.ScanTx(tr, image, ks, engine.RangeOptions{Begin: b, End: e, Limit: limit, Snapshot: true}, func(r engine.ItemRecord) (bool, error) {
			p.items = append(p.items, r)
			return true, nil
		})
		p.res = res
		return p, err
	})
	if err != nil {
		return nil, err
	}
	for _, r := range p.items {
		if err := fn(r.Item, r.Size); err != nil {
			return nil, err
		}
	}
	if !p.res.More {
		return nil, nil
	}
	return p.res.ResumeBegin, nil
}

// Stats implements Store.
func (s *FDBStore) Stats(ctx context.Context, image string) (int64, int64, error) {
	type st struct{ items, bytes int64 }
	r, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (st, error) {
		i, b, err := s.StatsTx(tr, image)
		return st{i, b}, err
	})
	return r.items, r.bytes, err
}

// Drop implements Store.
func (s *FDBStore) Drop(ctx context.Context, image string) error {
	_, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (struct{}, error) {
		s.DropTx(tr, image)
		return struct{}{}, nil
	})
	return err
}
