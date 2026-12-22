package streams

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Defaults of Config.
const (
	DefaultShards         = 4
	DefaultMaxShards      = 256
	DefaultRetention      = 24 * time.Hour
	DefaultIteratorTTL    = 15 * time.Minute
	DefaultSplitThreshold = 60_000 // records per shard per minute (1 000/s)
)

// Config configures the streams service.
type Config struct {
	// Shards is the number of shards of the first generation of a stream
	// (decision Q3: 4).
	Shards int
	// MaxShards bounds the shard count reached by splits.
	MaxShards int
	// Retention is how long records stay readable (24 h). Closed
	// generations and disabled streams disappear Retention after they
	// were closed.
	Retention time.Duration
	// IteratorTTL is the lifetime of a shard iterator (15 min).
	IteratorTTL time.Duration
	// SplitThreshold is the number of records written to one shard in one
	// minute above which the purge job doubles the shard count of the
	// stream (a new generation). Negative disables automatic splits and
	// the rate counters.
	SplitThreshold int64
	// Now is the clock (iterators, purge, generation times); default
	// time.Now. Record times come from the write request (engine.Tx.Now).
	Now func() time.Time
}

// Service implements DynamoDB Streams: the mutation hook that writes the
// records, the catalog hook that opens and closes generations, the four
// API operations and the purge job.
type Service struct {
	cat   *catalog.Catalog
	db    *fdbx.DB
	cfg   Config
	store *store
	cache stateCache
	// recDir holds one directory of records per table (records.go).
	recDir directory.DirectorySubspace
}

// New opens the streams service of the catalog's cell.
func New(ctx context.Context, cat *catalog.Catalog, cfg Config) (*Service, error) {
	if cfg.Shards <= 0 {
		cfg.Shards = DefaultShards
	}
	if cfg.MaxShards <= 0 {
		cfg.MaxShards = DefaultMaxShards
	}
	if cfg.MaxShards > 0xFFFF {
		cfg.MaxShards = 0xFFFF
	}
	if cfg.Shards > cfg.MaxShards {
		return nil, fmt.Errorf("streams: %d shards above the maximum %d", cfg.Shards, cfg.MaxShards)
	}
	if cfg.Retention <= 0 {
		cfg.Retention = DefaultRetention
	}
	if cfg.IteratorTTL <= 0 {
		cfg.IteratorTTL = DefaultIteratorTTL
	}
	if cfg.SplitThreshold == 0 {
		cfg.SplitThreshold = DefaultSplitThreshold
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	st, err := openStore(ctx, cat.DB())
	if err != nil {
		return nil, err
	}
	recDir, err := cat.DB().Dir(ctx, "stream-records")
	if err != nil {
		return nil, err
	}
	return &Service{cat: cat, db: cat.DB(), cfg: cfg, store: st, recDir: recDir}, nil
}

// Config returns the effective configuration.
func (s *Service) Config() Config { return s.cfg }

// ---- Catalog hook: generations follow the stream specification.

// CatalogHooks returns the hooks to install with Catalog.SetStreamHooks.
func (s *Service) CatalogHooks() catalog.StreamHooks {
	return catalog.StreamHooks{OnChange: s.onStreamChange, OnDrop: s.onDrop}
}

const labelLayout = "2006-01-02T15:04:05.000"

func (s *Service) onStreamChange(tr fdb.Transaction, prev catalog.Stream, t *catalog.Table) error {
	st, err := ReadState(t)
	if err != nil {
		return err
	}
	now := s.cfg.Now()
	if t.Stream.Enabled {
		created, err := time.ParseInLocation(labelLayout, t.Stream.Label, time.UTC)
		if err != nil {
			created = now.UTC().Truncate(time.Millisecond)
		}
		// A new stream needs a new ARN: the label must differ from every
		// earlier one (two enables within a millisecond).
		if n := len(st.Streams); n > 0 && !created.After(st.Streams[n-1].Created) {
			created = st.Streams[n-1].Created.Add(time.Millisecond)
		}
		t.Stream.Label = catalog.StreamLabel(created)
		if cur := st.Current(); cur != nil { // not reachable through UpdateTable
			s.closeStream(tr, t, cur, now)
		}
		if err := s.allocRecords(tr, t, st); err != nil {
			return err
		}
		g := s.newGen(st, s.cfg.Shards, 0, now)
		st.Streams = append(st.Streams, &Stream{Label: t.Stream.Label, ViewType: t.Stream.ViewType, Created: created, Gens: []*Gen{g}})
		s.store.setBoundary(tr, t.ID, g.Num, boundStart)
	} else if cur := st.Current(); cur != nil {
		s.closeStream(tr, t, cur, now)
	}
	return t.SetExt(ExtName, st)
}

// newGen allocates the next generation of the table.
func (s *Service) newGen(st *State, shards int, parent uint64, now time.Time) *Gen {
	g := &Gen{Num: st.NextGen, Shards: shards, CreatedMs: max(now.UnixMilli(), st.lastCreatedMs()+1), Parent: parent}
	st.NextGen++
	return g
}

func (s *Service) closeGen(tr fdb.Transaction, t *catalog.Table, g *Gen, now time.Time) {
	if g.Closed {
		return
	}
	g.Closed, g.ClosedAt = true, now
	s.store.setBoundary(tr, t.ID, g.Num, boundEnd)
}

func (s *Service) closeStream(tr fdb.Transaction, t *catalog.Table, cur *Stream, now time.Time) {
	if g := cur.Open(); g != nil {
		s.closeGen(tr, t, g, now)
	}
	cur.Disabled = now
}

// ErrNoStream is returned by Split for a table without an enabled stream.
var ErrNoStream = errors.New("streams: no enabled stream")

// ErrMaxShards is returned by Split when doubling would exceed MaxShards.
var ErrMaxShards = errors.New("streams: shard limit reached")

// Split starts a new generation of the table's enabled stream with twice
// as many shards: the open shards are closed, and child shard j has parent
// j % N. Records of an item keep their order for a consumer that reads a
// parent shard before its children (KCL).
func (s *Service) Split(ctx context.Context, table string) error {
	_, err := s.cat.Mutate(ctx, table, func(tr fdb.Transaction, t *catalog.Table) error {
		return s.splitTx(tr, t)
	})
	return err
}

func (s *Service) splitTx(tr fdb.Transaction, t *catalog.Table) error {
	st, err := ReadState(t)
	if err != nil {
		return err
	}
	cur := st.Current()
	var g *Gen
	if cur != nil {
		g = cur.Open()
	}
	if g == nil || !t.Stream.Enabled {
		return ErrNoStream
	}
	if g.Shards*2 > s.cfg.MaxShards {
		return ErrMaxShards
	}
	now := s.cfg.Now()
	s.closeGen(tr, t, g, now)
	ng := s.newGen(st, g.Shards*2, g.Num, now)
	// Same cluster as the parent: its offset (set by a move) keeps the
	// child's sequence numbers above the parent's.
	ng.SeqOffset = g.SeqOffset
	cur.Gens = append(cur.Gens, ng)
	s.store.setBoundary(tr, t.ID, ng.Num, boundStart)
	return t.SetExt(ExtName, st)
}

// ---- Mutation hook: one record per item change.

// Hook returns the mutation hook that writes stream records.
func (s *Service) Hook() engine.MutationHook { return hook{s} }

type hook struct{ s *Service }

func (hook) Name() string { return "streams" }

func (h hook) OnMutation(_ context.Context, m *engine.Mutation) error {
	t := m.Table
	if !t.Stream.Enabled || (m.Old == nil && m.New == nil) || types.EqualItems(m.Old, m.New) {
		return nil
	}
	st, err := h.s.cache.get(t)
	if err != nil {
		return err
	}
	cur := st.Current()
	if cur == nil {
		return nil
	}
	g := cur.Open()
	if g == nil {
		return nil
	}
	shard, err := shardOf(t, m.Key, g.Shards)
	if err != nil {
		return err
	}
	rec := newRecord(cur.ViewType, m.Key, m.Old, m.New, m.Tx.Origin.Service, m.Tx.Now)
	idx := m.Tx.NextRecordIndex()
	for i, c := range keys.SplitChunks(rec.encode()) {
		key, off := keys.StreamKey(st.recPrefix(t), g.Num, uint64(shard), idx, i)
		fdbx.SetVersionstampedKey(m.Tx.Tr, key, off, c)
	}
	if h.s.cfg.SplitThreshold > 0 {
		h.s.store.addRate(m.Tx.Tr, t.ID, g.Num, shard, m.Tx.Now.UnixMilli())
	}
	return nil
}

// shardOf returns the shard of an item: Hash32 of its encoded partition key
// modulo the shard count.
func shardOf(t *catalog.Table, key types.Item, shards int) (int, error) {
	pk, ok := key[t.KeySchema.PartitionKey]
	if !ok {
		return 0, fmt.Errorf("streams: key without partition key %q", t.KeySchema.PartitionKey)
	}
	enc, err := keys.AppendKeyValue(nil, pk)
	if err != nil {
		return 0, err
	}
	return int(keys.Hash32(enc) % uint32(shards)), nil
}
