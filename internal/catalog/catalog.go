package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// Config holds the deployment identity used in ARNs and descriptions.
type Config struct {
	// Region and Account appear in ARNs: arn:aws:dynamodb:<Region>:<Account>:table/<name>.
	Region  string
	Account string
	// Endpoint is the address DescribeEndpoints returns (host[:port]);
	// default the address the request was sent to.
	Endpoint string
	// Now is the clock; default time.Now.
	Now func() time.Time
	// Keyring encrypts the secrets of the access keys (keyring.go); nil
	// stores them in clear.
	Keyring *Keyring
}

// JobEnqueuer starts background work in the transaction that needs it
// (implemented by *jobs.Queue). Kinds used by the catalog: KindDropTable.
type JobEnqueuer interface {
	EnqueueTx(tr fdb.Transaction, kind string, params any, ranges [][2][]byte) (string, error)
}

// Job kinds owned by the catalog.
const (
	// KindDropTable finishes a DeleteTable (params: DropParams).
	KindDropTable = "catalog.drop-table"
)

// DropParams are the parameters of a KindDropTable job.
type DropParams struct {
	Name string `json:"name"`
	ID   string `json:"id"`
}

// Catalog stores table descriptors and credentials in the cell's "catalog"
// directory and allocates table prefixes in its "tables" directory.
type Catalog struct {
	db     *fdbx.DB
	cfg    Config
	meta   subspace.Subspace
	tables directory.DirectorySubspace
	// markers is the prefix of the cell's idempotency markers (idem.go).
	markers []byte

	// Jobs, when set, receives the background part of DeleteTable (so a
	// crash between the two transactions is finished by a worker).
	Jobs JobEnqueuer

	indexHooks    IndexHooks
	streamHooks   StreamHooks
	describeHooks []DescribeHook // restore.go
	dropGuard     DropGuard      // restore.go
	createGuard   CreateGuard    // placement.go
	updateHook    UpdateHook     // globaltables.go
	deleteHook    DeleteHook     // globaltables.go

	mu    sync.Mutex
	cache cacheState

	cacheHits, cacheRevalidated, cacheMisses atomic.Int64
}

// CacheStats counts the descriptor lookups (Lookup, hence Table) since the
// catalog was opened.
type CacheStats struct {
	// Hits were served from the cache, the metadata version unchanged.
	Hits int64
	// Revalidated were served from the cache after one extra read (the
	// metadata version moved, the cell's catalog version did not).
	Revalidated int64
	// Misses read the descriptor from FDB.
	Misses int64
}

// CacheStats returns the descriptor cache counters (metrics).
func (c *Catalog) CacheStats() CacheStats {
	return CacheStats{Hits: c.cacheHits.Load(), Revalidated: c.cacheRevalidated.Load(), Misses: c.cacheMisses.Load()}
}

type cacheState struct {
	mv      []byte // metadata version at which the entries were validated
	ver     int64  // catalog version of the entries
	entries map[string]*Table
}

// New opens (or creates) the catalog of db's cell.
func New(ctx context.Context, db *fdbx.DB, cfg Config) (*Catalog, error) {
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Account == "" {
		cfg.Account = "000000000000"
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	meta, err := db.Dir(ctx, "catalog")
	if err != nil {
		return nil, err
	}
	tables, err := db.Dir(ctx, "tables")
	if err != nil {
		return nil, err
	}
	markers, err := db.Dir(ctx, "markers")
	if err != nil {
		return nil, err
	}
	return &Catalog{db: db, cfg: cfg, meta: meta, tables: tables, markers: markers.Bytes(), cache: cacheState{entries: map[string]*Table{}}}, nil
}

// DB returns the database the catalog lives in.
func (c *Catalog) DB() *fdbx.DB { return c.db }

// Config returns the catalog configuration.
func (c *Catalog) Config() Config { return c.cfg }

// Now returns the catalog clock.
func (c *Catalog) Now() time.Time { return c.cfg.Now() }

func (c *Catalog) descKey(name string) fdb.Key { return c.meta.Pack(tuple.Tuple{"t", name}) }
func (c *Catalog) idKey(id string) fdb.Key     { return c.meta.Pack(tuple.Tuple{"id", id}) }
func (c *Catalog) verKey() fdb.Key             { return c.meta.Pack(tuple.Tuple{"v"}) }

// statsKey is a sharded counter of a table: field 'c' (items) or 'b' (bytes).
func (c *Catalog) statsKey(id string, shard int, field string) fdb.Key {
	return c.meta.Pack(tuple.Tuple{"n", id, int64(shard), field})
}

// StatsShards is the number of counter shards per table.
const StatsShards = 16

// AddStats adds to the item count and size of a table (atomic, no conflict).
// shard spreads the counters (e.g. keys.Hash32(pk) % StatsShards).
func (c *Catalog) AddStats(tr fdb.Transaction, t *Table, shard int, items, bytes int64) {
	shard %= StatsShards
	if items != 0 {
		fdbx.AddInt64(tr, c.statsKey(t.ID, shard, "c"), items)
	}
	if bytes != 0 {
		fdbx.AddInt64(tr, c.statsKey(t.ID, shard, "b"), bytes)
	}
}

// Stats returns the item count and total item size of a table (snapshot
// read).
func (c *Catalog) Stats(tr fdb.ReadTransaction, t *Table) (items, size int64, err error) {
	b, e := c.meta.Sub("n", t.ID).FDBRangeKeys()
	kvs, err := fdbx.ReadAll(tr.Snapshot(), b.FDBKey(), e.FDBKey())
	if err != nil {
		return 0, 0, err
	}
	for _, kv := range kvs {
		tu, err := c.meta.Unpack(kv.Key)
		if err != nil || len(tu) != 4 {
			continue
		}
		switch tu[3] {
		case "c":
			items += fdbx.DecodeInt64(kv.Value)
		case "b":
			size += fdbx.DecodeInt64(kv.Value)
		}
	}
	return items, size, nil
}

// Table returns the descriptor of an active table for a data plane
// operation in tr, or the ResourceNotFoundException DynamoDB sends. When tr
// is a read-write fdb.Transaction, a read conflict is added on the
// descriptor: a concurrent UpdateTable or DeleteTable of this table makes
// the transaction retry with the new descriptor.
func (c *Catalog) Table(tr fdb.ReadTransaction, name string) (*Table, error) {
	t, err := c.Lookup(tr, name)
	if err != nil {
		return nil, err
	}
	if t == nil || !t.Active() {
		return nil, NotFound()
	}
	return t, nil
}

// Lookup returns the descriptor of name in any status, or nil. It is served
// from the cache when the metadata version (snapshot read, free with the
// read version) or else the catalog version has not changed.
func (c *Catalog) Lookup(tr fdb.ReadTransaction, name string) (*Table, error) {
	key := c.descKey(name)
	if w, ok := tr.(fdb.Transaction); ok {
		if err := w.AddReadConflictKey(key); err != nil {
			return nil, err
		}
	}
	mv, err := fdbx.MetadataVersion(tr)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if bytes.Equal(mv, c.cache.mv) {
		if t, ok := c.cache.entries[name]; ok {
			c.mu.Unlock()
			c.cacheHits.Add(1)
			return t, nil
		}
	}
	c.mu.Unlock()

	// The metadata version moved (any catalog change in the cluster, other
	// cells and tests included): check our own catalog version.
	vb, err := tr.Snapshot().Get(c.verKey()).Get()
	if err != nil {
		return nil, err
	}
	ver := fdbx.DecodeInt64(vb)
	c.mu.Lock()
	if ver == c.cache.ver && c.cache.mv != nil {
		c.cache.mv = mv
		if t, ok := c.cache.entries[name]; ok {
			c.mu.Unlock()
			c.cacheRevalidated.Add(1)
			return t, nil
		}
	}
	c.mu.Unlock()
	c.cacheMisses.Add(1)

	t, err := c.load(tr.Snapshot(), name)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if ver > c.cache.ver || c.cache.mv == nil {
		c.cache = cacheState{mv: mv, ver: ver, entries: map[string]*Table{}}
	}
	if ver == c.cache.ver {
		c.cache.entries[name] = t
	}
	c.mu.Unlock()
	return t, nil
}

// load reads a descriptor without the cache (nil when absent).
func (c *Catalog) load(tr fdb.ReadTransaction, name string) (*Table, error) {
	v, err := tr.Get(c.descKey(name)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var t Table
	if err := json.Unmarshal(v, &t); err != nil {
		return nil, fmt.Errorf("catalog: descriptor of %q: %w", name, err)
	}
	return &t, nil
}

// Get returns the descriptor of an active table in its own read
// transaction (or ResourceNotFoundException).
func (c *Catalog) Get(ctx context.Context, name string) (*Table, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (*Table, error) { return c.Table(tr, name) })
}

// ReadForUpdate reads the current descriptor in tr without the cache, with
// a read conflict (nil when absent). Use it before Save.
func (c *Catalog) ReadForUpdate(tr fdb.Transaction, name string) (*Table, error) {
	return c.load(tr, name)
}

// Save writes t (Version incremented) and invalidates every cache: the
// catalog version and the metadata version change at commit. Do not read
// the metadata version (Catalog.Table, Lookup) in tr after Save.
func (c *Catalog) Save(tr fdb.Transaction, t *Table) error {
	t.Version++
	b, err := json.Marshal(t)
	if err != nil {
		return err
	}
	tr.Set(c.descKey(t.Name), b)
	c.bump(tr)
	return nil
}

func (c *Catalog) bump(tr fdb.Transaction) {
	fdbx.AddInt64(tr, c.verKey(), 1)
	fdbx.BumpMetadataVersion(tr)
}

// Mutate changes the descriptor of an existing table (any status) in its
// own transaction: fn receives a copy to modify, which is then saved. fn
// may return an error to abort. Other packages use it for their settings
// (TTL, streams, index status) and Table.SetExt for their own state. The
// change carries an idempotency marker (RunMarked), so fn is applied once
// even when the commit result is unknown; a table dropped and recreated
// since the lookup is ResourceNotFoundException.
func (c *Catalog) Mutate(ctx context.Context, name string, fn func(tr fdb.Transaction, t *Table) error) (*Table, error) {
	t0, err := c.lookup(ctx, name)
	if err != nil {
		return nil, err
	}
	if t0 == nil {
		return nil, TableNotFound(name)
	}
	return RunMarked(ctx, c, t0, func(tr fdb.Transaction) (*Table, error) {
		return c.MutateTx(tr, name, func(tr fdb.Transaction, t *Table) error {
			if t.ID != t0.ID {
				return TableNotFound(name)
			}
			return fn(tr, t)
		})
	})
}

// MutateTx is Mutate inside an existing transaction. It returns
// ResourceNotFoundException when the table does not exist.
func (c *Catalog) MutateTx(tr fdb.Transaction, name string, fn func(tr fdb.Transaction, t *Table) error) (*Table, error) {
	cur, err := c.ReadForUpdate(tr, name)
	if err != nil {
		return nil, err
	}
	if cur == nil {
		return nil, TableNotFound(name)
	}
	t := cur.Clone()
	if err := fn(tr, t); err != nil {
		return nil, err
	}
	if err := c.Save(tr, t); err != nil {
		return nil, err
	}
	return t, nil
}

// ListNames returns up to limit table names after start (exclusive), in
// order, and whether more exist.
func (c *Catalog) ListNames(tr fdb.ReadTransaction, start string, limit int) ([]string, bool, error) {
	sub := c.meta.Sub("t")
	b, e := sub.FDBRangeKeys()
	begin := b.FDBKey()
	if start != "" {
		begin = append(c.descKey(start), 0x00)
	}
	kvs, err := tr.GetRange(fdb.KeyRange{Begin: begin, End: e}, fdb.RangeOptions{Limit: limit + 1, Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(kvs))
	for _, kv := range kvs {
		tu, err := sub.Unpack(kv.Key)
		if err != nil || len(tu) != 1 {
			return nil, false, fmt.Errorf("catalog: bad descriptor key %x", kv.Key)
		}
		names = append(names, tu[0].(string))
	}
	more := len(names) > limit
	if more {
		names = names[:limit]
	}
	return names, more, nil
}

// TableByID returns the name of the table with internal ID id ("" when it
// no longer exists).
func (c *Catalog) TableByID(tr fdb.ReadTransaction, id string) (string, error) {
	v, err := tr.Get(c.idKey(id)).Get()
	return string(v), err
}

func (c *Catalog) warn(msg string, args ...any) { slog.Default().Warn("catalog: "+msg, args...) }
