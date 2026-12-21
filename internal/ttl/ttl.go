package ttl

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Job kinds of the package.
const (
	// KindSweep deletes expired items: one task per TTL bucket
	// (keys.TTLBuckets), each walking every table with TTL enabled.
	KindSweep = "ttl.sweep"
	// KindBackfill indexes the items that existed when TTL was enabled on
	// a table too large to index in the UpdateTimeToLive transaction
	// (params: BackfillParams; one task per item space segment).
	KindBackfill = "ttl.backfill"
)

// ExtName is the key of the package's state in catalog.Table.Ext.
const ExtName = "ttl"

// OriginOp is engine.Origin.Op of the deletions made by the sweeper. They
// also carry Origin.Service = true: a stream record of such a deletion has
// userIdentity {"type": "Service", "principalId": "dynamodb.amazonaws.com"}.
const OriginOp = "TTL"

// MaxAge is how far in the past an expiry date may be for the item to be
// deleted: DynamoDB ignores TTL values more than five years old.
const MaxAge = 5 * 365 * 24 * time.Hour

// Defaults of Config.
const (
	DefaultSweepEvery    = time.Minute
	DefaultBatch         = 200
	DefaultMaxBytes      = 1 << 20
	DefaultBackfillBatch = 500
	DefaultInlineItems   = 1000
	backfillSegments     = 16
	sweepTablesPerStep   = 64
	sweepPrefetch        = 16
)

// Config tunes the TTL feature. The zero value gives the defaults.
type Config struct {
	// SweepEvery is the period of the sweep job (default one minute).
	SweepEvery time.Duration
	// Batch is the number of TTL entries a sweep step handles at most
	// (default 200); MaxBytes bounds the size of the items one step
	// deletes (default 1 MB; at least one item per step).
	Batch    int
	MaxBytes int
	// BackfillBatch is the number of items a backfill step indexes at most
	// (default 500, and at most MaxBytes of items).
	BackfillBatch int
	// InlineItems is the number of items UpdateTimeToLive indexes in its
	// own transaction (default 1000, at most 1 MB): a smaller table goes
	// straight to ENABLED, a larger one stays ENABLING until the
	// KindBackfill job ends.
	InlineItems int
	// Now is the clock of the sweeper (default time.Now).
	Now    func() time.Time
	Logger *slog.Logger
}

func (c *Config) defaults() {
	if c.SweepEvery <= 0 {
		c.SweepEvery = DefaultSweepEvery
	}
	if c.Batch <= 0 {
		c.Batch = DefaultBatch
	}
	if c.MaxBytes <= 0 {
		c.MaxBytes = DefaultMaxBytes
	}
	if c.BackfillBatch <= 0 {
		c.BackfillBatch = DefaultBackfillBatch
	}
	if c.InlineItems <= 0 {
		c.InlineItems = DefaultInlineItems
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Service is the TTL feature of a server: the control operations, the
// index hook and the job handlers.
type Service struct {
	Catalog *catalog.Catalog
	Engine  *engine.Engine
	cfg     Config
	// dir holds the sweep ownership keys: ('sweep', bucket) -> job ID.
	dir subspace.Subspace
}

// New returns the TTL service of an engine. Register Hook on the engine,
// the handlers on the jobs registry and SweepSchedule on the workers.
func New(ctx context.Context, eng *engine.Engine, cfg Config) (*Service, error) {
	cfg.defaults()
	dir, err := eng.DB.Dir(ctx, "ttl")
	if err != nil {
		return nil, err
	}
	return &Service{Catalog: eng.Catalog, Engine: eng, cfg: cfg, dir: dir}, nil
}

// Config returns the configuration in use (defaults applied).
func (s *Service) Config() Config { return s.cfg }

// State is the package's state of a table, in Table.Ext[ExtName]. The
// catalog's Table.TTL holds the attribute and whether TTL is on; State
// says whether the existing items are indexed yet and numbers the
// enablings, so a backfill of an older enabling stops.
type State struct {
	// Status is ENABLING (backfill running) or ENABLED; meaningless while
	// Table.TTL.Enabled is false.
	Status string `json:"status"`
	// Gen is incremented on every enabling.
	Gen int64 `json:"gen"`
}

// StateOf returns the TTL state of a table.
func StateOf(t *catalog.Table) State {
	var st State
	if ok, err := t.GetExt(ExtName, &st); !ok || err != nil || st.Status == "" {
		st.Status = string(api.TimeToLiveStatusEnabled)
	}
	return st
}

// Status returns the TimeToLiveStatus of a table.
func Status(t *catalog.Table) api.TimeToLiveStatus {
	if !t.TTL.Enabled {
		return api.TimeToLiveStatusDisabled
	}
	return api.TimeToLiveStatus(StateOf(t).Status)
}

// Expiry returns the expiry date (seconds since the Unix epoch) an
// attribute value stands for: a number, truncated to an integer. Other
// types, negative numbers and numbers beyond 2^64 have none (the item
// never expires), as in DynamoDB where only a Number TTL attribute counts.
func Expiry(v types.AV) (uint64, bool) {
	if v.Kind != types.KindN || strings.HasPrefix(v.N, "-") {
		return 0, false
	}
	s := v.N
	if i := strings.IndexByte(s, '.'); i >= 0 {
		s = s[:i]
	}
	if s == "" {
		return 0, true
	}
	u, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return u, true
}

// itemExpiry returns the expiry of an item for the attribute attr.
func itemExpiry(item types.Item, attr string) (uint64, bool) {
	if item == nil || attr == "" {
		return 0, false
	}
	v, ok := item[attr]
	if !ok {
		return 0, false
	}
	return Expiry(v)
}

// eligible reports whether an item whose expiry is exp may be deleted at
// now: exp is in the past, but not more than MaxAge ago.
func eligible(exp uint64, now time.Time) bool {
	sec := now.Unix()
	if sec < 0 || exp > uint64(sec) {
		return false
	}
	return !tooOld(exp, now)
}

// tooOld reports whether exp is more than MaxAge before now (never
// deleted, so never indexed).
func tooOld(exp uint64, now time.Time) bool {
	floor := now.Add(-MaxAge).Unix()
	return floor > 0 && exp < uint64(floor)
}
