package mrec

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// Config tunes a Replicator. Zero values take the defaults.
type Config struct {
	Logger *slog.Logger
	// Now is the physical clock of the HLC and of the leases (time.Now).
	Now func() time.Time
	// Owner names this process in the leases (default: a random ID).
	Owner string
	// Lease is how long a link stays with a process that stopped renewing
	// it (default 10 s); it is renewed at every shipment.
	Lease time.Duration
	// ScanEvery is the period at which the supervisor re-reads the global
	// tables of the region and takes the links nobody holds (default 1 s).
	ScanEvery time.Duration
	// PollMin is the first pause after a failed shipment (it doubles up to
	// 1 s); PollMax the pause of a paused link or of an idle link that
	// could not set its watches (default 5 ms and 50 ms). An idle link
	// otherwise waits on a watch of the outbox (ship.go, idle).
	PollMin, PollMax time.Duration
	// ShardEntries is the number of outbox entries read per shard and per
	// shipment (default 64); BatchBytes bounds the item bytes of one
	// shipment (default 1 MiB, the backfill pages too).
	ShardEntries int
	BatchBytes   int
	// BackfillItems bounds the items of one backfill page (default 256).
	BackfillItems int
	// TombstoneHorizon is the age after which a tombstone is collected
	// (default 24 h): it must exceed the longest replication delay, see
	// doc.go (resurrection).
	TombstoneHorizon time.Duration
	// GCEvery is the period of the tombstone collection (default 1 min).
	GCEvery time.Duration
	// ApplyChunk is the number of versions applied per transaction in the
	// destination (default 32): a shipment is applied by several
	// transactions in parallel, so that a conflict with a local write
	// retries only its chunk.
	ApplyChunk int
	// CallTimeout bounds one shipment to a peer (default 10 s).
	CallTimeout time.Duration
	// Registerer receives the metrics (nil: not registered).
	Registerer prometheus.Registerer
	// Audit makes every local write also record its stamp and image in
	// the table (tests and verification tools: ReadAudit, opDump).
	Audit bool
}

func (c *Config) defaults() {
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Owner == "" {
		c.Owner = protocol.NewUUID()
	}
	if c.Lease <= 0 {
		c.Lease = 10 * time.Second
	}
	if c.ScanEvery <= 0 {
		c.ScanEvery = time.Second
	}
	if c.PollMin <= 0 {
		c.PollMin = 5 * time.Millisecond
	}
	if c.PollMax <= 0 {
		c.PollMax = 50 * time.Millisecond
	}
	if c.ShardEntries <= 0 {
		c.ShardEntries = 64
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = 1 << 20
	}
	if c.BackfillItems <= 0 {
		c.BackfillItems = 256
	}
	if c.TombstoneHorizon <= 0 {
		c.TombstoneHorizon = 24 * time.Hour
	}
	if c.GCEvery <= 0 {
		c.GCEvery = time.Minute
	}
	if c.ApplyChunk <= 0 {
		c.ApplyChunk = 32
	}
	if c.CallTimeout <= 0 {
		c.CallTimeout = 10 * time.Second
	}
}

// Replicator is the MREC backend of package globaltables (its Replicator
// interface): see doc.go. Build it with New, pass it as
// globaltables.Config.Replicator, bind it to the region's cell (BindCell,
// done by internal/server for the regional cell) and run its supervisor
// (Run) in the worker role.
type Replicator struct {
	cfg   Config
	clock *Clock
	m     *metrics

	mu      sync.Mutex
	svc     *globaltables.Service
	cat     *catalog.Catalog
	eng     *engine.Engine
	lim     *throttle.Limiter
	running map[string]context.CancelFunc
	paused  map[string]bool
	bound   chan struct{}
	kickc   chan struct{}
	local   string
}

// New returns a Replicator (not bound yet).
func New(cfg Config) *Replicator {
	cfg.defaults()
	return &Replicator{cfg: cfg, clock: NewClock(cfg.Now), m: newMetrics(cfg.Registerer),
		running: map[string]context.CancelFunc{}, paused: map[string]bool{}, bound: make(chan struct{}), kickc: make(chan struct{}, 1)}
}

// Name implements globaltables.Replicator.
func (r *Replicator) Name() string { return "mrec" }

// Replicating implements globaltables.Replicator: true.
func (r *Replicator) Replicating() bool { return true }

// Clock returns the hybrid logical clock of the region.
func (r *Replicator) Clock() *Clock { return r.clock }

// BindCell attaches the replicator to the region's own cell: the stamping
// hook on its engine (hook.go), the inter-region operations on svc, the
// throttling limiter of the cell (nil: none). Once only.
func (r *Replicator) BindCell(svc *globaltables.Service, cat *catalog.Catalog, eng *engine.Engine, lim *throttle.Limiter) error {
	r.mu.Lock()
	if r.svc != nil {
		r.mu.Unlock()
		return errors.New("mrec: bound twice")
	}
	r.svc, r.cat, r.eng, r.lim, r.local = svc, cat, eng, lim, svc.Config().Region
	r.mu.Unlock()
	eng.AddHook(hook{r})
	for op, h := range map[string]globaltables.InternalHandler{opApply: r.serveApply, opLink: r.serveLink, opDump: r.serveDump} {
		if err := svc.HandleInternal(op, h); err != nil {
			return err
		}
	}
	close(r.bound)
	return nil
}

func (r *Replicator) region() string { return r.local }

// kick wakes the supervisor (a new link to take).
func (r *Replicator) kick() {
	select {
	case r.kickc <- struct{}{}:
	default:
	}
}

func (r *Replicator) now() time.Time { return r.cfg.Now() }

func (r *Replicator) ready() error {
	select {
	case <-r.bound:
		return nil
	default:
		return errors.New("mrec: replicator not bound to a cell")
	}
}

// Pause stops (true) or resumes the shipments of this region to target,
// as if the target were unreachable (tests, partitions): the outbox keeps
// everything until resumed.
func (r *Replicator) Pause(target string, paused bool) {
	r.mu.Lock()
	r.paused[target] = paused
	r.mu.Unlock()
}

func (r *Replicator) isPaused(target string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.paused[target]
}
