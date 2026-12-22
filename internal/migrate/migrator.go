package migrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// Cell is one cell of the router, with its job queue and registry (the
// mover's jobs run in the target cell's queue).
type Cell struct {
	Name     string
	Server   *server.Server
	Queue    *jobs.Queue
	Registry *jobs.Registry
}

// Defaults of Config.
const (
	DefaultSegments     = 16
	DefaultStepItems    = 500
	DefaultStepBytes    = 1 << 20
	DefaultStepRecords  = 500
	DefaultLagRecords   = 1000
	DefaultMaxRounds    = 8
	DefaultLease        = 15 * time.Second
	DefaultPoll         = 250 * time.Millisecond
	DefaultCleanupGrace = time.Minute
	DefaultCleanupEvery = time.Minute
)

// Config configures a Migrator. Zero values take the defaults.
type Config struct {
	// Router is the router of the cells (directory, binders).
	Router *placement.Router
	// Cells are the router's cells with their queues and registries.
	Cells []Cell
	// Control is the move records (default: opened on the directory's
	// database).
	Control *Control
	Logger  *slog.Logger
	// Segments is the number of copy tasks (ranges of the item space);
	// StepItems and StepBytes bound one copy step, StepRecords (and
	// StepBytes) one journal replay step.
	Segments, StepItems, StepBytes, StepRecords int
	// LagRecords: a catch-up round that replayed at most this many
	// records ends the rounds (the source is fenced); MaxRounds bounds
	// the rounds whatever the lag.
	LagRecords int64
	MaxRounds  int
	// Lease is how long a supervisor keeps a move without renewing it
	// (another process takes over after it), and the drainer's lease.
	Lease time.Duration
	// Poll is the supervisor's period.
	Poll time.Duration
	// CleanupGrace is how long the source keeps the data of a table that
	// moved away (in-flight retries of a request may still read their
	// idempotency marker there; it must exceed the FDB retry budget);
	// CleanupEvery is the period of the cleanup job. A move back into a
	// cell reclaims a remnant older than ReclaimAfter at once (default:
	// twice the retry budget) and waits for a younger one.
	CleanupGrace, CleanupEvery, ReclaimAfter time.Duration
	// Owner names this process in leases (default a random ID).
	Owner string
	Now   func() time.Time
	// Hooks for tests: called at the named points of a move (see hook
	// names in supervise.go); an error stops the supervisor's step there,
	// as a crash would.
	Hook func(point string, r *Record) error
}

// Migrator moves tables between the cells of a router (doc.go).
type Migrator struct {
	cfg    Config
	ctl    *Control
	router *placement.Router
	dir    *placement.Directory
	cells  map[string]*cell
	order  []string
	log    *slog.Logger

	mu      sync.Mutex
	running map[string]bool // moves this process is driving now
}

// New builds a Migrator for the cells of cfg.Router.
func New(ctx context.Context, cfg Config) (*Migrator, error) {
	if cfg.Router == nil {
		return nil, errors.New("migrate: no router")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Segments <= 0 {
		cfg.Segments = DefaultSegments
	}
	if cfg.StepItems <= 0 {
		cfg.StepItems = DefaultStepItems
	}
	if cfg.StepBytes <= 0 {
		cfg.StepBytes = DefaultStepBytes
	}
	if cfg.StepRecords <= 0 {
		cfg.StepRecords = DefaultStepRecords
	}
	if cfg.LagRecords <= 0 {
		cfg.LagRecords = DefaultLagRecords
	}
	if cfg.MaxRounds <= 0 {
		cfg.MaxRounds = DefaultMaxRounds
	}
	if cfg.Lease <= 0 {
		cfg.Lease = DefaultLease
	}
	if cfg.Poll <= 0 {
		cfg.Poll = DefaultPoll
	}
	if cfg.CleanupGrace <= 0 {
		cfg.CleanupGrace = DefaultCleanupGrace
	}
	if cfg.CleanupEvery <= 0 {
		cfg.CleanupEvery = DefaultCleanupEvery
	}
	if cfg.Owner == "" {
		cfg.Owner = protocol.NewUUID()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	m := &Migrator{cfg: cfg, router: cfg.Router, dir: cfg.Router.Directory(), cells: map[string]*cell{}, log: cfg.Logger, running: map[string]bool{}}
	if cfg.ReclaimAfter <= 0 {
		m.cfg.ReclaimAfter = 2 * cfg.Router.Server(cfg.Router.Cells()[0]).Catalog.DB().RetryBudget()
	}
	m.ctl = cfg.Control
	if m.ctl == nil {
		ctl, err := OpenControl(ctx, m.dir.DB())
		if err != nil {
			return nil, err
		}
		m.ctl = ctl
	}
	m.ctl.now = cfg.Now
	for _, c := range cfg.Cells {
		if c.Server == nil || c.Queue == nil || c.Registry == nil {
			return nil, fmt.Errorf("migrate: cell %q needs a server, a queue and a registry", c.Name)
		}
		b := cfg.Router.Binder(c.Name)
		if b == nil {
			return nil, fmt.Errorf("migrate: cell %q is not served by the router", c.Name)
		}
		x, err := openCell(ctx, c, b)
		if err != nil {
			return nil, err
		}
		m.cells[c.Name] = x
		m.order = append(m.order, c.Name)
	}
	return m, nil
}

// Control returns the move records.
func (m *Migrator) Control() *Control { return m.ctl }

// Register adds the mover's job handlers to every cell's registry and
// schedules the cleanup job of each cell (call before the runners start).
func (m *Migrator) Register() {
	for _, name := range m.order {
		c := m.cells[name]
		reg := m.regOf(name)
		reg.Register(KindCopy, jobs.Handler{Step: m.copyStep(c)})
		reg.Register(KindCatchup, jobs.Handler{Step: m.catchupStep(c)})
		reg.Register(KindCleanup, jobs.Handler{Step: m.cleanupStep(c)})
		reg.Schedule(jobs.Schedule{Kind: KindCleanup, Every: m.cfg.CleanupEvery})
	}
}

func (m *Migrator) regOf(name string) *jobs.Registry {
	for _, c := range m.cfg.Cells {
		if c.Name == name {
			return c.Registry
		}
	}
	return nil
}

// Request asks for table to move to cell to (Control.Request); Run (or
// Tick) does the move.
func (m *Migrator) Request(ctx context.Context, table, to string) (*Record, error) {
	if m.cells[to] == nil {
		return nil, fmt.Errorf("migrate: unknown cell %q", to)
	}
	return m.ctl.Request(ctx, table, to)
}

// Abort asks for the move of table to be rolled back (Control.Abort).
func (m *Migrator) Abort(ctx context.Context, table string) (*Record, error) {
	return m.ctl.Abort(ctx, table)
}

// Status returns the record of the last move of table.
func (m *Migrator) Status(ctx context.Context, table string) (*Record, error) {
	return m.ctl.Get(ctx, table)
}

// Run supervises the moves until ctx ends: every Poll it drives the moves
// it can lease.
func (m *Migrator) Run(ctx context.Context) error {
	t := time.NewTicker(m.cfg.Poll)
	defer t.Stop()
	for {
		if err := m.Tick(ctx); err != nil && ctx.Err() == nil {
			m.log.Warn("migrate: supervisor", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// Tick drives every move not yet over that no other supervisor holds, one
// goroutine per move (a move already driven by this process is skipped).
func (m *Migrator) Tick(ctx context.Context) error {
	rs, err := m.ctl.List(ctx)
	if err != nil {
		return err
	}
	now := m.cfg.Now().UnixMilli()
	for _, r := range rs {
		if Terminal(r.State) || (r.Owner != "" && r.Owner != m.cfg.Owner && r.LeaseMs > now) {
			continue
		}
		if r.State == StateRequested && r.NotBeforeMs > now && !r.AbortRequested {
			continue
		}
		m.mu.Lock()
		busy := m.running[r.Table]
		if !busy {
			m.running[r.Table] = true
		}
		m.mu.Unlock()
		if busy {
			continue
		}
		go func(r *Record) {
			defer func() {
				m.mu.Lock()
				delete(m.running, r.Table)
				m.mu.Unlock()
			}()
			if err := m.drive(ctx, r); err != nil && ctx.Err() == nil && !errors.Is(err, errLost) && !errors.Is(err, errLeaseLost) && !errors.Is(err, context.Canceled) {
				m.log.Warn("migrate: move", "table", r.Table, "id", r.ID, "state", r.State, "err", err)
			}
		}(r)
	}
	return nil
}

// Migrate requests a move of table to cell to and waits for its end
// (tests, tools); Run must be running, or Migrate ticks itself.
func (m *Migrator) Migrate(ctx context.Context, table, to string) (*Record, error) {
	r, err := m.Request(ctx, table, to)
	if err != nil {
		return r, err
	}
	return m.Wait(ctx, table, r.ID)
}

// Wait waits for move id of table to end, ticking the supervisor.
func (m *Migrator) Wait(ctx context.Context, table, id string) (*Record, error) {
	for {
		r, err := m.ctl.Get(ctx, table)
		if err != nil {
			return nil, err
		}
		if r == nil || r.ID != id {
			return r, errLost
		}
		if Terminal(r.State) {
			return r, nil
		}
		if err := m.Tick(ctx); err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return r, ctx.Err()
		case <-time.After(m.cfg.Poll):
		}
	}
}

// FenceOf returns the versionstamp of the commit that fenced table
// tableID in cell (ok false when that cell holds no fence of it).
func (m *Migrator) FenceOf(ctx context.Context, cellName, tableID string) (keys.Versionstamp, bool, error) {
	c := m.cells[cellName]
	if c == nil {
		return keys.Versionstamp{}, false, fmt.Errorf("migrate: unknown cell %q", cellName)
	}
	type res struct {
		vs keys.Versionstamp
		ok bool
	}
	r, err := fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (res, error) {
		vs, ok, err := c.fenceVS(tr, tableID)
		return res{vs, ok}, err
	})
	return r.vs, r.ok, err
}
