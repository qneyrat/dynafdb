package backup

import (
	"context"
	"log/slog"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Defaults of Config.
const (
	DefaultSegments      = 16
	DefaultStepItems     = 500
	DefaultStepBytes     = 1 << 20
	DefaultStepRecords   = 500
	DefaultLatestLag     = 5 * time.Minute
	DefaultCutMargin     = time.Minute
	DefaultCompactEvery  = time.Hour
	DefaultMaintainEvery = time.Minute
	DefaultReadPinLease  = 5 * time.Minute
)

// Config configures the backup service. Zero values take the defaults.
type Config struct {
	// Now is the clock (creation times, restorable window); default
	// time.Now. Journal record times come from the write requests
	// (engine.Tx.Now), so tests set the engine's clock too.
	Now func() time.Time
	// Segments is the number of copy tasks of a table or an image (ranges
	// of the hashed item space taken by different workers).
	Segments int
	// StepItems and StepBytes bound the items one copy step (one
	// transaction) reads; StepRecords (and StepBytes) the journal records
	// one undo, replay or compaction step reads.
	StepItems, StepBytes, StepRecords int
	// LatestLag is how far LatestRestorableDateTime is behind now (five
	// minutes, as DynamoDB). It must be at least CutMargin: a time later
	// than now - CutMargin has no stable cut yet (a write requested before
	// it may still commit), so two restores or exports of it could differ.
	// New does not raise it (tests set a short lag with a fake clock and
	// no write in flight); the caller checks it (cmd/dynafdb raises a
	// default lag to the margin, warns on an explicit lower one).
	LatestLag time.Duration
	// CutMargin bounds how far journal record times may be out of commit
	// order (request time taken before the retry loop, clock skew between
	// API processes): the time-to-version cut scans that far around the
	// restore time. It must exceed the FDB retry budget, plus the 5 s life
	// of a transaction's last attempt (fdbx.TxTimeoutMillis), plus the
	// clock skew; cmd/dynafdb enforces budget + 10 s (flags_backup.go).
	CutMargin time.Duration
	// CompactEvery is how far the PITR base may lag behind the start of the
	// recovery window before a compaction rolls it forward.
	CompactEvery time.Duration
	// MaintainEvery is the period of the maintenance job (compactions,
	// journal purge, cleanup after a disable or a dropped table).
	MaintainEvery time.Duration
	// Day overrides one day (tests): RecoveryPeriodInDays * Day is the
	// recovery window.
	Day time.Duration
	// ReadPinLease is how long the pin of a MaterializeAt (ReadTableAt)
	// lives without progress: every step of the read renews it, and the
	// maintenance job removes a pin whose lease expired (its process died).
	// Default DefaultReadPinLease (cmd/dynafdb: -backup-read-pin-lease).
	ReadPinLease time.Duration
	// Logger receives the warnings of the maintenance job (a PITR base
	// copy restarted); default slog.Default() (internal/server/backup.go
	// sets the server's logger).
	Logger *slog.Logger
}

// Service implements on-demand backups, point-in-time recovery and
// restores (doc.go).
type Service struct {
	cat   *catalog.Catalog
	eng   *engine.Engine
	db    *fdbx.DB
	cfg   Config
	l     layout
	store *FDBStore
	// afterFillStep, when set, runs after each committed step of
	// fillImage (tests: time passing during a long read).
	afterFillStep func()
	// afterSearchShard, when set, runs in each step of a maintenance cut
	// search (cutSearch), after the shard it searched (tests).
	afterSearchShard func(kind string, shard int)
}

// New opens the backup service of the engine's cell.
func New(ctx context.Context, eng *engine.Engine, cfg Config) (*Service, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Segments <= 0 {
		cfg.Segments = DefaultSegments
	}
	if cfg.StepItems <= 0 {
		cfg.StepItems = DefaultStepItems
	}
	if cfg.StepRecords <= 0 {
		cfg.StepRecords = DefaultStepRecords
	}
	if cfg.StepBytes <= 0 {
		cfg.StepBytes = DefaultStepBytes
	}
	if cfg.LatestLag <= 0 {
		cfg.LatestLag = DefaultLatestLag
	}
	if cfg.CutMargin <= 0 {
		cfg.CutMargin = DefaultCutMargin
	}
	if cfg.CompactEvery <= 0 {
		cfg.CompactEvery = DefaultCompactEvery
	}
	if cfg.MaintainEvery <= 0 {
		cfg.MaintainEvery = DefaultMaintainEvery
	}
	if cfg.Day <= 0 {
		cfg.Day = 24 * time.Hour
	}
	if cfg.ReadPinLease <= 0 {
		cfg.ReadPinLease = DefaultReadPinLease
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	dir, err := eng.DB.Dir(ctx, "backups")
	if err != nil {
		return nil, err
	}
	l := layout{sub: dir}
	return &Service{cat: eng.Catalog, eng: eng, db: eng.DB, cfg: cfg, l: l, store: &FDBStore{db: eng.DB, l: l}}, nil
}

// Store returns the FoundationDB image store of the cell.
func (s *Service) Store() *FDBStore { return s.store }

// Config returns the effective configuration.
func (s *Service) Config() Config { return s.cfg }

func (s *Service) nowMs() int64 { return s.cfg.Now().UnixMilli() }

// ---- Writing into a table being restored.

// applyToTable writes item into the table being restored (or deletes key
// when item is nil) in tx, through engine.Apply so that the mutation hooks
// maintain its indexes and counters (its stream, TTL and journal are off).
// fresh skips reading the stored item: the caller knows the key is new.
func (s *Service) applyToTable(ctx context.Context, tx *engine.Tx, t *catalog.Table, key, item types.Item, fresh bool) error {
	var old engine.Stored
	if !fresh {
		var err error
		if old, err = engine.ReadItem(tx.Tr, t, key); err != nil {
			return err
		}
	}
	return s.applyWithOld(ctx, tx, t, key, item, old)
}

// applyWithOld is applyToTable with the stored item already read.
func (s *Service) applyWithOld(ctx context.Context, tx *engine.Tx, t *catalog.Table, key, item types.Item, old engine.Stored) error {
	if item == nil {
		if old.Item == nil {
			return nil
		}
		op := &engine.WriteOp{Kind: engine.WriteDelete, Table: t, Key: keyOnly(t.KeySchema, key)}
		_, err := s.eng.Apply(ctx, tx, &engine.Checked{Op: op, Table: t, Old: old})
		return err
	}
	op := &engine.WriteOp{Kind: engine.WritePut, Table: t, Key: keyOnly(t.KeySchema, item), Item: item}
	_, err := s.eng.Apply(ctx, tx, &engine.Checked{Op: op, Table: t, Old: old, New: item, NewSize: types.ItemSize(item)})
	return err
}

// restoreTx returns the engine transaction state of a restore step.
func (s *Service) restoreTx(tr fdb.Transaction) *engine.Tx {
	return engine.NewTx(tr, engine.Origin{Op: "RestoreTable", Service: true}, s.cfg.Now())
}

// copyRange copies the items of src (a table or an image view) in
// [begin, end) to fn, at most one step's worth, and returns where to resume
// (nil when the range is done).
func (s *Service) copyRange(tr fdb.ReadTransaction, src *catalog.Table, begin, end []byte, fn func(item types.Item, size int) error) ([]byte, error) {
	res, err := engine.ScanItems(tr, src, engine.RangeOptions{Begin: begin, End: end, Limit: s.cfg.StepItems, MaxBytes: s.cfg.StepBytes, Snapshot: true},
		func(r engine.ItemRecord) (bool, error) { return true, fn(r.Item, r.Size) })
	if err != nil || !res.More {
		return nil, err
	}
	return res.ResumeBegin, nil
}
