package fdbx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
)

// APIVersion is the FoundationDB API version dynafdb selects (FDB 7.4).
const APIVersion = 740

// Limits of a FoundationDB transaction that dynafdb relies on.
const (
	// TxTimeoutMillis is the timeout set on every transaction (the 5 s MVCC
	// window: a transaction older than that cannot commit anyway).
	TxTimeoutMillis = 5000
	// TxSizeLimit is the hard size limit of a transaction (10 MB in FDB).
	TxSizeLimit = 10_000_000
	// MaxValueSize is the largest FDB value.
	MaxValueSize = 100_000
	// MaxKeySize is the largest FDB key.
	MaxKeySize = 10_000
)

// DefaultCell is the cell name used when Config.Cell is empty.
const DefaultCell = "default"

// Config opens a database.
type Config struct {
	// ClusterFile is the path of the fdb.cluster file; empty uses the
	// default one (FDB_CLUSTER_FILE or /etc/foundationdb/fdb.cluster).
	ClusterFile string
	// Cell names the root directory ["dynafdb", Cell]; default DefaultCell.
	Cell string
	// RootPath, when set, replaces ["dynafdb", Cell] (tests use a unique
	// path per test, see OpenTest).
	RootPath []string
}

var (
	apiOnce sync.Once
	apiErr  error
)

// SelectAPIVersion selects APIVersion once per process. It is safe to call
// many times and from several goroutines.
func SelectAPIVersion() error {
	apiOnce.Do(func() {
		if fdb.IsAPIVersionSelected() {
			if v, err := fdb.GetAPIVersion(); err == nil && v != APIVersion {
				apiErr = fmt.Errorf("fdbx: API version %d already selected, want %d", v, APIVersion)
			}
			return
		}
		apiErr = fdb.APIVersion(APIVersion)
	})
	return apiErr
}

// DB is an open database with dynafdb's root directory. It is safe for
// concurrent use. Copying a DB is not allowed (it holds the fault hooks).
type DB struct {
	FDB  fdb.Database
	Root directory.DirectorySubspace
	Path []string

	faults      atomic.Pointer[Faults]
	observer    atomic.Pointer[Observer]
	retryBudget atomic.Int64 // nanoseconds; 0: DefaultRetryBudget
	stats       Stats
}

// Open selects the API version, opens the cluster and creates (or opens)
// the root directory of the cell. It refuses a cell whose data has another
// Format.
func Open(ctx context.Context, cfg Config) (*DB, error) {
	if err := SelectAPIVersion(); err != nil {
		return nil, err
	}
	var (
		db  fdb.Database
		err error
	)
	if cfg.ClusterFile == "" {
		db, err = fdb.OpenDefault()
	} else {
		db, err = fdb.OpenDatabase(cfg.ClusterFile)
	}
	if err != nil {
		return nil, fmt.Errorf("fdbx: open database: %w", err)
	}
	path := cfg.RootPath
	if len(path) == 0 {
		cell := cfg.Cell
		if cell == "" {
			cell = DefaultCell
		}
		path = []string{"dynafdb", cell}
	}
	d, err := OpenRoot(ctx, db, path)
	if err != nil {
		return nil, err
	}
	if err := d.CheckFormat(ctx); err != nil {
		return nil, err
	}
	return d, nil
}

// OpenRoot creates or opens the directory at path in db and returns a DB
// rooted there.
func OpenRoot(ctx context.Context, db fdb.Database, path []string) (*DB, error) {
	d := &DB{FDB: db, Path: append([]string(nil), path...)}
	root, err := Run(ctx, d, func(tr fdb.Transaction) (directory.DirectorySubspace, error) {
		return directory.CreateOrOpen(tr, path, nil)
	})
	if err != nil {
		return nil, fmt.Errorf("fdbx: root directory %v: %w", path, err)
	}
	d.Root = root
	return d, nil
}

// Dir creates or opens a subdirectory of the root (e.g. "catalog", "jobs").
func (d *DB) Dir(ctx context.Context, name ...string) (directory.DirectorySubspace, error) {
	return Run(ctx, d, func(tr fdb.Transaction) (directory.DirectorySubspace, error) {
		return d.Root.CreateOrOpen(tr, name, nil)
	})
}

// RemoveRoot deletes the root directory and everything under it. Tests use
// it to clean up their private space.
func (d *DB) RemoveRoot(ctx context.Context) error {
	_, err := Run(ctx, d, func(tr fdb.Transaction) (bool, error) {
		return directory.Root().Remove(tr, d.Path)
	})
	return err
}

// SetFaults installs fault injection (tests only); nil removes it.
func (d *DB) SetFaults(f *Faults) { d.faults.Store(f) }

// SetObserver installs the observer of the transaction loops (metrics,
// traces); nil removes it. Safe to call at any time.
func (d *DB) SetObserver(o Observer) {
	if o == nil {
		d.observer.Store(nil)
		return
	}
	d.observer.Store(&o)
}

// Stats returns the live counters of the transaction loops.
func (d *DB) Stats() *Stats { return &d.stats }

// SetRetryBudget sets how long a transaction loop of this DB keeps
// retrying (across fresh transactions) when the context carries no
// WithRetryDeadline; 0 restores DefaultRetryBudget.
func (d *DB) SetRetryBudget(b time.Duration) { d.retryBudget.Store(int64(b)) }

// RetryBudget returns the retry budget of a loop (SetRetryBudget, else
// DefaultRetryBudget).
func (d *DB) RetryBudget() time.Duration {
	if b := d.retryBudget.Load(); b > 0 {
		return time.Duration(b)
	}
	return DefaultRetryBudget
}
