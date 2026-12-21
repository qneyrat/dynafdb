package obs

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
)

// Readiness answers /readyz: FDB reachable and the catalog readable, and
// the process not draining. A check is one plain transaction (no fdbx
// loop: no 10 s retry budget, no statistics) bounded by Timeout; its
// result is reused for MinInterval so that probes do not pile up on a
// slow cluster.
type Readiness struct {
	// DB is the database the check reads (the catalog's in production;
	// a test points it at an unreachable cluster).
	DB fdb.Database
	// Catalog gives the key space read (its first table name).
	Catalog *catalog.Catalog
	// Timeout bounds one check (default 2 s); MinInterval is how long a
	// result is reused (default 1 s).
	Timeout     time.Duration
	MinInterval time.Duration

	draining atomic.Bool

	mu   sync.Mutex
	at   time.Time
	last error
}

// ErrDraining is the readiness error of a process shutting down.
var ErrDraining = errors.New("draining")

// SetDraining marks the process as shutting down: /readyz answers 503 so
// that load balancers stop sending requests while the HTTP server drains.
func (r *Readiness) SetDraining() { r.draining.Store(true) }

// Check returns nil when the process can serve.
func (r *Readiness) Check(ctx context.Context) error {
	if r.draining.Load() {
		return ErrDraining
	}
	minInterval := r.MinInterval
	if minInterval <= 0 {
		minInterval = time.Second
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.at.IsZero() && time.Since(r.at) < minInterval {
		return r.last
	}
	r.last = r.probe(ctx)
	r.at = time.Now()
	return r.last
}

func (r *Readiness) probe(ctx context.Context) error {
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	tr, err := r.DB.CreateTransaction()
	if err != nil {
		return err
	}
	if err := tr.Options().SetTimeout(timeout.Milliseconds()); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, tr.Cancel)
	defer stop()
	_, _, err = r.Catalog.ListNames(tr.Snapshot(), "", 1)
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
