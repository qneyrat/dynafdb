package placement

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/qneyrat/dynafdb/internal/authz"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Cell is one cell served by a Router: a complete server.Server (catalog,
// engine, jobs registry, throttling...) on the cell's own fdbx.DB.
type Cell struct {
	Name   string
	Server *server.Server
}

// Config configures a Router.
type Config struct {
	// Cells, in configuration order. The first is the default cell: it
	// answers the operations that name no table (DescribeLimits,
	// DescribeEndpoints...) and the requests on unbound names (which it
	// refuses with its usual errors).
	Cells []Cell
	// Directory is the global directory (OpenDirectory).
	Directory *Directory
	// Policy places new tables; default First.
	Policy Policy
	// Auth, Credentials and SigningRegion authenticate requests once, at
	// the router (server.NewAuthenticator); Credentials is the store of
	// AuthSigV4 (cmd/dynafdb: a catalog on the global root).
	Auth          string
	Credentials   sigv4.CredentialStore
	SigningRegion string
	Logger        *slog.Logger
	// Metrics observes every request once (the cells' own protocol layers
	// are not used).
	Metrics protocol.Metrics
	// Edge bounds and audits the requests received over HTTP.
	Edge protocol.Edge
	// CacheSize bounds the placement cache (default 100 000 names).
	CacheSize int
	// ReconcileGrace is the age after which the reconciler releases a
	// binding whose table does not exist (default 1 min).
	ReconcileGrace time.Duration
	// ReconcileEvery is the period of the reconciler job (default 1 min).
	ReconcileEvery time.Duration
	// TombstoneTTL is how long a cell keeps a released binding (default
	// 24 h, far longer than any request).
	TombstoneTTL time.Duration
	// NoAdopt skips the adoption, at New, of the tables a cell holds
	// without a binding (created by a single-cell process).
	NoAdopt bool
}

type cellRef struct {
	name   string
	srv    *server.Server
	binder *Binder
}

// Stats counts the router's decisions (metrics).
type Stats struct {
	// CacheHits and CacheMisses count placement lookups.
	CacheHits, CacheMisses atomic.Int64
	// Refreshes counts directory reads after a cell answered that a table
	// is not there; Reroutes the replays they caused (the directory had
	// moved).
	Refreshes, Reroutes atomic.Int64
	// Binds counts names bound by this process, Releases names released.
	Binds, Releases atomic.Int64
	// Splits counts batches split between cells; CrossCell the
	// transactions refused because their tables are in several cells.
	Splits, CrossCell atomic.Int64
}

// Router serves the DynamoDB API for several cells: it authenticates a
// request once, finds the cell of the tables it names (cache, then the
// directory) and runs it with that cell's Server.Dispatch, or splits it
// (batches) or merges the cells' answers (listings). See doc.go.
type Router struct {
	cfg    Config
	cells  []*cellRef
	byName map[string]*cellRef
	names  []string
	dir    *Directory
	cache  *cache
	proto  *protocol.Server
	log    *slog.Logger
	stats  Stats
}

// New builds a router: it installs the create guard in every cell,
// registers the cells in the directory, adopts the tables the cells hold
// without a binding (unless NoAdopt), and registers a handler for every
// operation the cells serve.
func New(ctx context.Context, cfg Config) (*Router, error) {
	if len(cfg.Cells) == 0 {
		return nil, errors.New("placement: no cell")
	}
	if cfg.Directory == nil {
		return nil, errors.New("placement: no directory")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Policy == nil {
		cfg.Policy = First{}
	}
	if cfg.ReconcileGrace <= 0 {
		cfg.ReconcileGrace = time.Minute
	}
	if cfg.ReconcileEvery <= 0 {
		cfg.ReconcileEvery = time.Minute
	}
	if cfg.TombstoneTTL <= 0 {
		cfg.TombstoneTTL = 24 * time.Hour
	}
	r := &Router{cfg: cfg, byName: map[string]*cellRef{}, dir: cfg.Directory, cache: newCache(cfg.CacheSize), log: cfg.Logger}
	for _, c := range cfg.Cells {
		if c.Name == "" || c.Server == nil {
			return nil, errors.New("placement: a cell needs a name and a server")
		}
		if r.byName[c.Name] != nil {
			return nil, fmt.Errorf("placement: cell %q listed twice", c.Name)
		}
		b, err := NewBinder(ctx, c.Name, c.Server.Catalog)
		if err != nil {
			return nil, err
		}
		c.Server.Catalog.SetCreateGuard(b.Guard())
		ref := &cellRef{name: c.Name, srv: c.Server, binder: b}
		r.cells = append(r.cells, ref)
		r.byName[c.Name] = ref
		r.names = append(r.names, c.Name)
	}
	if err := r.dir.RegisterCells(ctx, r.names); err != nil {
		return nil, err
	}
	if !cfg.NoAdopt {
		if err := r.adopt(ctx); err != nil {
			return nil, err
		}
	}
	auth, err := server.NewAuthenticator(cfg.Auth, cfg.Credentials, cfg.SigningRegion)
	if err != nil {
		return nil, err
	}
	r.proto = protocol.NewServer(protocol.Config{Logger: cfg.Logger, Metrics: cfg.Metrics, Edge: cfg.Edge, Auth: auth})
	for _, target := range r.cells[0].srv.Proto.Targets() {
		// Before the split between cells: a batch is refused whole.
		h := r.handlerFor(target)
		r.proto.Register(target, func(ctx context.Context, req *protocol.Request) (any, error) {
			if err := authz.Authorize(req); err != nil {
				return nil, err
			}
			return h(ctx, req)
		})
	}
	return r, nil
}

// ServeHTTP implements http.Handler.
func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) { r.proto.ServeHTTP(w, req) }

// Stats returns the live counters.
func (r *Router) Stats() *Stats { return &r.stats }

// Cells returns the names of the cells, in configuration order.
func (r *Router) Cells() []string { return append([]string(nil), r.names...) }

// Directory returns the directory.
func (r *Router) Directory() *Directory { return r.dir }

// Binder returns the binder of a cell (nil when unknown).
func (r *Router) Binder(cell string) *Binder {
	if c := r.byName[cell]; c != nil {
		return c.binder
	}
	return nil
}

// Server returns the server of a cell (nil when unknown).
func (r *Router) Server(cell string) *server.Server {
	if c := r.byName[cell]; c != nil {
		return c.srv
	}
	return nil
}

// Invalidate forgets the cached placement of name (the migration calls it
// after a move; correctness does not need it).
func (r *Router) Invalidate(name string) {
	r.cache.mu.Lock()
	delete(r.cache.m, name)
	r.cache.mu.Unlock()
}

func (r *Router) budget() time.Duration { return r.cells[0].srv.Catalog.DB().RetryBudget() }

// mapErr turns a spent FDB retry budget into 503 ServiceUnavailable, as
// server does for handlers; other errors are unchanged (protocol sends
// non-protocol errors as InternalServerError and logs them).
func (r *Router) mapErr(err error) error {
	var re *fdbx.RetryError
	if errors.As(err, &re) {
		return server.RetryExhausted()
	}
	return err
}

// locate returns the placement of name: cached, else read from the
// directory (and cached; nil for an unbound name).
func (r *Router) locate(ctx context.Context, name string) (*Entry, error) {
	if e, ok := r.cache.get(name); ok {
		r.stats.CacheHits.Add(1)
		return e, nil
	}
	r.stats.CacheMisses.Add(1)
	return r.refresh(ctx, name)
}

// refresh reads the placement of name from the directory and caches it.
func (r *Router) refresh(ctx context.Context, name string) (*Entry, error) {
	e, err := r.dir.Get(ctx, name)
	if err != nil {
		return nil, err
	}
	r.cache.put(name, e)
	return e, nil
}

// cellOf is the cell of an entry: the default cell for an unbound name.
func (r *Router) cellOf(e *Entry) (*cellRef, error) {
	if e == nil {
		return r.cells[0], nil
	}
	if c := r.byName[e.Cell]; c != nil {
		return c, nil
	}
	r.log.Error("placement: table placed in a cell this process does not serve", "table", e.Name, "cell", e.Cell, "cells", r.names)
	return nil, protocol.NewInternalServerError("")
}

// isTableNotFound reports a ResourceNotFoundException: the table is not
// (or no longer) in the cell the request went to.
func isTableNotFound(err error) bool { return protocol.IsError(err, "ResourceNotFoundException") }

// routeOne runs req in the cell of table name. When the cell answers
// ResourceNotFoundException, the placement is read again from the
// directory: a different cell or epoch means the cache was stale (the
// table moved, or was dropped and recreated elsewhere) and req is replayed
// there; nothing ran in the wrong cell (the table was not there). During a
// move (StateMoving) the target is tried too, then the router waits for
// the directory, within the request's retry budget (then 503). It returns
// the entry used last.
func (r *Router) routeOne(ctx context.Context, req *protocol.Request, name string) (any, error, *Entry) {
	e, err := r.locate(ctx, name)
	if err != nil {
		return nil, r.mapErr(err), nil
	}
	deadline := time.Now().Add(r.budget())
	wait := 5 * time.Millisecond
	var (
		out  any
		derr error
	)
	// hops counts reroutes only: waiting for a move (MOVING) lasts until
	// the deadline, however many polls it takes.
	for hops := 0; hops < 16; {
		c, err := r.cellOf(e)
		if err != nil {
			return nil, err, e
		}
		out, derr = c.srv.Dispatch(ctx, req)
		if !isTableNotFound(derr) {
			return out, derr, e
		}
		if e != nil && e.State == StateMoving && e.To != "" {
			if t := r.byName[e.To]; t != nil {
				o2, d2 := t.srv.Dispatch(ctx, req)
				if !isTableNotFound(d2) {
					return o2, d2, e
				}
			}
		}
		r.stats.Refreshes.Add(1)
		f, ferr := r.refresh(ctx, name)
		if ferr != nil {
			return out, derr, e
		}
		if same(e, f) {
			if f == nil || f.State != StateMoving {
				return out, derr, e // the table is really not there
			}
			if !sleepUntil(ctx, &wait, deadline) {
				return nil, server.RetryExhausted(), e
			}
		} else {
			r.stats.Reroutes.Add(1)
			hops++
		}
		e = f
	}
	return out, derr, e
}

// waitMoving reports whether one of names is being moved (directory entry
// MOVING; read again when fresh, else from the cache, just refreshed by
// the caller), after waiting *wait (backoff, bounded by deadline): the
// caller then tries again. False when none is moving or the deadline
// passed.
func (r *Router) waitMoving(ctx context.Context, names []string, fresh bool, wait *time.Duration, deadline time.Time) bool {
	moving := false
	for _, n := range names {
		get := r.locate
		if fresh {
			get = r.refresh
		}
		f, err := get(ctx, tableOf(n))
		if err == nil && f != nil && f.State == StateMoving {
			moving = true
		}
	}
	return moving && sleepUntil(ctx, wait, deadline)
}

// sleepUntil waits *wait (doubled up to 200 ms) unless that passes
// deadline or ctx ends; it reports false then.
func sleepUntil(ctx context.Context, wait *time.Duration, deadline time.Time) bool {
	if time.Now().Add(*wait).After(deadline) {
		return false
	}
	t := time.NewTimer(*wait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
	}
	*wait = min(*wait*2, 200*time.Millisecond)
	return true
}

// refs are the members of a request that name its table, read leniently
// (a member of the wrong type is skipped: the cell reports it).
type refs struct {
	TableName               *string
	ResourceArn             *string
	TableArn                *string
	StreamArn               *string
	BackupArn               *string
	ExportArn               *string
	ImportArn               *string
	ShardIterator           *string
	SourceTableName         *string
	SourceTableArn          *string
	TargetTableName         *string
	Statement               *string
	TableCreationParameters *struct{ TableName *string }
}

func readRefs(body []byte) refs {
	var r refs
	_ = json.Unmarshal(body, &r) // syntax was checked by protocol; type errors leave members nil
	return r
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// tableOf accepts a table name or a table (index, stream, backup, export,
// import) ARN and returns the table name.
func tableOf(s string) string {
	if strings.HasPrefix(s, "arn:") {
		return tableFromARN(s)
	}
	return s
}

// tableFromARN returns the table of arn:...:table/<name>[/...] ("" when
// the ARN names no table).
func tableFromARN(arn string) string {
	_, rest, ok := strings.Cut(arn, ":table/")
	if !ok {
		return ""
	}
	name, _, _ := strings.Cut(rest, "/")
	return name
}

// dispatchDefault runs req in the default cell.
func (r *Router) dispatchDefault(ctx context.Context, req *protocol.Request) (any, error) {
	return r.cells[0].srv.Dispatch(ctx, req)
}

// withBody returns a copy of req with another body (a part of a split
// batch, a listing sent to every cell).
func withBody(req *protocol.Request, body []byte) *protocol.Request {
	c := *req
	c.Body = body
	return &c
}
