package server

import (
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/export"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/sigv4"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// Auth modes.
const (
	AuthNone  = "none"
	AuthSigV4 = "sigv4"
)

// Config configures a Server.
type Config struct {
	// Auth is AuthNone (development: every request is accepted),
	// AuthSigned (a signature is required, any key accepted, auth_signed.go)
	// or AuthSigV4 (access keys from the catalog, dynafdbctl keys create).
	Auth string
	// SigningRegion, when set, is the only region accepted in signatures;
	// empty accepts any region (as DynamoDB Local does).
	SigningRegion string
	Logger        *slog.Logger
	Metrics       protocol.Metrics
	// Edge bounds and audits the requests received over HTTP.
	Edge protocol.Edge
	// Credentials overrides the credential store (tests); default the
	// catalog's.
	Credentials sigv4.CredentialStore
	// Jobs is the registry features add their background job handlers to
	// (run by the worker role); default a new, empty registry.
	Jobs *jobs.Registry
	// TTLSweepEvery is the period of the TTL sweep job (default one
	// minute, ttl.DefaultSweepEvery).
	TTLSweepEvery time.Duration
	// Streams configures DynamoDB Streams (shards per generation,
	// retention, iterator lifetime, automatic splits); zero values take
	// the streams package defaults.
	Streams streams.Config
	// Interceptors are added (Server.Intercept) before the features run.
	Interceptors []Interceptor
	// Throttle enables RCU/WCU throttling (throttle.go, package throttle);
	// nil disables it (the default: DynamoDB Local does not throttle).
	Throttle *throttle.Config
	// Backup configures backups and point-in-time recovery (backup.go,
	// package backup); zero values take the package defaults, but for
	// Backup.Logger, which defaults to Logger.
	Backup backup.Config
	// Export configures S3 exports and imports (export.go, package
	// export); zero values take the package defaults.
	Export export.Config
	// GlobalTables attaches this server's cell to a region group
	// (globaltables.go, package globaltables); nil is the default mode,
	// where the global tables surface answers as DynamoDB Local.
	GlobalTables *globaltables.Binding
}

// Server wires the DynamoDB API to the engine. It is an http.Handler.
type Server struct {
	Catalog *catalog.Catalog
	Engine  *engine.Engine
	Proto   *protocol.Server
	Config  Config
	// Jobs receives the job handlers of the features (Config.Jobs).
	Jobs *jobs.Registry

	registered map[string]bool
	backup     *backup.Service // backup.go
	export     *export.Service // export.go

	icMu         sync.Mutex
	interceptors atomic.Pointer[[]Interceptor]
}

// Feature is one part of the API wired into a Server: it registers its
// handlers (Server.Handle) and, if it needs them, its mutation hooks
// (Server.Engine.AddHook) and catalog hooks.
type Feature struct {
	Name string
	// Order fixes the setup order, which is also the order of the mutation
	// hooks: see the Order* constants.
	Order int
	Setup func(s *Server) error
}

// Setup orders of the features. Hooks run in this order in every write.
const (
	OrderControl  = 10 // control plane (control.go)
	OrderItems    = 20 // PutItem, GetItem, UpdateItem, DeleteItem (items.go)
	OrderQuery    = 30 // Query, Scan (query.go)
	OrderBatch    = 40 // BatchGetItem, BatchWriteItem (batch.go)
	OrderTransact = 50 // TransactWriteItems, TransactGetItems (transact.go)
	OrderIndexes  = 60 // LSI/GSI maintenance hook, GSI backfill (indexes.go)
	OrderTTL      = 70 // UpdateTimeToLive, DescribeTimeToLive, TTL index hook (ttl.go)
	OrderStreams  = 80 // DynamoDB Streams API and stream records hook (streams.go)
)

var (
	featuresMu sync.Mutex
	features   []Feature
)

// RegisterFeature adds a feature to every Server built afterwards. Files of
// this package call it from init (one file per feature: query.go,
// batch.go, transact.go, streams.go, ttl.go, ...).
func RegisterFeature(f Feature) {
	featuresMu.Lock()
	defer featuresMu.Unlock()
	for _, g := range features {
		if g.Name == f.Name {
			panic("server: feature " + f.Name + " registered twice")
		}
	}
	features = append(features, f)
}

// New builds a Server: it runs the registered features in Order, then
// answers every remaining operation of the API model as unimplemented
// (unimplemented.go).
func New(cfg Config, cat *catalog.Catalog, eng *engine.Engine) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	pc := protocol.Config{Logger: cfg.Logger, Metrics: cfg.Metrics, Edge: cfg.Edge}
	switch cfg.Auth {
	case "", AuthNone:
	case AuthSigned:
		pc.Auth = signedAnyKey{}
	case AuthSigV4:
		store := cfg.Credentials
		if store == nil {
			store = cat.Credentials()
		}
		pc.Auth = &sigv4.Verifier{Store: store, Region: cfg.SigningRegion}
	default:
		return nil, fmt.Errorf("server: unknown auth mode %q", cfg.Auth)
	}
	if cfg.Jobs == nil {
		cfg.Jobs = jobs.NewRegistry()
	}
	s := &Server{Catalog: cat, Engine: eng, Proto: protocol.NewServer(pc), Config: cfg, Jobs: cfg.Jobs, registered: map[string]bool{}}
	s.Intercept(authorize)
	for _, ic := range cfg.Interceptors {
		s.Intercept(ic)
	}
	featuresMu.Lock()
	fs := append([]Feature(nil), features...)
	featuresMu.Unlock()
	sort.SliceStable(fs, func(i, j int) bool { return fs[i].Order < fs[j].Order })
	for _, f := range fs {
		if err := f.Setup(s); err != nil {
			return nil, fmt.Errorf("server: feature %s: %w", f.Name, err)
		}
	}
	s.registerUnimplemented()
	return s, nil
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.Proto.ServeHTTP(w, r) }

// Handle registers the handler of a DynamoDB operation ("PutItem").
func (s *Server) Handle(op string, h protocol.Handler) {
	s.handle(protocol.TargetPrefixDynamoDB+op, h)
}

// HandleStreams registers the handler of a DynamoDB Streams operation
// ("GetRecords").
func (s *Server) HandleStreams(op string, h protocol.Handler) {
	s.handle(protocol.TargetPrefixStreams+op, h)
}

func (s *Server) handle(target string, h protocol.Handler) {
	s.Proto.Register(target, s.intercepted(h)) // panics on a duplicate
	s.registered[target] = true
}

// Implemented reports whether an operation target has a real handler.
func (s *Server) Implemented(target string) bool { return s.registered[target] }
