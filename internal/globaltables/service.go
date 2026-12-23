package globaltables

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Role tells which cell of a region a Server serves.
type Role int

const (
	// Regional is the region's own cell (regional tables, MREC and 2017
	// replicas).
	Regional Role = iota
	// Strong is the multi-region cell shared by the group (STRONG tables,
	// and tables of that cell owned by one region).
	Strong
)

func (r Role) String() string {
	if r == Strong {
		return "strong"
	}
	return "regional"
}

// Service is the global tables control plane of one region. One Service
// serves the region's cell (Attach Regional) and, when the group has one,
// the multi-region cell (Attach Strong). See doc.go.
type Service struct {
	cfg    Config
	peers  *peerClient
	nonces nonceStore // anti-replay record of the inter-region API (nonce.go)

	mu       sync.Mutex
	cells    map[Role]*cell
	onStrong []func(name string) // the front's refresh (front.go)
}

type cell struct {
	role Role
	cat  *catalog.Catalog
}

// New returns the Service of an enabled region group (Config.Enabled).
func New(cfg Config) (*Service, error) {
	if !cfg.Enabled() {
		return nil, errors.New("globaltables: no peer region")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.defaults()
	s := &Service{cfg: cfg, cells: map[Role]*cell{}}
	s.peers = &peerClient{cfg: &s.cfg}
	if !cfg.Replicator.Replicating() {
		cfg.Logger.Warn("globaltables: MREC replicator " + cfg.Replicator.Name() + ": items of EVENTUAL global tables are NOT replicated")
	}
	return s, nil
}

// Config returns the configuration (defaults applied).
func (s *Service) Config() Config { return s.cfg }

// Attachment is what a Server of a cell registers (internal/server,
// feature "globaltables").
type Attachment struct {
	// Handlers of the eight global tables operations, by operation name.
	Handlers map[string]protocol.Handler
	// Admit refuses, before the handler runs, the operations a STRONG
	// table does not support (transactions, TTL) and multi-account global
	// tables (CreateTable GlobalTableSourceArn). tables are the request's
	// tables as the interceptor reads them (server.Call.Tables).
	Admit func(ctx context.Context, op string, tables []string, body []byte) error
}

// Attach wires the Service into the cell served by cat (its catalog hooks
// and the job handlers of reg) and returns the handlers to register. The
// catalog must have its Jobs queue set.
func (s *Service) Attach(role Role, cat *catalog.Catalog, reg *jobs.Registry) (*Attachment, error) {
	if cat.Jobs == nil {
		return nil, errors.New("globaltables: the catalog has no jobs queue")
	}
	s.mu.Lock()
	if s.cells[role] != nil {
		s.mu.Unlock()
		return nil, errors.New("globaltables: cell " + role.String() + " attached twice")
	}
	c := &cell{role: role, cat: cat}
	s.cells[role] = c
	s.mu.Unlock()

	if role == Strong {
		// Every table created in the multi-region cell otherwise than by a
		// conversion (a restore of a STRONG table's backup, an import)
		// belongs to the region that created it. The create guard is the
		// placement router's slot, and that router never serves this
		// catalog (global tables refuse -cells).
		cat.SetCreateGuard(func(tr fdb.Transaction, t *catalog.Table) error {
			if Get(t) == nil {
				return Put(t, &State{Group: protocol.NewUUID(), Owner: s.cfg.Region})
			}
			return nil
		})
	}
	cat.SetUpdateHook(s.updateHook(c))
	cat.SetDeleteHook(s.deleteHook(c))
	cat.AddDescribeHook(s.describe)
	reg.Register(KindReplica, s.replicaJob(c))
	reg.Register(KindConvert, s.convertJob(c))

	h := map[string]protocol.Handler{
		"CreateGlobalTable": protocol.Typed(func(ctx context.Context, in *api.CreateGlobalTableInput) (*api.CreateGlobalTableOutput, error) {
			return s.createGlobalTable(ctx, c, in)
		}),
		"UpdateGlobalTable": protocol.Typed(func(ctx context.Context, in *api.UpdateGlobalTableInput) (*api.UpdateGlobalTableOutput, error) {
			return s.updateGlobalTable(ctx, c, in)
		}),
		"DescribeGlobalTable": protocol.Typed(func(ctx context.Context, in *api.DescribeGlobalTableInput) (*api.DescribeGlobalTableOutput, error) {
			return s.describeGlobalTable(ctx, c, in)
		}),
		"ListGlobalTables": protocol.Typed(func(ctx context.Context, in *api.ListGlobalTablesInput) (*api.ListGlobalTablesOutput, error) {
			return s.listGlobalTables(ctx, c, in)
		}),
		"DescribeGlobalTableSettings": protocol.Typed(func(ctx context.Context, in *api.DescribeGlobalTableSettingsInput) (*api.DescribeGlobalTableSettingsOutput, error) {
			return s.describeGlobalTableSettings(ctx, c, in)
		}),
		"UpdateGlobalTableSettings": protocol.Typed(func(ctx context.Context, in *api.UpdateGlobalTableSettingsInput) (*api.UpdateGlobalTableSettingsOutput, error) {
			return s.updateGlobalTableSettings(ctx, c, in)
		}),
		"DescribeTableReplicaAutoScaling": protocol.Typed(func(ctx context.Context, in *api.DescribeTableReplicaAutoScalingInput) (*api.DescribeTableReplicaAutoScalingOutput, error) {
			return s.describeAutoScaling(ctx, c, in)
		}),
		"UpdateTableReplicaAutoScaling": protocol.Typed(func(ctx context.Context, in *api.UpdateTableReplicaAutoScalingInput) (*api.UpdateTableReplicaAutoScalingOutput, error) {
			return s.updateAutoScaling(ctx, c, in)
		}),
	}
	return &Attachment{Handlers: h, Admit: func(ctx context.Context, op string, tables []string, body []byte) error {
		return s.admit(ctx, c, op, tables, body)
	}}, nil
}

// OperationNames lists the eight operations of the global tables API
// (internal/server registers them in every mode).
func OperationNames() []string {
	return []string{"CreateGlobalTable", "UpdateGlobalTable", "DescribeGlobalTable", "ListGlobalTables",
		"DescribeGlobalTableSettings", "UpdateGlobalTableSettings", "DescribeTableReplicaAutoScaling", "UpdateTableReplicaAutoScaling"}
}

func (s *Service) cell(r Role) *cell {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cells[r]
}

// OnStrongChange registers fn, called after this region changed the
// visibility of a table of the multi-region cell (conversion, shrink).
func (s *Service) OnStrongChange(fn func(name string)) {
	s.mu.Lock()
	s.onStrong = append(s.onStrong, fn)
	s.mu.Unlock()
}

func (s *Service) strongChanged(ctx context.Context, name string) {
	s.mu.Lock()
	fns := append([]func(string){}, s.onStrong...)
	s.mu.Unlock()
	for _, fn := range fns {
		fn(name)
	}
	if s.cfg.MRSC == nil {
		return
	}
	// Best effort, in the background: the peers also poll.
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		for _, r := range s.cfg.MRSC.Regions {
			if r != s.cfg.Region {
				_ = s.peers.call(ctx, r, opRefresh, refreshRequest{Table: name}, nil)
			}
		}
	}()
}

// lookup reads the descriptor of name in any status (nil when absent) and
// its counters.
func lookup(ctx context.Context, cat *catalog.Catalog, name string) (*catalog.Table, int64, int64, error) {
	type res struct {
		t           *catalog.Table
		items, size int64
	}
	r, err := fdbx.Read(ctx, cat.DB(), func(tr fdb.ReadTransaction) (res, error) {
		t, err := cat.Lookup(tr, name)
		if err != nil || t == nil {
			return res{}, err
		}
		items, size, err := cat.Stats(tr, t)
		return res{t, items, size}, err
	})
	return r.t, r.items, r.size, err
}

// Binding attaches a Server's cell to a region group (server.Config
// GlobalTables). A nil Binding is the default mode.
type Binding struct {
	Service *Service
	Role    Role
}
