package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/mrec"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
)

// Region group (global tables, package globaltables, P6; decisions D15,
// D18):
//
//	-peer-regions us-west-2=http://10.0.0.2:8000,...
//	                          the other regions of the group and the base
//	                          URL of their dynafdb listener (inter-region
//	                          API under /dynafdb-internal/v1/). Unset: no
//	                          region group, the default mode (D15),
//	                          exactly as before.
//	-region-secret-file F     secret shared by the group (HMAC-SHA256 of
//	                          the inter-region requests), at least 16
//	                          bytes; or $DYNAFDB_REGION_SECRET
//	-mrsc-cell name=clusterfile
//	                          the multi-region cell of the group (an FDB
//	                          multi-region cluster served by every region
//	                          of -mrsc-regions): STRONG tables live there
//	-mrsc-regions r1,r2[,r3]  the regions serving that cell (default: this
//	                          region and every peer)
//	-mrsc-witness r           the witness region (no deployment; the FDB
//	                          coordinator/satellite site)
//	-fdb-datacenter-id dc     datacenter ID of this process on the
//	                          multi-region cluster (DatabaseOptions
//	                          SetDatacenterId: reads go to this DC's
//	                          storage servers; docs/multi-region.md)
//
// Global tables need a single-cell deployment (no -cells).
var (
	peerRegions  = flag.String("peer-regions", "", "global tables: the other regions of the group, region=http://host:port,... (unset: no region group, default mode)")
	regionSecret = flag.String("region-secret-file", "", "global tables: file holding the secret shared by the region group (default $DYNAFDB_REGION_SECRET)")
	mrscCell     = flag.String("mrsc-cell", "", "global tables: multi-region cell name=clusterfile (STRONG tables)")
	mrscRegions  = flag.String("mrsc-regions", "", "global tables: regions serving the multi-region cell (default: this region and the peers)")
	mrscWitness  = flag.String("mrsc-witness", "", "global tables: witness region of the multi-region cell")
	fdbDC        = flag.String("fdb-datacenter-id", "", "datacenter ID of this process on the multi-region cluster (-mrsc-cell)")
)

func regionsEnabled() bool { return *peerRegions != "" }

// regions is the region group of the process (nil without -peer-regions).
type regions struct {
	log *slog.Logger
	svc *globaltables.Service
	mr  *mrscStack
	wg  sync.WaitGroup
	// rep is the MREC replicator (flags_mrec.go; nil with -mrec=false),
	// repDone waits for its supervisor.
	rep     *mrec.Replicator
	repDone func()
}

type mrscStack struct {
	name  string
	srv   *server.Server
	queue *jobs.Queue
	reg   *jobs.Registry
}

// setupRegions reads the region flags; nil (and no error) without
// -peer-regions.
func setupRegions(log *slog.Logger, region, account string) (*regions, error) {
	if !regionsEnabled() {
		if *mrscCell != "" || *mrscRegions != "" || *mrscWitness != "" {
			return nil, errors.New("-mrsc-* needs -peer-regions")
		}
		return nil, nil
	}
	if *cellsFlag != "" {
		return nil, errors.New("global tables (-peer-regions) need a single-cell deployment: -cells is not supported with them yet")
	}
	cfg := globaltables.Config{Region: region, Account: account, Peers: map[string]string{}, Logger: log}
	for _, part := range strings.Split(*peerRegions, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		r, u, ok := strings.Cut(part, "=")
		if !ok || r == "" || u == "" {
			return nil, fmt.Errorf("-peer-regions: want region=url, got %q", part)
		}
		cfg.Peers[strings.TrimSpace(r)] = strings.TrimSpace(u)
	}
	secret := os.Getenv("DYNAFDB_REGION_SECRET")
	if *regionSecret != "" {
		b, err := os.ReadFile(*regionSecret)
		if err != nil {
			return nil, err
		}
		secret = strings.TrimSpace(string(b))
	}
	cfg.Secret = []byte(secret)
	if *mrscCell != "" {
		name, _, _ := strings.Cut(*mrscCell, "=")
		m := &globaltables.MRSCConfig{Cell: name, Witness: *mrscWitness}
		if *mrscRegions != "" {
			for _, r := range strings.Split(*mrscRegions, ",") {
				if r = strings.TrimSpace(r); r != "" {
					m.Regions = append(m.Regions, r)
				}
			}
		} else {
			m.Regions = append(m.Regions, region)
			for r := range cfg.Peers {
				if r != *mrscWitness {
					m.Regions = append(m.Regions, r)
				}
			}
		}
		cfg.MRSC = m
	}
	rep := newReplicator(log) // flags_mrec.go
	if rep != nil {
		cfg.Replicator = rep
	}
	svc, err := globaltables.New(cfg)
	if err != nil {
		return nil, err
	}
	return &regions{log: log, svc: svc, rep: rep}, nil
}

// binding attaches the region's own cell (nil in the default mode).
func (g *regions) binding() *globaltables.Binding {
	if g == nil {
		return nil
	}
	return &globaltables.Binding{Service: g.svc, Role: globaltables.Regional}
}

type frontOpts struct {
	auth            string
	metrics         protocol.Metrics
	edge            protocol.Edge
	api, worker     bool
	workers         int
	ttlSweep        time.Duration
	region, account string
	endpoint        string
}

// handler builds the multi-region cell's stack (with -mrsc-cell) and the
// front, starts their goroutines, and returns the HTTP handler; srv itself
// in the default mode.
func (g *regions) handler(ctx context.Context, regional *server.Server, o frontOpts) (http.Handler, error) {
	if g == nil {
		return regional, nil
	}
	var strong globaltables.Dispatcher
	if *mrscCell != "" {
		mr, err := g.openMRSC(ctx, o)
		if err != nil {
			return nil, err
		}
		g.mr, strong = mr, mr.srv
	}
	store := regional.Catalog.Credentials()
	auth, err := server.NewAuthenticator(o.auth, store, o.region) // -auth sigv4: signatures scoped to -region only
	if err != nil {
		return nil, err
	}
	f := globaltables.NewFront(globaltables.FrontConfig{Service: g.svc, Regional: regional, Strong: strong,
		Targets: regional.Proto.Targets(), Auth: auth, Metrics: o.metrics, Edge: o.edge, Logger: g.log})
	g.wg.Add(1)
	go func() { defer g.wg.Done(); f.Run(ctx) }()
	if g.mr != nil && o.worker {
		r := &jobs.Runner{Queue: g.mr.queue, Registry: g.mr.reg, Concurrency: o.workers, Logger: g.log.With("cell", g.mr.name)}
		g.wg.Add(1)
		go func() {
			defer g.wg.Done()
			if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				g.log.Error("worker of the multi-region cell", "err", err)
			}
		}()
	}
	g.repDone = runReplicator(ctx, g.log, g.rep, o.metrics, o.worker) // flags_mrec.go
	g.log.Info("region group", "region", o.region, "peers", *peerRegions, "mrsc", *mrscCell, "datacenter", *fdbDC)
	return f, nil
}

// openMRSC opens the multi-region cell, with this process's datacenter ID
// set on the database handle before any transaction (fdb.OpenDatabase
// caches the handle per cluster file: one ID per process).
func (g *regions) openMRSC(ctx context.Context, o frontOpts) (*mrscStack, error) {
	name, file, _ := strings.Cut(*mrscCell, "=")
	if err := fdbx.SelectAPIVersion(); err != nil {
		return nil, err
	}
	var (
		fdbdb fdb.Database
		err   error
	)
	if file == "" {
		fdbdb, err = fdb.OpenDefault()
	} else {
		fdbdb, err = fdb.OpenDatabase(file)
	}
	if err != nil {
		return nil, fmt.Errorf("multi-region cell: %w", err)
	}
	if *fdbDC != "" {
		if err := fdbdb.Options().SetDatacenterId(*fdbDC); err != nil {
			return nil, fmt.Errorf("-fdb-datacenter-id: %w", err)
		}
	}
	db, err := fdbx.OpenRoot(ctx, fdbdb, []string{"dynafdb", name})
	if err != nil {
		return nil, err
	}
	if err := db.CheckFormat(ctx); err != nil {
		return nil, err
	}
	cat, err := catalog.New(ctx, db, catalog.Config{Region: o.region, Account: o.account, Endpoint: o.endpoint})
	if err != nil {
		return nil, err
	}
	queue, err := jobs.NewQueue(ctx, db)
	if err != nil {
		return nil, err
	}
	cat.Jobs = queue
	reg := jobs.NewRegistry()
	srv, err := server.New(server.Config{Auth: server.AuthNone, Logger: g.log, Jobs: reg, TTLSweepEvery: o.ttlSweep,
		Throttle: throttleConfig(ctx, o.api), Backup: backupConfig(), Export: exportConfig(), Streams: streamsConfig(),
		GlobalTables: &globaltables.Binding{Service: g.svc, Role: globaltables.Strong}}, cat, engine.New(cat))
	if err != nil {
		return nil, fmt.Errorf("multi-region cell: %w", err)
	}
	return &mrscStack{name: name, srv: srv, queue: queue, reg: reg}, nil
}

// wait waits for the goroutines (after ctx ended) and the throttling
// heartbeat of the multi-region cell.
func (g *regions) wait() {
	if g == nil {
		return
	}
	g.wg.Wait()
	if g.repDone != nil {
		g.repDone()
	}
	if g.mr != nil {
		if l := g.mr.srv.Throttler(); l != nil {
			l.Wait()
		}
	}
}

// applyDatacenter sets -fdb-datacenter-id on the region's own database
// handle too (nothing without the flag).
func applyDatacenter(db *fdbx.DB) error {
	if *fdbDC == "" {
		return nil
	}
	return db.FDB.Options().SetDatacenterId(*fdbDC)
}
