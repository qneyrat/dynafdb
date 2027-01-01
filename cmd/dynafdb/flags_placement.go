package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/obs"
	"github.com/qneyrat/dynafdb/internal/obs/otlp"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/server"
)

// Several cells in one process (package placement, P6):
//
//	-cells a=/etc/fdb/a.cluster,b=/etc/fdb/b.cluster
//	                          serve these cells (name=cluster file; a bare
//	                          name or an empty file: the default cluster);
//	                          replaces -cell and -cluster-file. Unset: one
//	                          cell, exactly as before (no router at all).
//	-placement-cluster-file   cluster of the global directory (default:
//	                          the first cell's)
//	-placement-root placement root ["dynafdb", root] of the directory and
//	                          of the access keys (-auth sigv4:
//	                          dynafdbctl -cell <root> keys create)
//	-placement-policy least-loaded   first, round-robin or least-loaded
//	-placement-colocate account      account (an account's tables share
//	                          one cell, decision D16) or none
//
// Each cell gets its own complete stack (catalog, engine, jobs queue and
// registry, throttling, metrics labeled cell=<name>); the worker role runs
// one runner per cell. The router authenticates and records request
// metrics once (cell="" on those series).
var (
	cellsFlag         = flag.String("cells", "", "serve several cells behind one router: name=clusterfile,... (bare name: default cluster file); replaces -cell and -cluster-file")
	placementCluster  = flag.String("placement-cluster-file", "", "with -cells: cluster file of the global placement directory (default: the first cell's)")
	placementRoot     = flag.String("placement-root", "placement", "with -cells: root directory [\"dynafdb\", root] of the placement directory and of the access keys")
	placementPolicy   = flag.String("placement-policy", placement.PolicyLeastLoaded, "with -cells: cell of a new table: first, round-robin or least-loaded")
	placementColocate = flag.String("placement-colocate", placement.ColocateAccount, "with -cells: account (every table of an account in the account's home cell) or none")
)

// cellsRun carries the values of main's own flags.
type cellsRun struct {
	listen, region, account, endpoint, auth string
	api, worker                             bool
	workers                                 int
	ttlSweep                                time.Duration
	sec                                     securityConfig
}

type cellSpec struct{ name, clusterFile string }

func parseCells(s string) ([]cellSpec, error) {
	var out []cellSpec
	seen := map[string]bool{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, file, _ := strings.Cut(part, "=")
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return nil, fmt.Errorf("-cells: bad or repeated cell name in %q", part)
		}
		seen[name] = true
		out = append(out, cellSpec{name: name, clusterFile: strings.TrimSpace(file)})
	}
	if len(out) == 0 {
		return nil, errors.New("-cells: no cell")
	}
	return out, nil
}

// placementClusterFile returns the cluster file of the placement directory
// (-placement-cluster-file, else the first cell's) and refuses a cell whose
// root would be the directory's: same name on the same cluster.
func placementClusterFile(specs []cellSpec, root, flagFile string) (string, error) {
	gfile := flagFile
	if gfile == "" {
		gfile = specs[0].clusterFile
	}
	for _, s := range specs {
		if s.name == root && s.clusterFile == gfile {
			return "", fmt.Errorf("cell %q has the name of -placement-root", s.name)
		}
	}
	return gfile, nil
}

// runCells is run() for several cells.
func runCells(ctx context.Context, stop func(), log *slog.Logger, o cellsRun) error {
	explicit := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if explicit["cell"] || explicit["cluster-file"] {
		return errors.New("-cells replaces -cell and -cluster-file")
	}
	specs, err := parseCells(*cellsFlag)
	if err != nil {
		return err
	}
	gfile, err := placementClusterFile(specs, *placementRoot, *placementCluster)
	if err != nil {
		return err
	}
	policy, err := placement.NewPolicy(*placementPolicy, *placementColocate)
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), collectors.NewBuildInfoCollector(), obs.BuildInfo())
	var tracer *otlp.Tracer
	if *otlpEndpoint != "" {
		host, _ := os.Hostname()
		names := make([]string, len(specs))
		for i, s := range specs {
			names[i] = s.name
		}
		tracer, err = otlp.New(otlp.Config{Endpoint: *otlpEndpoint, SampleRatio: *otlpSample, Logger: log,
			Resource: []otlp.Attr{otlp.String("service.instance.id", fmt.Sprintf("%s-%d", host, os.Getpid())),
				otlp.String("dynafdb.cell", strings.Join(names, ","))}})
		if err != nil {
			return err
		}
	}

	type cellStack struct {
		name  string
		srv   *server.Server
		queue *jobs.Queue
		reg   *jobs.Registry
		ob    *obs.Obs
		poll  *obs.CellPoller
	}
	var stacks []*cellStack
	for _, s := range specs {
		db, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: s.clusterFile, Cell: s.name})
		if err != nil {
			return fmt.Errorf("cell %s: %w", s.name, err)
		}
		cat, err := catalog.New(ctx, db, catalog.Config{Region: o.region, Account: o.account, Endpoint: o.endpoint})
		if err != nil {
			return err
		}
		queue, err := jobs.NewQueue(ctx, db)
		if err != nil {
			return err
		}
		cat.Jobs = queue
		eng := engine.New(cat)
		jreg := jobs.NewRegistry()
		ob := obs.New(obs.Config{Logger: log, Pprof: *adminPprof, MaxTables: *metricsTables, Tracer: tracer, Registry: reg, ConstLabels: prometheus.Labels{"cell": s.name}})
		ob.WatchDB(db)
		ob.WatchCatalog(cat)
		st := &cellStack{name: s.name, queue: queue, reg: jreg, ob: ob}
		if *cellPoll > 0 {
			st.poll = ob.WatchCell(obs.CellConfig{DB: db, Catalog: cat, Queue: queue, Every: *cellPoll})
		}
		// The router authenticates; the cell servers are only dispatched to.
		srv, err := server.New(server.Config{Auth: server.AuthNone, Logger: log, Jobs: jreg, TTLSweepEvery: o.ttlSweep, Throttle: throttleConfig(ctx, o.api),
			Interceptors: []server.Interceptor{ob.Interceptor()}, Backup: backupConfig(), Export: exportConfig(), Streams: streamsConfig()}, cat, eng)
		if err != nil {
			return fmt.Errorf("cell %s: %w", s.name, err)
		}
		ob.WatchThrottle(srv.Throttler())
		st.srv = srv
		stacks = append(stacks, st)
	}

	gdb, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: gfile, Cell: *placementRoot})
	if err != nil {
		return fmt.Errorf("placement directory: %w", err)
	}
	dir, err := placement.OpenDirectory(ctx, gdb)
	if err != nil {
		return err
	}
	keys, err := catalog.New(ctx, gdb, catalog.Config{Region: o.region, Account: o.account, Endpoint: o.endpoint, Keyring: o.sec.keyring})
	if err != nil {
		return err
	}
	front := obs.New(obs.Config{Logger: log, Pprof: *adminPprof, MaxTables: *metricsTables, Tracer: tracer, Registry: reg, ConstLabels: prometheus.Labels{"cell": ""}})
	front.WatchDB(gdb)
	cells := make([]placement.Cell, len(stacks))
	for i, st := range stacks {
		cells[i] = placement.Cell{Name: st.name, Server: st.srv}
	}
	router, err := placement.New(ctx, placement.Config{Cells: cells, Directory: dir, Policy: policy, Auth: o.auth,
		SigningRegion: o.region, Credentials: keys.Credentials(), Logger: log, Metrics: front.Metrics(), Edge: o.sec.edge})
	if err != nil {
		return err
	}
	router.Register(stacks[0].reg) // reconciler, once for the whole router
	mcells := make([]migrate.Cell, len(stacks))
	for i, st := range stacks {
		mcells[i] = migrate.Cell{Name: st.name, Server: st.srv, Queue: st.queue, Registry: st.reg}
	}
	mover, err := setupMigrate(ctx, log, router, mcells) // flags_migrate.go: table moves
	if err != nil {
		return err
	}
	registerPlacementMetrics(reg, router)

	var wg sync.WaitGroup
	errc := make(chan error, len(stacks)+1)
	if o.worker {
		for _, st := range stacks {
			r := &jobs.Runner{Queue: st.queue, Registry: st.reg, Concurrency: o.workers, Logger: log.With("cell", st.name)}
			st.ob.WatchRunner(r)
			wg.Add(1)
			go func(name string) {
				defer wg.Done()
				if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
					errc <- fmt.Errorf("worker %s: %w", name, err)
				}
			}(st.name)
		}
		wg.Add(1)
		go func() { defer wg.Done(); _ = mover.Run(ctx) }() // supervises the table moves
		log.Info("workers started", "cells", len(stacks), "concurrency", o.workers)
	}
	var hs *http.Server
	if o.api {
		hs = apiServer(o.listen, router) // flags_http.go
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := serveAPI(hs); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("http: %w", err)
			}
		}()
		log.Info("dynafdb listening", "addr", o.listen, "cells", *cellsFlag, "policy", policy.String(), "auth", o.auth, "region", o.region)
	}
	for _, st := range stacks {
		if st.poll != nil {
			go st.poll.Run(ctx)
		}
	}
	ready := &obs.Readiness{DB: gdb.FDB, Catalog: keys}
	var admin *http.Server
	if *adminListen != "" {
		if ln, err := net.Listen("tcp", *adminListen); err != nil {
			log.Error("admin listener disabled", "addr", *adminListen, "err", err)
		} else {
			admin = adminServer(front.Handler(ready))
			go func() {
				if err := admin.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Error("admin listener", "err", err)
				}
			}()
			log.Info("admin listening", "addr", ln.Addr().String(), "tracing", tracer != nil)
		}
	}

	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	log.Info("shutting down")
	ready.SetDraining()
	if hs != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = hs.Shutdown(sctx)
		cancel()
	}
	stop() // a failed worker or listener stops the others too
	wg.Wait()
	for _, st := range stacks {
		if l := st.srv.Throttler(); l != nil {
			l.Wait()
		}
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tracer.Close(sctx); err != nil {
		log.Warn("otlp: flush", "err", err)
	}
	if admin != nil {
		_ = admin.Shutdown(sctx)
	}
	return err
}

// registerPlacementMetrics exports the router's counters.
func registerPlacementMetrics(reg *prometheus.Registry, r *placement.Router) {
	s := r.Stats()
	c := func(name, help string, v func() int64, labels prometheus.Labels) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Namespace: obs.Namespace, Name: name, Help: help, ConstLabels: labels},
			func() float64 { return float64(v()) })
	}
	reg.MustRegister(
		c("placement_cache_lookups_total", "Placement lookups of the router, by result (hit: cached, miss: read from the directory).", s.CacheHits.Load, prometheus.Labels{"result": "hit"}),
		c("placement_cache_lookups_total", "Placement lookups of the router, by result (hit: cached, miss: read from the directory).", s.CacheMisses.Load, prometheus.Labels{"result": "miss"}),
		c("placement_refreshes_total", "Directory reads after a cell answered that a table is not there.", s.Refreshes.Load, nil),
		c("placement_reroutes_total", "Requests replayed in another cell after a refresh (stale cache: moved or recreated table).", s.Reroutes.Load, nil),
		c("placement_binds_total", "Table names bound by this process.", s.Binds.Load, nil),
		c("placement_releases_total", "Table names released by this process.", s.Releases.Load, nil),
		c("placement_batch_splits_total", "Batches split between cells.", s.Splits.Load, nil),
		c("placement_cross_cell_transactions_total", "Transactions refused because their tables are in several cells.", s.CrossCell.Load, nil),
	)
}
