// Command dynafdb serves the DynamoDB API over FoundationDB.
//
//	dynafdb -listen :8000 -cluster-file /etc/foundationdb/fdb.cluster -cell default \
//	        -region us-east-1 -account 000000000000 -auth sigv4 -roles api,worker
//
// -auth sigv4 accepts only signatures scoped to -region (any other region:
// InvalidSignatureException "Credential should be scoped to a valid
// region.", as DynamoDB; the same with -cells and -peer-regions). It
// is the default; each access key does only what its rights allow
// (package authz, dynafdbctl keys create -allow). No IAM policy, resource
// policy or condition key is evaluated. The other modes accept anyone and
// need -insecure off loopback (flags_security.go).
//
// Roles: "api" serves HTTP (stateless, scale out by adding processes);
// "worker" runs background jobs (table drops, index backfills, TTL...).
// Both run in one process by default. SIGINT or SIGTERM stops it cleanly:
// the HTTP server drains for up to 10 s and the workers finish their
// current step.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/version"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "dynafdb:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		listen      = flag.String("listen", ":8000", "HTTP listen address (api role)")
		clusterFile = flag.String("cluster-file", "", "FoundationDB cluster file (default: FDB_CLUSTER_FILE or /etc/foundationdb/fdb.cluster)")
		cell        = flag.String("cell", fdbx.DefaultCell, "cell: root directory [\"dynafdb\", cell]")
		region      = flag.String("region", "us-east-1", "region in ARNs")
		account     = flag.String("account", "000000000000", "account ID in ARNs")
		endpoint    = flag.String("endpoint", "", "address returned by DescribeEndpoints (default dynamodb.<region>.amazonaws.com)")
		auth        = flag.String("auth", server.AuthSigV4, "authentication: sigv4 (keys and rights from dynafdbctl keys create, signatures scoped to -region), signed (a signature is required, any key accepted, as DynamoDB Local) or none")
		roles       = flag.String("roles", "api,worker", "comma-separated roles: api, worker")
		workers     = flag.Int("worker-concurrency", 4, "tasks run at once by the worker role")
		logLevel    = flag.String("log-level", "info", "debug, info, warn or error")
		ttlSweep    = flag.Duration("ttl-sweep-every", time.Minute, "period of the TTL sweep job (deletion of expired items)")
	)
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *showVersion {
		fmt.Println("dynafdb", version.String())
		return nil
	}

	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		return err
	}
	log, err := newLogger(os.Stderr, lvl) // flags_obs.go: -log-format
	if err != nil {
		return err
	}
	slog.SetDefault(log)
	if err := resolveHTTPFlags(); err != nil { // flags_http.go
		return err
	}
	if err := resolveS3Credentials(log); err != nil { // flags_export.go
		return err
	}
	if err := resolveBackupFlags(log); err != nil { // flags_backup.go
		return err
	}

	api, worker := false, false
	for _, r := range strings.Split(*roles, ",") {
		switch strings.TrimSpace(r) {
		case "api":
			api = true
		case "worker":
			worker = true
		case "":
		default:
			return fmt.Errorf("unknown role %q", r)
		}
	}
	if !api && !worker {
		return errors.New("no role")
	}

	sec, err := resolveSecurity(log, *auth, *listen, api) // flags_security.go
	if err != nil {
		return err
	}
	log.Info("dynafdb", "version", version.String())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	warnExperimental(ctx, log)

	if *cellsFlag != "" { // flags_placement.go: several cells behind one router
		return runCells(ctx, stop, log, cellsRun{listen: *listen, region: *region, account: *account, endpoint: *endpoint,
			auth: *auth, api: api, worker: worker, workers: *workers, ttlSweep: *ttlSweep, sec: sec})
	}

	db, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: *clusterFile, Cell: *cell})
	if err != nil {
		return err
	}
	if err := applyDatacenter(db); err != nil { // flags_regions.go
		return err
	}
	gts, err := setupRegions(log, *region, *account) // flags_regions.go: nil without -peer-regions
	if err != nil {
		return err
	}
	cat, err := catalog.New(ctx, db, catalog.Config{Region: *region, Account: *account, Endpoint: *endpoint, Keyring: sec.keyring})
	if err != nil {
		return err
	}
	queue, err := jobs.NewQueue(ctx, db)
	if err != nil {
		return err
	}
	cat.Jobs = queue
	eng := engine.New(cat)
	reg := jobs.NewRegistry()
	ob, err := setupObs(log, db, cat, queue, *cell) // flags_obs.go
	if err != nil {
		return err
	}
	srv, err := server.New(server.Config{Auth: *auth, SigningRegion: *region, Logger: log, Jobs: reg, TTLSweepEvery: *ttlSweep, Throttle: throttleConfig(ctx, api),
		Metrics: ob.Metrics(), Edge: sec.edge, Interceptors: []server.Interceptor{ob.Interceptor()}, Backup: backupConfig(), Export: exportConfig(), GlobalTables: gts.binding(), Streams: streamsConfig()}, cat, eng) // flags_backup.go, flags_export.go, flags_regions.go, flags_streams.go
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	errc := make(chan error, 2)
	if worker {
		r := &jobs.Runner{Queue: queue, Registry: reg, Concurrency: *workers, Logger: log}
		ob.WatchRunner(r)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errc <- fmt.Errorf("worker: %w", err)
			}
		}()
		log.Info("worker started", "concurrency", *workers)
	}
	handler, err := gts.handler(ctx, srv, frontOpts{auth: *auth, metrics: ob.Metrics(), edge: sec.edge, api: api, worker: worker, workers: *workers,
		ttlSweep: *ttlSweep, region: *region, account: *account, endpoint: *endpoint}) // flags_regions.go: srv without -peer-regions
	if err != nil {
		return err
	}
	var hs *http.Server
	if api {
		hs = apiServer(*listen, handler) // flags_http.go
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := serveAPI(hs); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("http: %w", err)
			}
		}()
		log.Info("dynafdb listening", "addr", *listen, "cell", *cell, "auth", *auth, "region", *region)
	}

	ob.start(ctx, srv)

	select {
	case <-ctx.Done():
	case err = <-errc:
		stop()
	}
	log.Info("shutting down")
	ob.draining()
	if hs != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = hs.Shutdown(sctx)
		cancel()
	}
	wg.Wait()
	gts.wait()
	if l := srv.Throttler(); l != nil {
		l.Wait() // heartbeat removed (flags_throttle.go)
	}
	ob.stop()
	return err
}
