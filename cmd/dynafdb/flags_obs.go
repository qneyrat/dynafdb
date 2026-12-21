package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/obs"
	"github.com/qneyrat/dynafdb/internal/obs/otlp"
	"github.com/qneyrat/dynafdb/internal/server"
)

// Observability flags (package obs): the admin listener (/metrics,
// /healthz, /readyz, /debug/pprof), the cell poller (FDB status, jobs,
// TTL and stream backlogs), OTLP traces and the log format.
var (
	adminListen   = flag.String("admin-listen", ":9100", "admin HTTP address: /metrics, /healthz, /readyz, /debug/pprof (empty disables; a bind failure is logged, not fatal)")
	otlpEndpoint  = flag.String("otlp-endpoint", "", "OTLP/HTTP collector base URL for traces, e.g. http://otel-collector:4318 (empty: tracing off)")
	otlpSample    = flag.Float64("otlp-sample-ratio", 1, "fraction of new traces recorded (requests with a sampled W3C traceparent are always recorded)")
	metricsTables = flag.Int("metrics-max-tables", obs.DefaultMaxTables, "tables with their own \"table\" label in metrics; the others are counted as \""+obs.Other+"\"")
	cellPoll      = flag.Duration("metrics-cell-every", 30*time.Second, "period of the cell poller: FDB status json, jobs, TTL and stream purge backlogs (0 disables)")
	logFormat     = flag.String("log-format", "text", "log format: text or json")
)

// newLogger builds the process logger (-log-level, -log-format).
func newLogger(w io.Writer, lvl slog.Level) (*slog.Logger, error) {
	opts := &slog.HandlerOptions{Level: lvl}
	switch *logFormat {
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	}
	return nil, fmt.Errorf("unknown -log-format %q (text or json)", *logFormat)
}

// observability is the obs wiring of one process.
type observability struct {
	*obs.Obs
	log    *slog.Logger
	ready  *obs.Readiness
	cell   *obs.CellPoller
	admin  *http.Server
	tracer *otlp.Tracer
}

// setupObs builds the registry, the tracer (with -otlp-endpoint) and the
// readiness check, and watches the DB and the catalog. Pass o.Metrics()
// and o.Interceptor() to server.Config, o.WatchRunner to the worker, then
// start it.
func setupObs(log *slog.Logger, db *fdbx.DB, cat *catalog.Catalog, queue *jobs.Queue, cell string) (*observability, error) {
	o := &observability{log: log}
	if *otlpEndpoint != "" {
		host, _ := os.Hostname()
		tr, err := otlp.New(otlp.Config{Endpoint: *otlpEndpoint, SampleRatio: *otlpSample, Logger: log,
			Resource: []otlp.Attr{otlp.String("service.instance.id", fmt.Sprintf("%s-%d", host, os.Getpid())),
				otlp.String("dynafdb.cell", cell)}})
		if err != nil {
			return nil, err
		}
		o.tracer = tr
	}
	o.Obs = obs.New(obs.Config{Logger: log, MaxTables: *metricsTables, Tracer: o.tracer})
	o.WatchDB(db)
	o.WatchCatalog(cat)
	o.ready = &obs.Readiness{DB: db.FDB, Catalog: cat}
	if *cellPoll > 0 {
		o.cell = o.WatchCell(obs.CellConfig{DB: db, Catalog: cat, Queue: queue, Every: *cellPoll})
	}
	return o, nil
}

// start watches the server's throttling limiter and runs the admin
// listener and the cell poller until ctx ends.
func (o *observability) start(ctx context.Context, srv *server.Server) {
	o.WatchThrottle(srv.Throttler())
	if o.cell != nil {
		go o.cell.Run(ctx)
	}
	if *adminListen == "" {
		return
	}
	ln, err := net.Listen("tcp", *adminListen)
	if err != nil {
		// Not fatal: the API keeps serving (several dev servers share a
		// container); the missing endpoint shows in the log and in the
		// probes that use it.
		o.log.Error("admin listener disabled", "addr", *adminListen, "err", err)
		return
	}
	o.admin = &http.Server{Handler: o.Handler(o.ready), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := o.admin.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			o.log.Error("admin listener", "err", err)
		}
	}()
	o.log.Info("admin listening", "addr", ln.Addr().String(), "tracing", o.tracer != nil)
}

// draining makes /readyz answer 503 while the API server drains.
func (o *observability) draining() { o.ready.SetDraining() }

// stop flushes the traces and closes the admin listener.
func (o *observability) stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := o.tracer.Close(ctx); err != nil {
		o.log.Warn("otlp: flush", "err", err)
	}
	if o.admin != nil {
		_ = o.admin.Shutdown(ctx)
	}
}
