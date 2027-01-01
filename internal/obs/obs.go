package obs

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/obs/otlp"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/throttle"
	"github.com/qneyrat/dynafdb/internal/version"
)

// Namespace prefixes every dynafdb series.
const Namespace = "dynafdb"

// Other is the table (or job kind) label of everything beyond the label
// limit. It cannot be a DynamoDB table name ([a-zA-Z0-9_.-]{3,255}), so it
// never merges with a real table.
const Other = "~other"

// DefaultMaxTables is the default number of tables with their own label.
const DefaultMaxTables = 100

// Config configures an Obs.
type Config struct {
	Logger *slog.Logger
	// Pprof makes Handler serve /debug/pprof/: profiles of the heap may
	// show items, and a CPU profile costs time.
	Pprof bool
	// MaxTables bounds the tables that get their own "table" label
	// (default DefaultMaxTables); the others are counted under Other.
	MaxTables int
	// Tracer, when set, records a span per request and per FDB
	// transaction loop; nil disables tracing (no span, no cost).
	Tracer *otlp.Tracer
	// Now is the clock of the cell poller; default time.Now.
	Now func() time.Time
	// Registry, when set, receives the series instead of a registry of
	// this Obs's own (which also carries the Go runtime and process
	// collectors: the caller registers those once). With ConstLabels it
	// lets several Obs share one process registry: one per cell, labeled
	// cell=<name> (cmd/dynafdb, flags_placement.go). Unset, nothing
	// changes.
	Registry *prometheus.Registry
	// ConstLabels are added to every dynafdb series of this Obs.
	ConstLabels prometheus.Labels
}

// Obs holds dynafdb's metrics (one Prometheus registry per process, never
// the global one: tests build many servers) and the optional tracer. Build
// one with New, then wire it: Metrics and Interceptor to server.Config,
// WatchDB, WatchCatalog, WatchRunner, and Handler on the admin listener.
type Obs struct {
	cfg    Config
	reg    *prometheus.Registry
	tables *labeler
	kinds  *labeler

	inflight  prometheus.Gauge
	requests  *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	reqBytes  *prometheus.CounterVec
	respBytes *prometheus.CounterVec
	capacity  *prometheus.CounterVec
	throttled *prometheus.CounterVec

	commitDur *prometheus.HistogramVec
	txBytes   prometheus.Histogram
	loopDur   *prometheus.HistogramVec
	retryErrs *prometheus.CounterVec

	jobSteps   *prometheus.CounterVec
	jobStepDur *prometheus.HistogramVec

	mu      sync.Mutex
	watched map[string]bool
}

// New builds the registry with the Go runtime and process collectors and
// dynafdb's request, FDB and job series.
func New(cfg Config) *Obs {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxTables <= 0 {
		cfg.MaxTables = DefaultMaxTables
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	o := &Obs{cfg: cfg, reg: cfg.Registry, tables: newLabeler(cfg.MaxTables), kinds: newLabeler(32), watched: map[string]bool{}}
	if o.reg == nil {
		o.reg = prometheus.NewRegistry()
		o.reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
			collectors.NewBuildInfoCollector(), BuildInfo())
	}

	f := o.registerer()
	latency := []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}
	o.inflight = prometheus.NewGauge(prometheus.GaugeOpts{Name: "requests_in_flight",
		Help: "Requests being served by a handler."})
	o.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "requests_total",
		Help: "Finished requests by operation, HTTP status and error name (empty on success). Operation \"unknown\" when the target was not resolved."},
		[]string{"operation", "status", "error"})
	o.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "request_duration_seconds",
		Help: "Time from the request's arrival to its response, by operation.", Buckets: latency}, []string{"operation"})
	o.reqBytes = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "request_bytes_total",
		Help: "Request body bytes, by operation."}, []string{"operation"})
	o.respBytes = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "response_bytes_total",
		Help: "Response body bytes, by operation."}, []string{"operation"})
	o.capacity = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "consumed_capacity_units_total",
		Help: "Capacity units really consumed (RCU or WCU, whether or not the client asked for ConsumedCapacity), by table, index (empty: the base table) and kind (read, write). Tables beyond the label limit are \"" + Other + "\" (index empty)."},
		[]string{"table", "index", "kind"})
	o.throttled = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "throttled_requests_total",
		Help: "Requests refused with ProvisionedThroughputExceededException, ThrottlingException or RequestLimitExceeded, by table (\"" + Other + "\" beyond the label limit or for a table never seen consuming), operation and error."},
		[]string{"table", "operation", "error"})

	o.commitDur = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "fdb_commit_duration_seconds",
		Help: "Duration of FDB commits, by result (ok, error).", Buckets: latency}, []string{"result"})
	o.txBytes = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "fdb_transaction_bytes",
		Help:    "Approximate size of committed FDB transactions (mutations and conflict ranges).",
		Buckets: prometheus.ExponentialBuckets(256, 4, 9)}) // 256 B .. 16 MB
	o.loopDur = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "fdb_loop_duration_seconds",
		Help: "Duration of FDB transaction loops (fdbx.Run, RunIdempotent, Read), retries included, by type (read, write) and result (ok, error).", Buckets: latency},
		[]string{"type", "result"})
	o.retryErrs = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "fdb_retry_errors_total",
		Help: "Retryable FDB errors retried in the same transaction, by FDB error code (1020 not_committed, 1007 transaction_too_old, 1021 commit_unknown_result...)."},
		[]string{"code"})

	o.jobSteps = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "job_steps_total",
		Help: "Steps run by this worker, by job kind and result (ok, error, lease_lost, canceled)."}, []string{"kind", "result"})
	o.jobStepDur = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "job_step_duration_seconds",
		Help: "Duration of job steps (one transaction loop each), by job kind.", Buckets: latency}, []string{"kind"})

	f.MustRegister(o.inflight, o.requests, o.duration, o.reqBytes, o.respBytes, o.capacity, o.throttled,
		o.commitDur, o.txBytes, o.loopDur, o.retryErrs, o.jobSteps, o.jobStepDur)
	return o
}

// Registry is the process registry (served by Handler).
func (o *Obs) Registry() *prometheus.Registry { return o.reg }

// Tracer is the configured tracer (nil when tracing is off).
func (o *Obs) Tracer() *otlp.Tracer { return o.cfg.Tracer }

func (o *Obs) registerFuncs(name string, cs ...prometheus.Collector) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.watched[name] {
		return
	}
	o.watched[name] = true
	o.registerer().MustRegister(cs...)
}

// registerer prefixes the series and adds Config.ConstLabels.
func (o *Obs) registerer() prometheus.Registerer {
	r := prometheus.WrapRegistererWithPrefix(Namespace+"_", o.reg)
	if len(o.cfg.ConstLabels) > 0 {
		r = prometheus.WrapRegistererWith(o.cfg.ConstLabels, r)
	}
	return r
}

// ObserveRequest implements protocol.Metrics: every request, those
// refused before a handler included (unknown target, bad JSON, failed
// signature).
func (o *Obs) ObserveRequest(m protocol.RequestMetrics) {
	op := m.Operation
	if op == "" {
		op = "unknown"
	}
	o.requests.WithLabelValues(op, strconv.Itoa(m.Status), m.ErrorType).Inc()
	o.duration.WithLabelValues(op).Observe(m.Duration.Seconds())
	if m.RequestBytes > 0 {
		o.reqBytes.WithLabelValues(op).Add(float64(m.RequestBytes))
	}
	if m.ResponseBytes > 0 {
		o.respBytes.WithLabelValues(op).Add(float64(m.ResponseBytes))
	}
}

// Metrics returns o as a protocol.Metrics (server.Config.Metrics).
func (o *Obs) Metrics() protocol.Metrics { return o }

// throttleErrors are the error names counted as throttling.
var throttleErrors = map[string]bool{
	"ProvisionedThroughputExceededException": true,
	"ThrottlingException":                    true,
	"RequestLimitExceeded":                   true,
}

// Interceptor returns the server interceptor (order InterceptObserve):
// in-flight gauge, consumed capacity per table and index, throttled
// requests and, with a tracer, the request span.
func (o *Obs) Interceptor() server.Interceptor {
	tr := o.cfg.Tracer
	return server.Interceptor{Name: "obs", Order: server.InterceptObserve,
		Before: func(ctx context.Context, c *server.Call) (context.Context, error) {
			o.inflight.Inc()
			if tr == nil {
				return nil, nil
			}
			svc := "DynamoDB"
			if c.Service == protocol.ServiceStreams {
				svc = "DynamoDBStreams"
			}
			var remote *otlp.Remote
			if c.Request != nil {
				remote = otlp.ParseTraceparent(c.Request.Header.Get("traceparent"))
			}
			sp := tr.Start(ctx, svc+"."+c.Operation, otlp.KindServer, remote, c.Start,
				otlp.String("rpc.system", "aws-api"), otlp.String("rpc.service", svc),
				otlp.String("rpc.method", c.Operation), otlp.String("aws.request_id", c.RequestID))
			if sp == nil {
				return nil, nil
			}
			return otlp.ContextWithSpan(ctx, sp), nil
		},
		After: func(ctx context.Context, c *server.Call) {
			o.inflight.Dec()
			var read, write float64
			for _, u := range c.Capacity.Usage() {
				total := u.Consumed.Total()
				if u.Kind == capacity.Read {
					read += total
				} else {
					write += total
				}
				o.addCapacity(u)
			}
			if c.Err != nil && (throttleErrors[c.Err.Name()] || throttledTransaction(c.Err)) {
				names := c.Tables()
				if len(names) == 0 {
					names = []string{""}
				}
				for _, n := range names {
					o.throttled.WithLabelValues(o.tables.Lookup(n), c.Operation, c.Err.Name()).Inc()
				}
			}
			sp := otlp.SpanFromContext(ctx)
			if sp == nil {
				return
			}
			if t := c.Tables(); len(t) > 0 {
				sp.SetAttributes(otlp.Strings("aws.dynamodb.table_names", t))
			}
			if ix := c.Index(); ix != "" {
				sp.SetAttributes(otlp.String("aws.dynamodb.index_name", ix))
			}
			sp.SetAttributes(otlp.Int("http.response.status_code", int64(c.Status)),
				otlp.Int("rpc.response.body.size", int64(c.ResponseBytes)), otlp.Int("rpc.request.body.size", int64(c.RequestBytes)))
			if read > 0 {
				sp.SetAttributes(otlp.Float("aws.dynamodb.consumed_read_capacity", read))
			}
			if write > 0 {
				sp.SetAttributes(otlp.Float("aws.dynamodb.consumed_write_capacity", write))
			}
			switch {
			case c.Err != nil:
				sp.SetAttributes(otlp.String("error.type", c.Err.Name()))
				if c.Cause != nil {
					sp.SetAttributes(otlp.String("exception.message", c.Cause.Error()))
				}
				// Client errors (4xx) are the expected outcome of a
				// conditional write and the like: only 5xx mark the span
				// as failed, as the OTel HTTP conventions do for servers.
				if c.Status >= 500 {
					sp.SetStatus(otlp.StatusError, c.Err.Name())
				}
			default:
				sp.SetStatus(otlp.StatusOK, "")
			}
			sp.EndAt(c.End)
		}}
}

// throttledTransaction tells a TransactionCanceledException caused by
// throttling (a cancellation reason ProvisionedThroughputExceeded,
// ThrottlingError or RequestLimitExceeded).
func throttledTransaction(e *protocol.Error) bool {
	if e.Name() != "TransactionCanceledException" {
		return false
	}
	reasons, _ := e.Extra["CancellationReasons"].([]protocol.CancellationReason)
	for _, r := range reasons {
		switch r.Code {
		case "ProvisionedThroughputExceeded", "ThrottlingError", "RequestLimitExceeded":
			return true
		}
	}
	return false
}

// WatchThrottle exports the decisions of the throttling limiter (requests
// admitted and refused, batch requests partly refused included: their
// refused items go to Unprocessed*, which throttled_requests_total does
// not see) and the live pods it shares capacity with. A nil limiter
// (throttling off) is ignored.
func (o *Obs) WatchThrottle(l *throttle.Limiter) {
	if l == nil {
		return
	}
	d := func(decision string, v func() int64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "throttle_decisions_total",
			Help:        "Admission decisions of the throttling limiter (requests subject to it).",
			ConstLabels: prometheus.Labels{"decision": decision}}, func() float64 { return float64(v()) })
	}
	o.registerFuncs("throttle",
		d("admitted", l.Admitted.Load), d("refused", l.Refused.Load),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "throttle_pods",
			Help: "Live API pods the provisioned capacity is shared between (heartbeats)."}, func() float64 { return float64(l.Pods()) }))
}

func (o *Obs) addCapacity(u capacity.Usage) {
	kind := u.Kind.String()
	t := o.tables.Admit(u.Consumed.TableName)
	if t == Other {
		o.capacity.WithLabelValues(Other, "", kind).Add(u.Consumed.Total())
		return
	}
	if u.Consumed.Table > 0 {
		o.capacity.WithLabelValues(t, "", kind).Add(u.Consumed.Table)
	}
	for ix, v := range u.Consumed.GSI {
		o.capacity.WithLabelValues(t, ix, kind).Add(v)
	}
	for ix, v := range u.Consumed.LSI {
		o.capacity.WithLabelValues(t, ix, kind).Add(v)
	}
}

// WatchDB exports the counters of db's transaction loops (fdbx.Stats, read
// on scrape) and installs o as its observer (commit latency and size, loop
// duration, retries by code, FDB child spans).
func (o *Obs) WatchDB(db *fdbx.DB) {
	st := db.Stats()
	c := func(name, help string, v func() float64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, v)
	}
	i := func(a interface{ Load() int64 }) func() float64 { return func() float64 { return float64(a.Load()) } }
	o.registerFuncs("db",
		c("fdb_loops_total", "Transaction loops run (fdbx.Run, RunIdempotent, Read calls).", i(&st.Transactions)),
		c("fdb_attempts_total", "Calls of the loops' functions (attempts), finished loops.", i(&st.Attempts)),
		c("fdb_retries_total", "Retries in the same transaction (OnError accepted).", i(&st.Retries)),
		c("fdb_restarts_total", "Fresh transactions started after one timed out.", i(&st.Restarts)),
		c("fdb_conflicts_total", "not_committed (1020) errors.", i(&st.Conflicts)),
		c("fdb_commit_unknown_results_total", "commit_unknown_result (1021) and cluster_version_changed (1039) errors.", i(&st.UnknownResults)),
		c("fdb_timeouts_total", "transaction_timed_out (1031) errors.", i(&st.Timeouts)),
		c("fdb_marker_hits_total", "Idempotent loops answered from their marker after an unknown commit result.", i(&st.MarkerHits)),
		c("fdb_retry_budget_exhausted_total", "Loops that spent their retry budget (answered 503 ServiceUnavailable to requests).", i(&st.Exhausted)),
		c("fdb_loop_failures_total", "Loops that returned an error (application errors such as failed conditions included).", i(&st.Failures)),
		c("fdb_commits_total", "Successful commits.", i(&st.Commits)),
		c("fdb_commit_errors_total", "Failed commits.", i(&st.CommitErrors)),
		c("fdb_commit_seconds_total", "Total time spent in commits.", func() float64 { return time.Duration(st.CommitNanos.Load()).Seconds() }),
	)
	db.SetObserver(o)
}

// Observe implements fdbx.Observer.
func (o *Obs) Observe(ctx context.Context, ev fdbx.Event) {
	switch ev.Kind {
	case fdbx.EventCommit:
		res := "ok"
		if ev.Err != nil {
			res = "error"
		} else {
			o.txBytes.Observe(float64(ev.Bytes))
		}
		o.commitDur.WithLabelValues(res).Observe(ev.Duration.Seconds())
	case fdbx.EventRetry:
		o.retryErrs.WithLabelValues(strconv.Itoa(ev.Code)).Inc()
		if sp := otlp.SpanFromContext(ctx); sp != nil {
			sp.AddEvent("fdb.retry", otlp.Int("fdb.error_code", int64(ev.Code)), otlp.Int("fdb.attempt", int64(ev.Attempts)))
		}
	case fdbx.EventRestart:
		if sp := otlp.SpanFromContext(ctx); sp != nil {
			sp.AddEvent("fdb.restart", otlp.Int("fdb.attempt", int64(ev.Attempts)))
		}
	case fdbx.EventDone:
		typ, res := "write", "ok"
		if ev.ReadOnly {
			typ = "read"
		}
		if ev.Err != nil {
			res = "error"
		}
		o.loopDur.WithLabelValues(typ, res).Observe(ev.Duration.Seconds())
		if o.cfg.Tracer == nil {
			return
		}
		if parent := otlp.SpanFromContext(ctx); parent != nil {
			end := time.Now()
			name := "fdb.transaction"
			if ev.ReadOnly {
				name = "fdb.read"
			}
			sp := o.cfg.Tracer.Start(ctx, name, otlp.KindClient, nil, end.Add(-ev.Duration),
				otlp.String("db.system", "foundationdb"), otlp.Int("fdb.attempts", int64(ev.Attempts)),
				otlp.Int("fdb.retries", int64(max(ev.Attempts-1, 0))), otlp.Int("fdb.transactions", int64(ev.Transactions)))
			if ev.Err != nil {
				sp.SetAttributes(otlp.String("error.type", errType(ev.Err)))
				var re *fdbx.RetryError
				if errors.As(ev.Err, &re) {
					sp.SetStatus(otlp.StatusError, "retry budget spent")
				}
			}
			sp.EndAt(end)
		}
	}
}

// errType names a loop error for a span: the protocol error's name
// (ConditionalCheckFailedException...), "fdb_<code>", or "error".
func errType(err error) string {
	if pe, ok := protocol.AsError(err); ok {
		return pe.Name()
	}
	var re *fdbx.RetryError
	if errors.As(err, &re) {
		return "RetryBudgetSpent"
	}
	var fe fdb.Error
	if errors.As(err, &fe) {
		return "fdb_" + strconv.Itoa(fe.Code)
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "error"
}

// WatchCatalog exports the descriptor cache counters.
func (o *Obs) WatchCatalog(cat *catalog.Catalog) {
	c := func(result string, v func(catalog.CacheStats) int64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "catalog_cache_lookups_total",
			Help:        "Table descriptor lookups by result: hit (cache, metadata version unchanged), revalidated (cache, after reading the cell's catalog version), miss (descriptor read from FDB).",
			ConstLabels: prometheus.Labels{"result": result}},
			func() float64 { return float64(v(cat.CacheStats())) })
	}
	o.registerFuncs("catalog",
		c("hit", func(s catalog.CacheStats) int64 { return s.Hits }),
		c("revalidated", func(s catalog.CacheStats) int64 { return s.Revalidated }),
		c("miss", func(s catalog.CacheStats) int64 { return s.Misses }))
}

// WatchRunner sets r.Observer (steps by kind and result, step duration)
// and exports the number of tasks r is running. Call it before r.Run.
func (o *Obs) WatchRunner(r *jobs.Runner) {
	r.Observer = o.ObserveStep
	o.registerFuncs("runner", prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "job_tasks_running",
		Help: "Job tasks this worker is running."}, func() float64 { return float64(r.Active()) }))
}

// ObserveStep records one job step (jobs.Runner.Observer).
func (o *Obs) ObserveStep(ev jobs.StepEvent) {
	kind := ev.Kind
	if kind == "" {
		kind = "unknown"
	}
	kind = o.kinds.Admit(kind)
	res := "ok"
	switch {
	case ev.Err == nil:
	case errors.Is(ev.Err, jobs.ErrLeaseLost):
		res = "lease_lost"
	case errors.Is(ev.Err, context.Canceled):
		res = "canceled"
	default:
		res = "error"
	}
	o.jobSteps.WithLabelValues(kind, res).Inc()
	o.jobStepDur.WithLabelValues(kind).Observe(ev.Duration.Seconds())
}

// labeler bounds a label's values: the first max distinct values admitted
// keep their name, the others become Other.
type labeler struct {
	mu  sync.Mutex
	max int
	set map[string]bool
}

func newLabeler(max int) *labeler { return &labeler{max: max, set: map[string]bool{}} }

// Admit returns name, admitting it if there is room, or Other.
func (l *labeler) Admit(name string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.set[name] {
		return name
	}
	if len(l.set) < l.max {
		l.set[name] = true
		return name
	}
	return Other
}

// Lookup returns name if it was admitted, "" for "", else Other.
func (l *labeler) Lookup(name string) string {
	if name == "" {
		return ""
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.set[name] {
		return name
	}
	return Other
}

// BuildInfo is dynafdb_build_info: 1, labeled with the version and commit of
// this binary and the data format it writes. One per process registry.
func BuildInfo() prometheus.Collector {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "dynafdb_build_info", Help: "Version of this process (always 1).",
		ConstLabels: prometheus.Labels{"version": version.Version, "commit": version.Commit, "goversion": runtime.Version(), "format": strconv.Itoa(fdbx.Format)}})
	g.Set(1)
	return g
}
