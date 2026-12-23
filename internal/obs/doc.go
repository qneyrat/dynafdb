// Package obs is dynafdb's observability: Prometheus metrics on an admin
// listener, readiness, the FoundationDB status export and OpenTelemetry
// traces (package obs/otlp). Subpackage fdbstatus parses FDB's status
// document (pure).
//
// # Wiring (cmd/dynafdb/flags_obs.go)
//
//	o := obs.New(obs.Config{Logger: log, MaxTables: 100, Tracer: tracer})
//	o.WatchDB(db)                 // fdbx.Stats counters, observer (commits, loops, retries, spans)
//	o.WatchCatalog(cat)           // descriptor cache hits and misses
//	srv, _ := server.New(server.Config{Metrics: o.Metrics(),
//		Interceptors: []server.Interceptor{o.Interceptor()}}, cat, eng)
//	o.WatchRunner(runner)         // worker role: job steps
//	p := o.WatchCell(obs.CellConfig{DB: db, Catalog: cat, Queue: queue})
//	go p.Run(ctx)                 // FDB status json, jobs, TTL and stream backlogs
//	http.ListenAndServe("127.0.0.1:9100", o.Handler(&obs.Readiness{DB: db.FDB, Catalog: cat}))
//
// Every Obs has its own registry (never the global one: tests build many
// servers in one process), with the Go runtime, process and build info
// collectors.
//
// # Sources
//
// One source per series, so nothing is counted twice:
//
//   - protocol.Metrics (ObserveRequest) sees every request, those refused
//     before a handler included (unknown target, bad JSON, signature):
//     dynafdb_requests_total{operation,status,error},
//     dynafdb_request_duration_seconds{operation}, request and response
//     bytes. A target outside the API model is operation "unknown".
//   - the server interceptor (order InterceptObserve, outermost) gives
//     dynafdb_requests_in_flight, the capacity really consumed
//     (Call.Capacity, recorded by the engine whether or not the client
//     asked for ConsumedCapacity, failed conditions included):
//     dynafdb_consumed_capacity_units_total{table,index,kind}, and
//     dynafdb_throttled_requests_total{table,operation,error} for
//     ProvisionedThroughputExceededException, ThrottlingException,
//     RequestLimitExceeded, and TransactionCanceledException whose
//     reasons say ProvisionedThroughputExceeded or ThrottlingError,
//     whatever refuses them. Batch items refused into Unprocessed* are not
//     requests refused: only the limiter's own counters see them;
//   - throttle.Limiter (WatchThrottle, when throttling is on):
//     dynafdb_throttle_decisions_total{decision} (admitted, refused) and
//     dynafdb_throttle_pods;
//   - fdbx: Stats counters read on scrape (dynafdb_fdb_loops_total,
//     attempts, retries, restarts, conflicts, commit_unknown_results,
//     timeouts, marker_hits, retry_budget_exhausted, loop_failures,
//     commits, commit_errors, commit_seconds) and the Observer:
//     dynafdb_fdb_commit_duration_seconds{result},
//     dynafdb_fdb_transaction_bytes (approximate size at commit,
//     fdbx.Event.Bytes), dynafdb_fdb_loop_duration_seconds{type,result},
//     dynafdb_fdb_retry_errors_total{code}. Commits made before WatchDB
//     (opening the catalog) are in the counters, not in the histograms;
//   - catalog.CacheStats: dynafdb_catalog_cache_lookups_total{result};
//   - jobs.Runner.Observer: dynafdb_job_steps_total{kind,result},
//     dynafdb_job_step_duration_seconds{kind}, and
//     dynafdb_job_tasks_running (Runner.Active);
//   - the cell poller (CellPoller, every CellConfig.Every, 30 s): the
//     FDB status document (dynafdb_fdb_*: availability, processes,
//     recovery state, fault tolerance, ratekeeper reason and limits,
//     queues and lags, workload rates, latency probe, data distribution,
//     space), the job queue (dynafdb_jobs{kind,status},
//     dynafdb_job_oldest_pending_age_seconds{kind},
//     dynafdb_job_last_success_timestamp_seconds{kind}) and the backlogs:
//     dynafdb_ttl_backlog_seconds{table} (now minus the expiry of the
//     oldest TTL entry due, ttl.Backlog; up to a sweep period when the
//     sweep keeps up) and dynafdb_stream_purge_backlog_seconds{table}
//     (age of the oldest stream record minus the retention,
//     streams.OldestRecord; 0 when the purge keeps up). The collector
//     serves the last snapshot, so the series of a dropped table vanish.
//     Each API and worker process polls; dashboards take max(). The cost:
//     one status read, one read of the whole job queue (finished jobs are
//     kept 24 h: a few thousand small values) and, per table with TTL or
//     stream, 64 range reads plus one per stream shard, every 30 s and in
//     every process. The job and backlog reads go through fdbx.Read, so
//     they count in dynafdb_fdb_loops_total and the read histograms.
//
// # Cardinality
//
// Operations come from the API model, error names from dynafdb's own
// errors, FDB codes and job kinds from a small set (kinds are capped at
// 32). Tables are capped at Config.MaxTables (flag -metrics-max-tables,
// 100): the first tables seen consuming capacity (or found by the cell
// poller) keep their name, the others share Other ("~other", which is not
// a valid table name, so it never merges with a real table). A table name
// that does not exist never becomes a label: only capacity actually
// consumed admits a table, a throttled request on an unknown table is
// Other. Indexes are labelled within admitted tables only. The labels are
// never released while the process runs.
//
// # Readiness
//
// Handler serves /metrics, /healthz (process alive), /readyz (Readiness:
// FDB reachable and the catalog readable, one plain transaction with a
// 2 s timeout, result reused for 1 s; 503 with the reason otherwise, and
// while draining at shutdown) and /debug/pprof/ (without cmdline: the
// command line may carry secret flags; the listener is unauthenticated, so
// cmd/dynafdb binds it to 127.0.0.1 unless -admin-listen says otherwise).
// The check does not go through fdbx loops: no retry budget, no
// statistics, no span. dynafdb_ready runs the same check on scrape. With FDB unreachable the
// status document still comes back after about 2 s with its client
// section only (fdbstatus.Summary.Partial): dynafdb_fdb_database_available
// is then 0 and the cluster series are absent.
//
// # Traces
//
// With a Tracer (flag -otlp-endpoint), the interceptor starts a server
// span per request, "DynamoDB.<Operation>" or "DynamoDBStreams.<...>",
// child of the request's W3C traceparent when there is one, with
// rpc.system aws-api, rpc.method, aws.request_id,
// aws.dynamodb.table_names, aws.dynamodb.index_name,
// http.response.status_code, consumed capacity, error.type (and the
// internal cause); only 5xx set the error status. The FDB observer adds a
// child span per transaction loop ("fdb.transaction", "fdb.read"; start =
// end - duration, attributes fdb.attempts, fdb.retries,
// fdb.transactions, error.type) and an event per retry ("fdb.retry" with
// the FDB code) or fresh transaction ("fdb.restart") on the request span.
// Without a tracer nothing of this runs.
//
// # Logs
//
// Request logs come from package protocol, not from here: one "request"
// line per request at debug level (request_id, op, status, duration,
// remote, error, access key), the same line at error level for 5xx, and
// "internal error" at error level with the cause (err) for every 500.
// cmd/dynafdb's -log-format json switches the handler to slog's JSON.
//
// Several cells in one process (cmd/dynafdb -cells): one Obs per cell on a
// shared registry (Config.Registry), each series labeled cell=<name>
// (Config.ConstLabels); the router's own Obs carries cell="".
package obs
