package obs

import (
	"context"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/obs/fdbstatus"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/ttl"
)

// CellConfig configures the cell poller (WatchCell).
type CellConfig struct {
	DB      *fdbx.DB
	Catalog *catalog.Catalog
	// Queue, when set, gives the job gauges (jobs by kind and status,
	// oldest pending job, last success).
	Queue *jobs.Queue
	// Every is the polling period (default 30 s).
	Every time.Duration
	// StatusTimeout bounds the read of the status document (default 5 s).
	StatusTimeout time.Duration
	// StreamRetention is the stream retention the purge backlog is
	// measured against (default streams.DefaultRetention).
	StreamRetention time.Duration
	// MaxScanTables bounds the tables whose TTL and stream backlogs are
	// read per poll, in name order (default 1000).
	MaxScanTables int
}

// cellSnapshot is what one poll read; the collector serves the last one.
type cellSnapshot struct {
	at        time.Time
	statusErr bool
	status    *fdbstatus.Summary

	jobsOK  bool
	jobs    map[[2]string]int // (kind, status) -> count
	pending map[string]float64
	lastOK  map[string]float64

	backlogOK    bool
	ttl          map[string]float64
	purge        map[string]float64
	truncated    bool
	pollDuration float64
}

// cellCollector exposes the last snapshot. Series of a table that went
// away disappear with the next poll (no stale gauge).
type cellCollector struct {
	o   *Obs
	cfg CellConfig

	mu   sync.RWMutex
	snap *cellSnapshot

	d map[string]*prometheus.Desc
}

func (c *cellCollector) desc(name, help string, labels ...string) {
	c.d[name] = prometheus.NewDesc(name, help, labels, nil) // prefixed by registerFuncs
}

// WatchCell registers the cell gauges (FDB status, jobs, TTL and stream
// backlogs) and returns the poller; run it with Run (one goroutine).
func (o *Obs) WatchCell(cfg CellConfig) *CellPoller {
	if cfg.Every <= 0 {
		cfg.Every = 30 * time.Second
	}
	if cfg.StatusTimeout <= 0 {
		cfg.StatusTimeout = 5 * time.Second
	}
	if cfg.StreamRetention <= 0 {
		cfg.StreamRetention = streams.DefaultRetention
	}
	if cfg.MaxScanTables <= 0 {
		cfg.MaxScanTables = 1000
	}
	c := &cellCollector{o: o, cfg: cfg, d: map[string]*prometheus.Desc{}}
	c.desc("fdb_status_up", "1 when the last read of FDB's status document succeeded.")
	c.desc("fdb_status_age_seconds", "Age of the last status poll.")
	c.desc("fdb_database_available", "Client view: the database is available (1) or not (0).")
	c.desc("fdb_database_healthy", "Client view: the database is healthy (1) or not (0).")
	c.desc("fdb_coordinators_quorum_reachable", "A quorum of coordinators is reachable (1) or not (0).")
	c.desc("fdb_coordinators", "Coordinators, by reachability.", "reachable")
	c.desc("fdb_processes", "FDB processes in the cluster.")
	c.desc("fdb_processes_degraded", "Degraded FDB processes.")
	c.desc("fdb_processes_excluded", "Excluded FDB processes.")
	c.desc("fdb_machines", "Machines in the cluster.")
	c.desc("fdb_recovery_state", "1 for the cluster's current recovery state (fully_recovered when healthy).", "state")
	c.desc("fdb_recovery_seconds_since_last", "Seconds since the last recovery.")
	c.desc("fdb_fault_tolerance_zone_failures", "Zone failures the cluster can take without losing availability or data.", "kind")
	c.desc("fdb_ratekeeper_limited_by", "1 for the reason the ratekeeper limits the transaction rate (workload: not limited), by priority.", "reason", "priority")
	c.desc("fdb_ratekeeper_tps_limit", "Transactions per second the ratekeeper allows.")
	c.desc("fdb_ratekeeper_released_tps", "Transactions per second released by the ratekeeper.")
	c.desc("fdb_worst_queue_bytes", "Largest queue of a storage or log server.", "role")
	c.desc("fdb_worst_lag_seconds", "Worst lag of a storage server (durability, data).", "kind")
	c.desc("fdb_workload_operations_per_second", "Reads and writes per second (FDB's smoothed rates).", "op")
	c.desc("fdb_workload_bytes_per_second", "Bytes read and written per second.", "op")
	c.desc("fdb_workload_transactions_per_second", "Transactions per second by outcome (started, committed, conflicted, rejected).", "outcome")
	c.desc("fdb_latency_probe_seconds", "Latency probe of the cluster controller (transaction_start, read, commit).", "op")
	c.desc("fdb_data_healthy", "Data distribution reports healthy (1) or not (0).")
	c.desc("fdb_data_state", "1 for the data distribution state (healthy, healing, ...).", "state")
	c.desc("fdb_data_min_replicas_remaining", "Fewest replicas left of any shard.")
	c.desc("fdb_moving_data_bytes", "Data being moved (in_flight) or queued for moving (in_queue).", "state")
	c.desc("fdb_kv_size_bytes", "Logical size of the key-value data.")
	c.desc("fdb_disk_used_bytes", "Disk used by the cluster.")
	c.desc("fdb_least_operating_space_bytes", "Least operating space of a storage or log server.", "role")
	c.desc("fdb_disk_free_bytes_min", "Smallest free disk space of a process.")
	c.desc("fdb_disk_free_ratio_min", "Smallest free/total disk ratio of a process.")
	c.desc("fdb_backup_restorable", "A running backup of the whole cluster (fdbbackup) can be restored (1) or not (0).")
	c.desc("fdb_backup_restorable_age_seconds", "Seconds since the most recent moment a running backup of the whole cluster restores to.")
	c.desc("fdb_status_messages", "Messages of the status document (1 each, by name).", "name")

	c.desc("jobs", "Background jobs in the queue by kind and status (finished jobs are kept 24 h).", "kind", "status")
	c.desc("job_oldest_pending_age_seconds", "Age of the oldest PENDING job, by kind.", "kind")
	c.desc("job_last_success_timestamp_seconds", "End time of the last DONE job, by kind (Unix seconds).", "kind")
	c.desc("ttl_backlog_seconds", "How long ago the oldest expired item that the TTL sweep has not deleted yet expired, by table (0: nothing due).", "table")
	c.desc("stream_purge_backlog_seconds", "How far past the retention the oldest stream record is, by table (0: the purge keeps up).", "table")
	c.desc("cell_poll_truncated", "1 when the last poll read the backlogs of the first CellConfig.MaxScanTables tables only.")
	c.desc("cell_poll_duration_seconds", "Duration of the last cell poll.")
	o.registerFuncs("cell", c)
	return &CellPoller{c: c}
}

// Describe implements prometheus.Collector.
func (c *cellCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range c.d {
		ch <- d
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// Collect implements prometheus.Collector.
func (c *cellCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.RLock()
	s := c.snap
	c.mu.RUnlock()
	if s == nil {
		return
	}
	g := func(name string, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(c.d[name], prometheus.GaugeValue, v, labels...)
	}
	g("fdb_status_up", b2f(!s.statusErr && s.status != nil))
	g("fdb_status_age_seconds", c.o.cfg.Now().Sub(s.at).Seconds())
	g("cell_poll_duration_seconds", s.pollDuration)
	if st := s.status; st != nil {
		g("fdb_database_available", b2f(st.Available))
		g("fdb_database_healthy", b2f(st.Healthy))
		g("fdb_coordinators_quorum_reachable", b2f(st.QuorumReachable))
		g("fdb_coordinators", float64(st.CoordinatorsReachable), "true")
		g("fdb_coordinators", float64(st.Coordinators-st.CoordinatorsReachable), "false")
		for _, m := range st.Messages {
			g("fdb_status_messages", 1, m)
		}
		if !st.Partial {
			g("fdb_processes", float64(st.Processes))
			g("fdb_processes_degraded", float64(st.DegradedProcesses))
			g("fdb_processes_excluded", float64(st.ExcludedProcesses))
			g("fdb_machines", float64(st.Machines))
			if st.RecoveryState != "" {
				g("fdb_recovery_state", 1, st.RecoveryState)
			}
			g("fdb_recovery_seconds_since_last", st.SecondsSinceRecovered)
			g("fdb_fault_tolerance_zone_failures", float64(st.FaultToleranceAvailability), "availability")
			g("fdb_fault_tolerance_zone_failures", float64(st.FaultToleranceData), "data")
			if st.LimitedBy != "" {
				g("fdb_ratekeeper_limited_by", 1, st.LimitedBy, "default")
			}
			if st.LimitedByBatch != "" {
				g("fdb_ratekeeper_limited_by", 1, st.LimitedByBatch, "batch")
			}
			g("fdb_ratekeeper_tps_limit", st.TPSLimit)
			g("fdb_ratekeeper_released_tps", st.ReleasedTPS)
			g("fdb_worst_queue_bytes", float64(st.WorstStorageQueue), "storage")
			g("fdb_worst_queue_bytes", float64(st.WorstLogQueue), "log")
			g("fdb_worst_lag_seconds", st.WorstDurabilityLag, "durability")
			g("fdb_worst_lag_seconds", st.WorstDataLag, "data")
			g("fdb_workload_operations_per_second", st.ReadsHz, "read")
			g("fdb_workload_operations_per_second", st.WritesHz, "write")
			g("fdb_workload_bytes_per_second", st.BytesReadHz, "read")
			g("fdb_workload_bytes_per_second", st.BytesWrittenHz, "written")
			g("fdb_workload_transactions_per_second", st.TxStartedHz, "started")
			g("fdb_workload_transactions_per_second", st.TxCommittedHz, "committed")
			g("fdb_workload_transactions_per_second", st.TxConflictedHz, "conflicted")
			g("fdb_workload_transactions_per_second", st.TxRejectedHz, "rejected")
			g("fdb_latency_probe_seconds", st.ProbeGRV, "transaction_start")
			g("fdb_latency_probe_seconds", st.ProbeRead, "read")
			g("fdb_latency_probe_seconds", st.ProbeCommit, "commit")
			g("fdb_data_healthy", b2f(st.DataHealthy))
			if st.DataState != "" {
				g("fdb_data_state", 1, st.DataState)
			}
			g("fdb_data_min_replicas_remaining", float64(st.MinReplicasRemaining))
			g("fdb_moving_data_bytes", float64(st.MovingDataInFlight), "in_flight")
			g("fdb_moving_data_bytes", float64(st.MovingDataInQueue), "in_queue")
			g("fdb_kv_size_bytes", float64(st.KVSizeBytes))
			g("fdb_disk_used_bytes", float64(st.DiskUsedBytes))
			g("fdb_least_operating_space_bytes", float64(st.LeastSpaceStorage), "storage")
			g("fdb_least_operating_space_bytes", float64(st.LeastSpaceLog), "log")
			g("fdb_disk_free_bytes_min", float64(st.DiskFreeBytesMin))
			g("fdb_disk_free_ratio_min", st.DiskFreeRatioMin)
			g("fdb_backup_restorable", b2f(st.BackupRestorable))
			if st.BackupRestorable {
				g("fdb_backup_restorable_age_seconds", st.BackupRestorableAge)
			}
		}
	}
	if s.jobsOK {
		for k, n := range s.jobs {
			g("jobs", float64(n), k[0], k[1])
		}
		for k, v := range s.pending {
			g("job_oldest_pending_age_seconds", v, k)
		}
		for k, v := range s.lastOK {
			g("job_last_success_timestamp_seconds", v, k)
		}
	}
	if s.backlogOK {
		for t, v := range s.ttl {
			g("ttl_backlog_seconds", v, t)
		}
		for t, v := range s.purge {
			g("stream_purge_backlog_seconds", v, t)
		}
		g("cell_poll_truncated", b2f(s.truncated))
	}
}

// CellPoller reads the cell's state periodically for the cell gauges.
type CellPoller struct {
	c *cellCollector
}

// Run polls until ctx ends (first poll at once).
func (p *CellPoller) Run(ctx context.Context) {
	t := time.NewTicker(p.c.cfg.Every)
	defer t.Stop()
	for {
		p.Poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Poll reads everything once and publishes the snapshot.
func (p *CellPoller) Poll(ctx context.Context) {
	c := p.c
	start := time.Now()
	now := c.o.cfg.Now()
	s := &cellSnapshot{at: now}
	raw, err := ReadStatus(ctx, c.cfg.DB.FDB, c.cfg.StatusTimeout)
	if err == nil {
		s.status, err = fdbstatus.Parse(raw)
	}
	if err != nil {
		s.statusErr = true
		if ctx.Err() == nil {
			c.o.cfg.Logger.Warn("obs: fdb status", "err", err)
		}
	}
	if c.cfg.Queue != nil {
		p.pollJobs(ctx, s, now)
	}
	if c.cfg.Catalog != nil {
		p.pollBacklogs(ctx, s, now)
	}
	s.pollDuration = time.Since(start).Seconds()
	c.mu.Lock()
	c.snap = s
	c.mu.Unlock()
}

func (p *CellPoller) pollJobs(ctx context.Context, s *cellSnapshot, now time.Time) {
	c := p.c
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Every)
	defer cancel()
	list, err := c.cfg.Queue.List(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.o.cfg.Logger.Warn("obs: jobs", "err", err)
		}
		return
	}
	s.jobsOK = true
	s.jobs, s.pending, s.lastOK = map[[2]string]int{}, map[string]float64{}, map[string]float64{}
	for _, j := range list {
		kind := c.o.kinds.Admit(j.Kind)
		s.jobs[[2]string{kind, j.Status}]++
		switch j.Status {
		case jobs.StatusPending:
			if age := now.Sub(j.Created).Seconds(); age > s.pending[kind] {
				s.pending[kind] = age
			}
		case jobs.StatusDone:
			if ts := float64(j.Ended.UnixNano()) / 1e9; ts > s.lastOK[kind] {
				s.lastOK[kind] = ts
			}
		}
	}
}

// pollBacklogs reads the TTL and stream purge backlogs of the tables, in
// name order, one read transaction per table.
func (p *CellPoller) pollBacklogs(ctx context.Context, s *cellSnapshot, now time.Time) {
	c := p.c
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Every)
	defer cancel()
	ttlLag, purgeLag := map[string]float64{}, map[string]float64{}
	var names []string
	after, more := "", true
	for more && len(names) < c.cfg.MaxScanTables {
		type page struct {
			names []string
			more  bool
		}
		pg, err := fdbx.Read(ctx, c.cfg.DB, func(tr fdb.ReadTransaction) (page, error) {
			n, m, err := c.cfg.Catalog.ListNames(tr.Snapshot(), after, min(100, c.cfg.MaxScanTables-len(names)))
			return page{n, m}, err
		})
		if err != nil {
			if ctx.Err() == nil {
				c.o.cfg.Logger.Warn("obs: list tables", "err", err)
			}
			return
		}
		names = append(names, pg.names...)
		more = pg.more && len(pg.names) > 0
		if len(pg.names) > 0 {
			after = pg.names[len(pg.names)-1]
		}
	}
	s.truncated = more
	for _, name := range names {
		type res struct {
			ttl, purge float64
			hasT, hasP bool
		}
		r, err := fdbx.Read(ctx, c.cfg.DB, func(tr fdb.ReadTransaction) (res, error) {
			var r res
			t, err := c.cfg.Catalog.Lookup(tr.Snapshot(), name)
			if err != nil || t == nil || !t.Active() {
				return r, err
			}
			if t.TTL.Enabled {
				r.hasT = true
				oldest, ok, err := ttl.Backlog(tr, t, now)
				if err != nil {
					return r, err
				}
				if ok {
					r.ttl = max(now.Sub(oldest).Seconds(), 0)
				}
			}
			if t.Ext["streams"] != nil {
				oldest, ok, err := streams.OldestRecord(tr, t)
				if err != nil {
					return r, err
				}
				r.hasP = true
				if ok {
					r.purge = max(now.Sub(oldest).Seconds()-c.cfg.StreamRetention.Seconds(), 0)
				}
			}
			return r, nil
		})
		if err != nil {
			if ctx.Err() == nil {
				c.o.cfg.Logger.Warn("obs: backlog", "table", name, "err", err)
			}
			return
		}
		if !r.hasT && !r.hasP {
			continue // not a label candidate: only traffic admits tables
		}
		label := c.o.tables.Admit(name)
		if r.hasT {
			ttlLag[label] = max(ttlLag[label], r.ttl)
		}
		if r.hasP {
			purgeLag[label] = max(purgeLag[label], r.purge)
		}
	}
	s.backlogOK, s.ttl, s.purge = true, ttlLag, purgeLag
}

// ReadStatus reads FDB's status document with a plain transaction (not an
// fdbx loop: no retry, no statistics, no span), bounded by timeout and
// ctx.
func ReadStatus(ctx context.Context, db fdb.Database, timeout time.Duration) ([]byte, error) {
	tr, err := db.CreateTransaction()
	if err != nil {
		return nil, err
	}
	if err := tr.Options().SetTimeout(timeout.Milliseconds()); err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, tr.Cancel)
	defer stop()
	return tr.Get(fdb.Key(fdbstatus.Key)).Get()
}
