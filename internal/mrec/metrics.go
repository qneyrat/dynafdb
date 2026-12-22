package mrec

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// metrics of the replicator (Config.Registerer; nil: kept but not
// exported):
//
//	dynafdb_replication_latency_seconds{source,destination}  histogram, destination side:
//	    time from the write in source (physical part of its HLC) to its application here
//	    (ReplicationLatency; backfill excluded)
//	dynafdb_replication_applied_total{source,destination,result}  versions applied or stale
//	dynafdb_replication_shipped_total{destination}           versions sent
//	dynafdb_replication_shipment_seconds{destination}        duration of one shipment (send to answer)
//	dynafdb_replication_ship_errors_total{destination}       failed shipments (peer unreachable, ...)
//	dynafdb_replication_pending_records{destination}         outbox entries not yet shipped, summed
//	    over the tables (lower bound when a shard is behind by more than one read)
//	dynafdb_replication_pending_age_seconds{destination}     age of the oldest entry not yet shipped
//	dynafdb_replication_tombstones_collected_total
//	dynafdb_replication_wakeups_total                         idle links woken by a write
type metrics struct {
	latency    *prometheus.HistogramVec
	appliedC   *prometheus.CounterVec
	shippedC   *prometheus.CounterVec
	shipDur    *prometheus.HistogramVec
	shipErrors *prometheus.CounterVec
	collected  prometheus.Counter
	wakeups    prometheus.Counter

	mu      sync.Mutex
	backlog map[[2]string]lagPoint // (table, destination)
	counts  map[[3]string]int64    // (source, destination, result)
}

type lagPoint struct {
	records int64
	oldest  int64
	at      time.Time
}

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "dynafdb_replication_latency_seconds",
			Help:    "Time from a write in its region to its application in this one (MREC global tables).",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300}}, []string{"source", "destination"}),
		appliedC: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dynafdb_replication_applied_total",
			Help: "Replicated versions received, by result (applied, stale: older than the stored version)."}, []string{"source", "destination", "result"}),
		shippedC: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dynafdb_replication_shipped_total",
			Help: "Versions sent to a peer region."}, []string{"destination"}),
		shipDur: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "dynafdb_replication_shipment_seconds",
			Help: "Duration of one shipment to a peer region.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16)}, []string{"destination"}),
		shipErrors: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dynafdb_replication_ship_errors_total",
			Help: "Failed shipments to a peer region."}, []string{"destination"}),
		collected: prometheus.NewCounter(prometheus.CounterOpts{Name: "dynafdb_replication_tombstones_collected_total",
			Help: "Tombstones collected after the horizon."}),
		wakeups: prometheus.NewCounter(prometheus.CounterOpts{Name: "dynafdb_replication_wakeups_total",
			Help: "Idle links woken by a write (watch on the outbox)."}),
		backlog: map[[2]string]lagPoint{},
		counts:  map[[3]string]int64{},
	}
	if reg != nil {
		if err := m.register(reg); err != nil {
			panic(err)
		}
	}
	return m
}

// register adds the series to reg.
func (m *metrics) register(reg prometheus.Registerer) error {
	pending := prometheus.NewDesc("dynafdb_replication_pending_records", "Outbox entries not yet shipped to a peer region.", []string{"destination"}, nil)
	age := prometheus.NewDesc("dynafdb_replication_pending_age_seconds", "Age of the oldest outbox entry not yet shipped to a peer region.", []string{"destination"}, nil)
	for _, c := range []prometheus.Collector{m.latency, m.appliedC, m.shippedC, m.shipDur, m.shipErrors, m.collected, m.wakeups, collectorFunc{descs: []*prometheus.Desc{pending, age}, collect: func(ch chan<- prometheus.Metric) {
		for dst, p := range m.lags() {
			ch <- prometheus.MustNewConstMetric(pending, prometheus.GaugeValue, float64(p.records), dst)
			a := 0.0
			if p.oldest > 0 {
				a = time.Since(time.UnixMilli(p.oldest)).Seconds()
			}
			ch <- prometheus.MustNewConstMetric(age, prometheus.GaugeValue, a, dst)
		}
	}}} {
		if err := reg.Register(c); err != nil {
			return err
		}
	}
	return nil
}

// Register adds the replicator's metrics to reg (once).
func (r *Replicator) Register(reg prometheus.Registerer) error { return r.m.register(reg) }

type collectorFunc struct {
	descs   []*prometheus.Desc
	collect func(chan<- prometheus.Metric)
}

func (c collectorFunc) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range c.descs {
		ch <- d
	}
}

func (c collectorFunc) Collect(ch chan<- prometheus.Metric) { c.collect(ch) }

func (m *metrics) applied(source, dest string, r applyResponse, lat []float64) {
	m.appliedC.WithLabelValues(source, dest, "applied").Add(float64(r.Applied))
	m.appliedC.WithLabelValues(source, dest, "stale").Add(float64(r.Stale))
	m.mu.Lock()
	m.counts[[3]string{source, dest, "applied"}] += int64(r.Applied)
	m.counts[[3]string{source, dest, "stale"}] += int64(r.Stale)
	m.mu.Unlock()
	h := m.latency.WithLabelValues(source, dest)
	for _, s := range lat {
		h.Observe(max(s, 0))
	}
}

func (m *metrics) shipped(dest string, n int, d time.Duration) {
	m.shippedC.WithLabelValues(dest).Add(float64(n))
	m.shipDur.WithLabelValues(dest).Observe(d.Seconds())
}

func (m *metrics) setBacklog(table, dest string, records, oldest int64, now time.Time) {
	m.mu.Lock()
	m.backlog[[2]string{table, dest}] = lagPoint{records: records, oldest: oldest, at: now}
	m.mu.Unlock()
}

// lags sums the last backlog of each link by destination (links not
// shipped from this process for a minute are forgotten).
func (m *metrics) lags() map[string]lagPoint {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]lagPoint{}
	for k, p := range m.backlog {
		if time.Since(p.at) > time.Minute {
			delete(m.backlog, k)
			continue
		}
		o := out[k[1]]
		o.records += p.records
		if p.oldest > 0 && (o.oldest == 0 || p.oldest < o.oldest) {
			o.oldest = p.oldest
		}
		out[k[1]] = o
	}
	return out
}

// Latency returns the replication latency histogram (tests, tools).
func (r *Replicator) Latency() *prometheus.HistogramVec { return r.m.latency }

// AppliedCount returns the versions received in dest from source with
// result "applied" or "stale" since the start (tests, tools).
func (r *Replicator) AppliedCount(source, dest, result string) float64 {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	return float64(r.m.counts[[3]string{source, dest, result}])
}
