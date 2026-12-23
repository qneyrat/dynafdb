package obs

import (
	"context"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Handler serves the admin endpoints:
//
//	/metrics        Prometheus exposition of the registry
//	/healthz        200 "ok" while the process runs (liveness)
//	/readyz         200 "ok", or 503 with the reason (FDB unreachable,
//	                catalog unreadable, draining): readiness
//	/debug/pprof/   with Config.Pprof only: the net/http/pprof handlers,
//	                except cmdline (404):
//	                the command line carries secrets passed as flags
//
// The listener has no authentication: bind it to loopback, or restrict it
// (cmd/dynafdb defaults -admin-listen to 127.0.0.1:9100). ready may be nil
// (readyz then answers like healthz).
func (o *Obs) Handler(ready *Readiness) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.InstrumentMetricHandler(o.reg,
		promhttp.HandlerFor(o.reg, promhttp.HandlerOpts{Registry: o.reg, ErrorHandling: promhttp.ContinueOnError})))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	if ready != nil {
		// Evaluated on scrape (the check is cached 1 s and bounded by its
		// timeout), so it is right even when nothing probes /readyz.
		o.registerFuncs("ready", prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "ready",
			Help: "1 when the readiness check passes (FDB reachable, catalog readable, not draining), else 0."},
			func() float64 {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return b2f(ready.Check(ctx) == nil)
			}))
	}
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if ready != nil {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			if err := ready.Check(ctx); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("not ready: " + err.Error() + "\n"))
				return
			}
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	if !o.cfg.Pprof {
		return mux
	}
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	// Not pprof.Cmdline: os.Args holds -s3-secret-key and the like. The
	// index still lists it; pprof.Index would answer "Unknown profile",
	// this says why.
	mux.HandleFunc("/debug/pprof/cmdline", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "cmdline is not served: the command line may carry secrets", http.StatusNotFound)
	})
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
