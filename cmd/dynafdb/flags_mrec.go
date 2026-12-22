package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/qneyrat/dynafdb/internal/mrec"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Replication of MREC (EVENTUAL) and 2017 global tables between the
// regions of the group (package mrec, P6; only with -peer-regions):
//
//	-mrec=true|false            replicate the items (default true; false: the
//	                            control plane alone, nothing replicated, as
//	                            before the replicator, said in DescribeTable)
//	-mrec-tombstone-horizon d   age after which a deletion's tombstone is
//	                            collected (24h): above the longest outage of
//	                            a region, see internal/mrec/doc.go
//	-mrec-lease d               lease of a replication link (10s)
//	-mrec-audit                 also record every local write (verification
//	                            tools only: test/mrec; grows with the writes)
//
// Every process stamps the writes of the region's global tables (API
// role); the links are shipped by the worker role, one process per link
// (lease).
var mrecFlags struct {
	on      bool
	horizon time.Duration
	lease   time.Duration
	audit   bool
}

func init() {
	flag.BoolVar(&mrecFlags.on, "mrec", true, "global tables: replicate the items of MREC and 2017 tables between the regions (with -peer-regions)")
	flag.DurationVar(&mrecFlags.horizon, "mrec-tombstone-horizon", 24*time.Hour, "global tables: age after which a deletion's tombstone is collected")
	flag.DurationVar(&mrecFlags.lease, "mrec-lease", 10*time.Second, "global tables: lease of a replication link")
	flag.BoolVar(&mrecFlags.audit, "mrec-audit", false, "global tables: record every local write (verification tools only)")
}

// newReplicator returns the MREC replicator of the region (nil with
// -mrec=false: globaltables then uses its empty backend).
func newReplicator(log *slog.Logger) *mrec.Replicator {
	if !mrecFlags.on {
		return nil
	}
	return mrec.New(mrec.Config{Logger: log, TombstoneHorizon: mrecFlags.horizon, Lease: mrecFlags.lease, Audit: mrecFlags.audit})
}

// runReplicator registers the replicator's metrics in the process
// registry (when metrics is the obs one) and runs its supervisor until ctx
// ends (worker role).
func runReplicator(ctx context.Context, log *slog.Logger, rep *mrec.Replicator, metrics protocol.Metrics, worker bool) func() {
	if rep == nil {
		return func() {}
	}
	if o, ok := metrics.(interface{ Registry() *prometheus.Registry }); ok {
		if err := rep.Register(o.Registry()); err != nil {
			log.Warn("mrec: metrics", "err", err)
		}
	}
	if !worker {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := rep.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("mrec: replicator", "err", err)
		}
	}()
	log.Info("mrec: replicator started", "tombstone-horizon", mrecFlags.horizon)
	return func() { <-done }
}
