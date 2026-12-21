package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/ttl"
)

// Time to live (package ttl): UpdateTimeToLive, DescribeTimeToLive, the TTL
// index hook, the backfill of existing items and the periodic sweep that
// deletes expired items (Config.TTLSweepEvery).
func init() {
	RegisterFeature(Feature{Name: "ttl", Order: OrderTTL, Setup: func(s *Server) error {
		svc, err := ttl.New(context.Background(), s.Engine, ttl.Config{SweepEvery: s.Config.TTLSweepEvery, Logger: s.Config.Logger})
		if err != nil {
			return err
		}
		s.Engine.AddHook(svc.Hook())
		s.Handle("UpdateTimeToLive", protocol.Typed(svc.UpdateTimeToLive))
		s.Handle("DescribeTimeToLive", protocol.Typed(svc.DescribeTimeToLive))
		s.Jobs.Register(ttl.KindBackfill, svc.BackfillHandler())
		s.Jobs.Register(ttl.KindSweep, svc.SweepHandler())
		s.Jobs.Schedule(svc.SweepSchedule())
		return nil
	}})
}
