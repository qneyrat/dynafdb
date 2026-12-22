package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// cellBinder is implemented by a globaltables.Replicator that works in the
// region's own cell (mrec.Replicator).
type cellBinder interface {
	BindCell(svc *globaltables.Service, cat *catalog.Catalog, eng *engine.Engine, lim *throttle.Limiter) error
}

// OrderGlobalTables places the global tables feature after the others (it
// only adds handlers, catalog hooks and an interceptor).
const OrderGlobalTables = 95

// InterceptGlobalTables is the order of the global tables admission
// interceptor: after the observers, before throttling.
const InterceptGlobalTables = 15

// Global tables (package globaltables, P6): the eight operations
// CreateGlobalTable, UpdateGlobalTable, DescribeGlobalTable,
// ListGlobalTables, DescribeGlobalTableSettings, UpdateGlobalTableSettings,
// DescribeTableReplicaAutoScaling, UpdateTableReplicaAutoScaling, and, in
// the catalog, UpdateTable ReplicaUpdates / MultiRegionConsistency /
// GlobalTableWitnessUpdates / DisassociationProtectionEnabled and the
// global members of DescribeTable.
//
// Without Config.GlobalTables (the default mode, decision D15) the eight
// operations answer exactly what unimplemented.go answered before: 400
// UnknownOperationException, before the body is decoded (DynamoDB Local
// answers that whatever the body); no catalog hook, no interceptor.
func init() {
	RegisterFeature(Feature{Name: "globaltables", Order: OrderGlobalTables, Setup: func(s *Server) error {
		b := s.Config.GlobalTables
		if b == nil || b.Service == nil {
			for _, op := range globaltables.OperationNames() {
				s.Handle(op, func(context.Context, *protocol.Request) (any, error) { return nil, unimplementedError() })
			}
			return nil
		}
		at, err := b.Service.Attach(b.Role, s.Catalog, s.Jobs)
		if err != nil {
			return err
		}
		for _, op := range globaltables.OperationNames() {
			s.Handle(op, at.Handlers[op])
		}
		// The MREC replicator (package mrec) stamps the writes of the
		// region's own cell and serves its inter-region operations.
		if cb, ok := b.Service.Config().Replicator.(cellBinder); ok && b.Role == globaltables.Regional {
			if err := cb.BindCell(b.Service, s.Catalog, s.Engine, s.Throttler()); err != nil {
				return err
			}
		}
		s.Intercept(Interceptor{Name: "globaltables", Order: InterceptGlobalTables, Before: func(ctx context.Context, c *Call) (context.Context, error) {
			var body []byte
			if c.Request != nil {
				body = c.Request.Body
			}
			return nil, at.Admit(ctx, c.Operation, c.Tables(), body)
		}})
		return nil
	}})
}
