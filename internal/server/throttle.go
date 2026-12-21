package server

import (
	"context"
	"sync"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// OrderThrottle sets up the throttling interceptor (no mutation hook).
const OrderThrottle = 90

var throttlers sync.Map // *Server → *throttle.Limiter

// Throttler returns the server's limiter, nil when throttling is off.
func (s *Server) Throttler() *throttle.Limiter {
	if v, ok := throttlers.Load(s); ok {
		return v.(*throttle.Limiter)
	}
	return nil
}

type ticketKey struct{}

// RCU/WCU throttling (package throttle), when Config.Throttle is set: an
// InterceptAdmit interceptor refuses single-item, Query, Scan and
// transaction requests whose table or GSI is out of capacity, hands batch
// requests a capacity.Gate (the engine moves what it refuses to
// Unprocessed), and debits what each request really consumed
// (Call.Capacity). A CreateTable, UpdateTable or DeleteTable served here
// reloads the table's limits at once.
func init() {
	RegisterFeature(Feature{Name: "throttle", Order: OrderThrottle, Setup: func(s *Server) error {
		cfg := s.Config.Throttle
		if cfg == nil {
			return nil
		}
		c := *cfg
		if c.Logger == nil {
			c.Logger = s.Config.Logger
		}
		lim := throttle.New(s.Catalog, c)
		throttlers.Store(s, lim)
		lim.Start()
		s.Intercept(Interceptor{Name: "throttle", Order: InterceptAdmit,
			Before: func(ctx context.Context, call *Call) (context.Context, error) {
				tk, err := lim.Admit(ctx, call.Operation, call.Tables(), call.Index(), call.Request.Body)
				if err != nil || tk == nil {
					return nil, err
				}
				ctx = context.WithValue(ctx, ticketKey{}, tk)
				if call.Operation == "BatchGetItem" || call.Operation == "BatchWriteItem" {
					ctx = capacity.WithGate(ctx, tk)
				}
				return ctx, nil
			},
			After: func(ctx context.Context, call *Call) {
				tk, _ := ctx.Value(ticketKey{}).(*throttle.Ticket)
				lim.Settle(tk, call.Capacity.Usage())
				switch call.Operation {
				case "CreateTable", "UpdateTable", "DeleteTable":
					if call.Err == nil {
						for _, name := range call.Tables() {
							lim.Refresh(ctx, name)
						}
					}
				}
			}})
		return nil
	}})
}
