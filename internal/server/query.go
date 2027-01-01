package server

import (
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Query (package engine). TypedPrecheck: the service checks other members
// before it rejects an invalid attribute value (engine/request.go).
func init() {
	RegisterFeature(Feature{Name: "query", Order: OrderQuery, Setup: func(s *Server) error {
		s.Handle("Query", protocol.TypedPrecheck(engine.PrecheckQuery, s.Engine.Query))
		return nil
	}})
}
