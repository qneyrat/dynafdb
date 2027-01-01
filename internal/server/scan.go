package server

import (
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Scan (package engine), parallel scan included. TypedPrecheck: the service
// checks other members before it rejects an invalid attribute value
// (engine/request.go).
func init() {
	RegisterFeature(Feature{Name: "scan", Order: OrderQuery, Setup: func(s *Server) error {
		s.Handle("Scan", protocol.TypedPrecheck(engine.PrecheckScan, s.Engine.Scan))
		return nil
	}})
}
