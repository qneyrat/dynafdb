package server

import (
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Scan (package engine), parallel scan included. TypedPrecheck: TableName,
// the table, IndexName, ConsistentRead on a GSI and Limit come before an
// invalid attribute value (engine.PrecheckScan).
func init() {
	RegisterFeature(Feature{Name: "scan", Order: OrderQuery, Setup: func(s *Server) error {
		s.Handle("Scan", protocol.TypedPrecheck(s.Engine.PrecheckScan, s.Engine.Scan))
		return nil
	}})
}
