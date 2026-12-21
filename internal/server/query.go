package server

import (
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Query (package engine). TypedPrecheck: DynamoDB checks TableName, the
// table's existence, Limit and IndexName before it rejects an invalid
// attribute value (engine.PrecheckQuery).
func init() {
	RegisterFeature(Feature{Name: "query", Order: OrderQuery, Setup: func(s *Server) error {
		s.Handle("Query", protocol.TypedPrecheck(s.Engine.PrecheckQuery, s.Engine.Query))
		return nil
	}})
}
