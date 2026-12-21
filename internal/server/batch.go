package server

import (
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// BatchGetItem and BatchWriteItem (package engine).
func init() {
	RegisterFeature(Feature{Name: "batch", Order: OrderBatch, Setup: func(s *Server) error {
		s.Handle("BatchGetItem", protocol.Typed(s.Engine.BatchGetItem))
		s.Handle("BatchWriteItem", protocol.Typed(s.Engine.BatchWriteItem))
		return nil
	}})
}
