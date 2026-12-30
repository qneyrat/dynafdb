package server

import (
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// BatchGetItem and BatchWriteItem (package engine). TypedPrecheck: the counts
// of tables and requests come before an invalid attribute value.
func init() {
	RegisterFeature(Feature{Name: "batch", Order: OrderBatch, Setup: func(s *Server) error {
		s.Handle("BatchGetItem", protocol.TypedPrecheck(s.Engine.PrecheckBatchGet, s.Engine.BatchGetItem))
		s.Handle("BatchWriteItem", protocol.TypedPrecheck(s.Engine.PrecheckBatchWrite, s.Engine.BatchWriteItem))
		return nil
	}})
}
