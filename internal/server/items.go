package server

import (
	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Single-item operations (package engine). They use TypedPrecheck: the
// service makes other checks, but not the table lookup, before it rejects an
// invalid attribute value (engine/request.go).
func init() {
	RegisterFeature(Feature{Name: "items", Order: OrderItems, Setup: func(s *Server) error {
		e := s.Engine
		pre := e.PrecheckItem
		s.Handle("PutItem", protocol.TypedPrecheck(itemPrecheck[api.PutItemInput](pre), e.PutItem))
		s.Handle("GetItem", protocol.TypedPrecheck(itemPrecheck[api.GetItemInput](pre), e.GetItem))
		s.Handle("UpdateItem", protocol.TypedPrecheck(itemPrecheck[api.UpdateItemInput](pre), e.UpdateItem))
		s.Handle("DeleteItem", protocol.TypedPrecheck(itemPrecheck[api.DeleteItemInput](pre), e.DeleteItem))
		s.Jobs.Register(engine.KindMarkerGC, e.MarkerGCHandler())
		s.Jobs.Schedule(jobs.Schedule{Kind: engine.KindMarkerGC, Every: engine.MarkerGCEvery})
		return nil
	}})
}

func itemPrecheck[In any](pre func(in any, invalid error) error) func(*In, error) error {
	return func(in *In, invalid error) error { return pre(in, invalid) }
}
