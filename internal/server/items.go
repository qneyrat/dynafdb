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
		s.Handle("PutItem", protocol.TypedPrecheck(itemPrecheck[api.PutItemInput], e.PutItem))
		s.Handle("GetItem", protocol.TypedPrecheck(itemPrecheck[api.GetItemInput], e.GetItem))
		s.Handle("UpdateItem", protocol.TypedPrecheck(itemPrecheck[api.UpdateItemInput], e.UpdateItem))
		s.Handle("DeleteItem", protocol.TypedPrecheck(itemPrecheck[api.DeleteItemInput], e.DeleteItem))
		s.Jobs.Register(engine.KindMarkerGC, e.MarkerGCHandler())
		s.Jobs.Schedule(jobs.Schedule{Kind: engine.KindMarkerGC, Every: engine.MarkerGCEvery})
		return nil
	}})
}

func itemPrecheck[In any](in *In, invalid error) error { return engine.PrecheckItem(in, invalid) }
