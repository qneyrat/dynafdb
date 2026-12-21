package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Single-item operations (package engine). They use TypedPrecheck: DynamoDB
// checks TableName, the table's existence and ReturnValues before it
// rejects an invalid attribute value (protocol/testdata/local_av_precedence.json).
func init() {
	RegisterFeature(Feature{Name: "items", Order: OrderItems, Setup: func(s *Server) error {
		e := s.Engine
		s.Handle("PutItem", protocol.TypedPrecheck(func(ctx context.Context, in *api.PutItemInput) error {
			return s.itemPrecheck(ctx, "PutItem", in.TableName, in.ReturnValues, in)
		}, e.PutItem))
		s.Handle("GetItem", protocol.TypedPrecheck(func(ctx context.Context, in *api.GetItemInput) error {
			return s.itemPrecheck(ctx, "GetItem", in.TableName, nil, in)
		}, e.GetItem))
		s.Handle("UpdateItem", protocol.TypedPrecheck(func(ctx context.Context, in *api.UpdateItemInput) error {
			return s.itemPrecheck(ctx, "UpdateItem", in.TableName, in.ReturnValues, in)
		}, e.UpdateItem))
		s.Handle("DeleteItem", protocol.TypedPrecheck(func(ctx context.Context, in *api.DeleteItemInput) error {
			return s.itemPrecheck(ctx, "DeleteItem", in.TableName, in.ReturnValues, in)
		}, e.DeleteItem))
		s.Jobs.Register(engine.KindMarkerGC, e.MarkerGCHandler())
		s.Jobs.Schedule(jobs.Schedule{Kind: engine.KindMarkerGC, Every: engine.MarkerGCEvery})
		return nil
	}})
}

// itemPrecheck is the pre-check of TypedPrecheck for single-table item
// operations: TableName, table existence, ReturnValues, then
// engine.PrecheckItem (mixed parameters, placeholder maps).
func (s *Server) itemPrecheck(ctx context.Context, op string, table *string, rv *api.ReturnValue, in any) error {
	if _, err := s.Engine.TableForRequest(ctx, table); err != nil {
		return err
	}
	if rv != nil {
		if err := engine.CheckReturnValues(op, rv); err != nil {
			return err
		}
	}
	return engine.PrecheckItem(in)
}
