package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// The control plane: tables, tags, limits and endpoints (package catalog).
func init() {
	RegisterFeature(Feature{Name: "control", Order: OrderControl, Setup: func(s *Server) error {
		c := s.Catalog
		s.Handle("CreateTable", protocol.Typed(c.CreateTable))
		s.Handle("DescribeTable", protocol.Typed(c.DescribeTable))
		s.Handle("UpdateTable", protocol.Typed(c.UpdateTable))
		s.Handle("DeleteTable", protocol.Typed(c.DeleteTable))
		s.Handle("ListTables", protocol.Typed(c.ListTables))
		s.Handle("TagResource", noBody(protocol.Typed(c.TagResource)))
		s.Handle("UntagResource", noBody(protocol.Typed(c.UntagResource)))
		s.Handle("ListTagsOfResource", protocol.Typed(c.ListTagsOfResource))
		s.Handle("DescribeLimits", protocol.Typed(c.DescribeLimits))
		s.Handle("DescribeEndpoints", protocol.Typed(c.DescribeEndpoints))
		s.Jobs.Register(catalog.KindDropTable, c.DropTableHandler())
		return nil
	}})
}

// noBody answers a success with an empty body: DynamoDB does so for the
// operations whose model has no output (Alternator suite,
// test_manual_requests.py, test_tags_return_empty_body).
func noBody(h protocol.Handler) protocol.Handler {
	return func(ctx context.Context, req *protocol.Request) (any, error) {
		if _, err := h(ctx, req); err != nil {
			return nil, err
		}
		return []byte{}, nil
	}
}
