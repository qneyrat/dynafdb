package server

import (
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
		s.Handle("TagResource", protocol.Typed(c.TagResource))
		s.Handle("UntagResource", protocol.Typed(c.UntagResource))
		s.Handle("ListTagsOfResource", protocol.Typed(c.ListTagsOfResource))
		s.Handle("DescribeLimits", protocol.Typed(c.DescribeLimits))
		s.Handle("DescribeEndpoints", protocol.Typed(c.DescribeEndpoints))
		s.Jobs.Register(catalog.KindDropTable, c.DropTableHandler())
		return nil
	}})
}
