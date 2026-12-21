package server

import (
	"github.com/qneyrat/dynafdb/internal/index"
)

// Secondary indexes (package index): the LSI/GSI maintenance hook and key
// validation of written items, online GSI creation (backfill job) and
// deletion (DELETING, then drop job). Query and Scan on an index are
// served by package engine (query.go, scan.go: engine.ScanIndex).
func init() {
	RegisterFeature(Feature{Name: "indexes", Order: OrderIndexes, Setup: func(s *Server) error {
		s.Engine.AddHook(index.Hook{})
		m := &index.Manager{Catalog: s.Catalog}
		s.Catalog.SetIndexHooks(m.CatalogHooks())
		m.Register(s.Jobs)
		return nil
	}})
}
