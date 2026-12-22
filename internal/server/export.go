package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/export"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// OrderExport places the export feature after backups (it reads table
// states through the backup service).
const OrderExport = 76

// S3 exports and imports (package export): ExportTableToPointInTime,
// DescribeExport, ListExports, ImportTable, DescribeImport, ListImports and
// their jobs. Nothing dials S3 before the first export or import.
func init() {
	RegisterFeature(Feature{Name: "export", Order: OrderExport, Setup: func(s *Server) error {
		svc, err := export.New(context.Background(), s.Engine, s.backup, s.Config.Export)
		if err != nil {
			return err
		}
		s.export = svc
		s.Handle("ExportTableToPointInTime", protocol.Typed(svc.ExportTableToPointInTime))
		s.Handle("DescribeExport", protocol.Typed(svc.DescribeExport))
		s.Handle("ListExports", protocol.Typed(svc.ListExports))
		s.Handle("ImportTable", protocol.Typed(svc.ImportTable))
		s.Handle("DescribeImport", protocol.Typed(svc.DescribeImport))
		s.Handle("ListImports", protocol.Typed(svc.ListImports))
		svc.Register(s.Jobs)
		return nil
	}})
}

// Export returns the export and import service.
func (s *Server) Export() *export.Service { return s.export }
