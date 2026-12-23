package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// OrderBackup places the backup feature (its journal hook) after TTL and
// before streams.
const OrderBackup = 75

// Backups and point-in-time recovery (package backup): CreateBackup,
// DescribeBackup, ListBackups, DeleteBackup, RestoreTableFromBackup,
// UpdateContinuousBackups, DescribeContinuousBackups,
// RestoreTableToPointInTime; the journal hook; RestoreSummary and
// SSEDescription in DescribeTable; the copy, undo, restore, replay,
// compaction and maintenance jobs.
func init() {
	RegisterFeature(Feature{Name: "backup", Order: OrderBackup, Setup: func(s *Server) error {
		bc := s.Config.Backup
		if bc.Logger == nil { // the maintenance job's warnings go to the server's log
			bc.Logger = s.Config.Logger
		}
		svc, err := backup.New(context.Background(), s.Engine, bc)
		if err != nil {
			return err
		}
		s.backup = svc
		s.Engine.AddHook(svc.Hook())
		s.Catalog.AddDescribeHook(svc.DescribeHook())
		s.Catalog.SetDropGuard(svc.DropGuard())
		s.Handle("CreateBackup", protocol.Typed(svc.CreateBackup))
		s.Handle("DescribeBackup", protocol.Typed(svc.DescribeBackup))
		s.Handle("ListBackups", protocol.Typed(svc.ListBackups))
		s.Handle("DeleteBackup", protocol.Typed(svc.DeleteBackup))
		s.Handle("RestoreTableFromBackup", protocol.Typed(svc.RestoreTableFromBackup))
		s.Handle("UpdateContinuousBackups", protocol.Typed(svc.UpdateContinuousBackups))
		s.Handle("DescribeContinuousBackups", protocol.Typed(svc.DescribeContinuousBackups))
		s.Handle("RestoreTableToPointInTime", protocol.Typed(svc.RestoreTableToPointInTime))
		svc.Register(s.Jobs)
		return nil
	}})
}

// Backup returns the backup service (export reads consistent table states
// through it: backup.Service.MaterializeAt, ReadTableAt, ReadBackup). The
// pin of a MaterializeAt read has a lease (Config.Backup.ReadPinLease,
// renewed by each step): a read that makes no progress for that long
// fails with backup.ErrReadPinExpired.
func (s *Server) Backup() *backup.Service { return s.backup }
