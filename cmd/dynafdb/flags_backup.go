package main

import (
	"flag"
	"time"

	"github.com/qneyrat/dynafdb/internal/backup"
)

// Backups and point-in-time recovery (package backup):
//
//	-backup-latest-lag      how far LatestRestorableDateTime is behind now (5 min, as DynamoDB;
//	                        lower it only to test restores without waiting)
//	-backup-compact-every   how far the PITR base may lag the recovery window before a compaction (1 h)
//	-backup-maintain-every  period of the maintenance job (1 min)
//	-backup-cut-margin      bound on the disorder of journal record times (1 min; above the retry budget plus clock skew)
var backupFlags struct {
	latestLag, compactEvery, maintainEvery, cutMargin time.Duration
}

func init() {
	flag.DurationVar(&backupFlags.latestLag, "backup-latest-lag", backup.DefaultLatestLag, "how far LatestRestorableDateTime is behind now")
	flag.DurationVar(&backupFlags.compactEvery, "backup-compact-every", backup.DefaultCompactEvery, "how far the PITR base may lag the recovery window before a compaction")
	flag.DurationVar(&backupFlags.maintainEvery, "backup-maintain-every", backup.DefaultMaintainEvery, "period of the backup maintenance job")
	flag.DurationVar(&backupFlags.cutMargin, "backup-cut-margin", backup.DefaultCutMargin, "bound on the disorder of journal record times (above the FDB retry budget plus clock skew)")
}

func backupConfig() backup.Config {
	return backup.Config{LatestLag: backupFlags.latestLag, CompactEvery: backupFlags.compactEvery,
		MaintainEvery: backupFlags.maintainEvery, CutMargin: backupFlags.cutMargin}
}
