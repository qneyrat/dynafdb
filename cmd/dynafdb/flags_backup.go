package main

import (
	"flag"
	"fmt"
	"log/slog"
	"time"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// Backups and point-in-time recovery (package backup):
//
//	-backup-latest-lag      how far LatestRestorableDateTime is behind now (5 min, as DynamoDB;
//	                        at least the cut margin; lower it only to test restores without waiting)
//	-backup-compact-every   how far the PITR base may lag the recovery window before a compaction (1 h)
//	-backup-maintain-every  period of the maintenance job (1 min)
//	-backup-cut-margin      bound on the disorder of journal record times (1 min; above the retry budget plus clock skew)
//	-backup-read-pin-lease  how long the pin of an export's MaterializeAt read lives without
//	                        progress before maintenance removes it (5 min; each step renews it)
//
// The PITR cut (internal/backup/doc.go) assumes that no write commits more
// than -backup-cut-margin after its record time (the request time, taken
// before the retry loop). A write retries for at most -fdb-retry-budget,
// and its last attempt, started before the budget ends, lives at most
// fdbx.TxTimeoutMillis (5 s); the clocks of the API processes differ by
// up to cutMarginSkew. The margin must cover the sum (cutMarginFloor):
// left at its default, it is raised to the floor (with a warning: the cut
// scans 2 × margin of journal per shard); set explicitly below it, startup
// fails. Every process of a cell must use the same margin and budget.
//
// -backup-latest-lag must be at least the margin: a time later than
// now - margin has no stable cut yet (a write requested before it may
// still commit), so two restores or incremental exports of it could
// differ. Left at its default (5 min) below the margin (a retry budget
// above 4m50s), it is raised to the margin with a warning; set explicitly
// below it, startup only warns (the scenarios of test/backup and
// test/export set 3s to restore without waiting).
var backupFlags struct {
	latestLag, compactEvery, maintainEvery, cutMargin, readPinLease time.Duration
}

// cutMarginSkew is the clock skew between API processes that the cut
// margin allows for (NTP keeps them within milliseconds).
const cutMarginSkew = 5 * time.Second

func init() {
	flag.DurationVar(&backupFlags.latestLag, "backup-latest-lag", backup.DefaultLatestLag, "how far LatestRestorableDateTime is behind now (at least -backup-cut-margin; lower only in tests)")
	flag.DurationVar(&backupFlags.compactEvery, "backup-compact-every", backup.DefaultCompactEvery, "how far the PITR base may lag the recovery window before a compaction")
	flag.DurationVar(&backupFlags.maintainEvery, "backup-maintain-every", backup.DefaultMaintainEvery, "period of the backup maintenance job")
	flag.DurationVar(&backupFlags.readPinLease, "backup-read-pin-lease", backup.DefaultReadPinLease, "how long the pin of a MaterializeAt read (exports) lives without progress before the maintenance job removes it")
	flag.DurationVar(&backupFlags.cutMargin, "backup-cut-margin", backup.DefaultCutMargin, "bound on the disorder of journal record times (at least -fdb-retry-budget + 10s: the last transaction attempt and clock skew)")
}

// cutMarginFloor is the smallest cut margin consistent with a retry budget.
func cutMarginFloor(budget time.Duration) time.Duration {
	return budget + fdbx.TxTimeoutMillis*time.Millisecond + cutMarginSkew
}

// cutMargin returns the effective cut margin: margin, or the floor of the
// budget when margin is lower and was not set explicitly.
func cutMargin(margin, budget time.Duration, explicit bool) (time.Duration, error) {
	floor := cutMarginFloor(budget)
	if margin >= floor {
		return margin, nil
	}
	if explicit {
		return 0, fmt.Errorf("-backup-cut-margin %v is below -fdb-retry-budget + %v (%v): a write committed that late after its record time could be cut on the wrong side of a restore time; raise it", margin, floor-budget, floor)
	}
	return floor, nil
}

// latestLag returns the effective latest lag: lag, or margin when lag is
// lower and was not set explicitly; short reports a lag left below the
// margin (explicit: a test setting).
func latestLag(lag, margin time.Duration, explicit bool) (eff time.Duration, short bool) {
	switch {
	case lag >= margin:
		return lag, false
	case explicit:
		return lag, true
	default:
		return margin, false
	}
}

// resolveBackupFlags checks the cut margin against the retry budget and
// the latest lag against the margin; run calls it right after flag.Parse.
func resolveBackupFlags(log *slog.Logger) error {
	m, err := cutMargin(backupFlags.cutMargin, fdbx.DefaultRetryBudget, flagSet("backup-cut-margin"))
	if err != nil {
		return err
	}
	if m != backupFlags.cutMargin {
		log.Warn("-backup-cut-margin raised to cover -fdb-retry-budget", "from", backupFlags.cutMargin, "to", m, "fdb-retry-budget", fdbx.DefaultRetryBudget)
	}
	backupFlags.cutMargin = m
	lag, short := latestLag(backupFlags.latestLag, m, flagSet("backup-latest-lag"))
	switch {
	case short:
		log.Warn("-backup-latest-lag is below -backup-cut-margin: a restore or incremental export of a time less than the margin ago may miss a write still committing, and differ from a later one of the same time (test settings only)",
			"backup-latest-lag", lag, "backup-cut-margin", m)
	case lag != backupFlags.latestLag:
		log.Warn("-backup-latest-lag raised to -backup-cut-margin", "from", backupFlags.latestLag, "to", lag)
	}
	backupFlags.latestLag = lag
	return nil
}

func backupConfig() backup.Config {
	return backup.Config{LatestLag: backupFlags.latestLag, CompactEvery: backupFlags.compactEvery,
		MaintainEvery: backupFlags.maintainEvery, CutMargin: backupFlags.cutMargin, ReadPinLease: backupFlags.readPinLease}
}
