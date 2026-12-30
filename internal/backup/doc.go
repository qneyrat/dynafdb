// Package backup implements DynamoDB on-demand backups, point-in-time
// recovery (PITR) and restores into a new table: CreateBackup,
// DescribeBackup, ListBackups, DeleteBackup, RestoreTableFromBackup,
// UpdateContinuousBackups, DescribeContinuousBackups and
// RestoreTableToPointInTime (decision Q4, option b: a logical journal per
// table, measured against fdbbackup/fdbrestore in docs/00-decisions.md).
//
// # Wiring
//
//	svc, _ := backup.New(ctx, engine, backup.Config{})
//	engine.AddHook(svc.Hook())                 // the journal
//	catalog.AddDescribeHook(svc.DescribeHook()) // RestoreSummary, SSEDescription
//	svc.Register(registry)                      // jobs and the maintenance schedule
//
// internal/server/backup.go does this and registers the eight operations;
// server.Config.Backup carries the Config (cmd/dynafdb/flags_backup.go).
//
// # Storage
//
// Everything lives in the cell's "backups" directory (layout.go), never in
// the table's key space: DeleteTable (one ClearRange of the table prefix)
// leaves backups, the journal and the PITR state alone, and a backup
// outlives its table.
//
//   - Images (store.go): the items of a table at one point, laid out exactly
//     like a table's item space (keys.ItemKey) after the image prefix, so
//     engine.ScanItems reads them. A backup is an image, so is a PITR base.
//     Store is the interface (idempotent puts and deletes by key, scan,
//     stats, drop); FDBStore implements it, plus transactional variants
//     (PutTx, DeleteTx, ScanTx) the jobs use so that a step's work and its
//     progress commit together. An S3 store for export and import
//     implements Store with deterministic object names.
//   - The journal: one record per item change of a table whose journal is
//     on, written by the mutation hook in the write's transaction, under
//     ('l', tableID, shard, versionstamp, chunk) with SetVersionstampedKey.
//     shard = Hash32(partition key) % 16: an item's records stay in commit
//     order in one shard, replays run shard by shard, and there is no single
//     hot range. A record holds the key, the new item (none for a delete),
//     the request time, and the old item while an on-demand backup of the
//     table is being taken. User versions come from a counter in
//     Tx.Scratch, not Tx.NextRecordIndex (stream sequence numbers stay as
//     they were).
//   - The journal is on when the descriptor says so (Table.Ext["backup"]:
//     PITR, Captures). Every write reads the descriptor with a read
//     conflict, so a write racing with the change that turns it on retries
//     and is journaled: the change's commit is an exact boundary.
//
// # On-demand backup: copy, then undo
//
// CreateBackup, in one transaction: backup metadata (CREATING), the
// capture added to Ext (journal on, with old images), the capture start
// versionstamp (SetVersionstampedValue), and the job KindBackupCopy (one
// task per segment of the item space). The copy reads each range at its
// own version (snapshot reads, StepItems items per step): a fuzzy copy.
// Its last step records the capture end versionstamp and starts
// KindBackupUndo: per shard, the journal records between start and end
// are walked newest first and each one's old image put back into the
// image (or the item removed). Per key, the last one applied is the old
// image of the first change after the start: the item as it was at the
// CreateBackup commit, whatever version the copy read it at. The backup is
// then AVAILABLE, exactly the table at that commit (no later write), and
// the capture ends. BackupCreationDateTime is the request time.
//
// Old images can take a TransactWriteItems past FoundationDB's 10 MB (30
// deletes of 380 KB items: a request of a few KB). When its transaction
// fails with transaction_too_large, package txn calls
// engine.PrepareLargeWrite: the journal hook (PrepareLargeWrite, journal.go)
// writes, in transactions of its own (2 MB of items each), one record per
// existing target item holding it unchanged (new and old image the current
// item), and the write runs once more without the old images of those
// keys, unless its descriptor shows a capture those records did not see.
// The undo skips records without an old image: the oldest record of a key
// after the capture start always has one. Replayed, such a record changes
// nothing; the change sets of ChangesTx leave it out. A write whose rerun
// is still too large answers ValidationException (package txn).
//
// A table deleted while its backup is copied keeps its data: the catalog's
// drop guard (DropGuard, catalog.SetDropGuard) leaves it DELETING
// (invisible to the data plane, its name taken) while its descriptor has a
// capture, and the end of the last capture drops it. The backup completes
// with the table as it was at the request, as on DynamoDB, where a backup
// is not lost when its table is deleted.
//
// # Point-in-time recovery: base, journal, cut
//
// UpdateContinuousBackups(enabled) turns the journal on (Ext.PITR), writes
// the PITR state and starts KindBaseCopy: the base image, a fuzzy copy
// made after the journal started. The base is named after the enable's
// read version (unique per enable: a disable may drop the state, and the
// base copy job of an earlier enable must not complete the new base), and
// that version is PITR.LogStart: the descriptor is read with a conflict,
// so the journal did not change state between it and the commit. Records
// before LogStart belong to an earlier period (an on-demand backup, a
// move, an earlier enable: the maintenance job clears them only on tables
// without PITR) with unjournaled changes after them; replays, compactions
// and materializations read the journal from LogStart, and a compaction
// clears the records before it without applying them. A PITR state
// enabled by a version without LogStart (zero: the whole journal) gets
// one from the maintenance job (maintain.go, markStart), once no restore
// or read pins it and no compaction runs: the cut of EnabledMs -
// CutMargin, a bound on its enable's commit. Until then its replays and
// compactions read the whole journal, as before (stale records applied);
// after it, stale records created within CutMargin of the enable are
// still applied, and those a compaction already folded into the base stay
// there. When the copy ends, its end versionstamp is recorded and
// EarliestRestorableDateTime is that time (not the enable time: before,
// nothing can be restored). The copy's job is PITR.BaseJob: when it fails
// the maintenance job starts a new copy (failure.go).
// LatestRestorableDateTime is now - Config.LatestLag (5 minutes).
//
// A restore at time T is a version cut (cut.go): the smallest versionstamp
// of a journal record created after T, over all shards (or the read
// version at the request). The state restored is the table at one commit
// version: a TransactWriteItems is restored whole or not at all. Record
// times are request times, taken before the retry loop and on several
// API processes: a bisection per shard finds a record created before
// T - 2 * CutMargin, every record before it was created before T, and a
// forward scan from there meets the first record created after T.
// Config.CutMargin must exceed the FDB retry budget, plus the life of a
// transaction's last attempt (fdbx.TxTimeoutMillis, 5 s), plus the clock
// skew; Config.LatestLag must be at least CutMargin (a time after
// now - CutMargin has no stable cut yet: a write requested before it may
// still commit). New checks neither (tests use short values with a fake
// clock); cmd/dynafdb does (flags_backup.go): it refuses an explicit
// margin below the retry budget + 10 s and raises a default one to it, and
// raises a default lag to the margin (an explicit lower lag only warns).
// The cut is never before the base's end.
//
// The restore copies the base into the target (KindRestore), then replays
// the journal records before the cut, oldest first, shard by shard
// (KindReplay): per key, the newest record before the cut wins. Replaying
// full images is idempotent, so the fuzzy base (copied over versions after
// the journal started) ends exact. The cut is pinned in the PITR state
// while the restore reads the base and the journal.
//
// Retention: the maintenance job (KindMaintain, every MaintainEvery) starts
// a compaction (KindCompact) when the base lags the start of the window
// (now - RecoveryPeriodInDays) by more than CompactEvery and no restore is
// pinned and no on-demand backup (or move) of the table is being taken
// (its undo reads the records a compaction clears; a capture started
// later is after the compaction's cut): the records before the window
// start's cut are applied to the base and cleared, shard by shard, and EarliestRestorableDateTime moves
// there (at the start of the compaction). A point-in-time restore asked
// during a compaction waits for it (PITR.Waiting). The same job drops the
// base, journal and state of a disabled PITR or a dropped table (once no
// restore reads them) and clears the journal of tables without PITR whose
// on-demand backups are done. One pass runs at a time: the schedule is
// jobs.Schedule.Single (no job enqueued while the last one is pending),
// and a maintenance job that starts while another one's pass is
// unfinished (its job pending: enqueued by hand, or by a runner of an
// earlier version) ends at once, so that passes do not pile up behind a
// stuck one (TestMaintainOnePassAtATime, TestMaintainScheduleSingle).
//
// MaterializeAt (read.go) builds a table's state at T into a new image in
// this process (base copied, journal replayed), ReadTableAt iterates it,
// ReadBackup iterates a backup: the entry points of
// ExportTableToPointInTime. MaterializeAt's pin ("read-...") has a lease
// (Config.ReadPinLease, 5 minutes) that each of its steps checks and
// renews: the maintenance pass removes a pin whose process died, and a
// read whose pin was removed fails (ErrReadPinExpired) instead of reading
// a base a compaction moved (TestReadPinLease).
//
// The same with jobs (materialize.go, used by package export): PrepareCut
// computes the cut of a time (or the read version), PinTx pins it under a
// name until UnpinTx, MaterializeTx builds the state at the cut into an
// image (KindMaterializeBase per segment, then KindMaterializeLog per
// shard) and ChangesTx builds, per key changed between two cuts, its last
// change (DecodeChange); each enqueues a given job (Next) in the
// transaction that ends it, or Next.Fail in the one that fails one of its
// jobs (jobs.Handler.OnFail), and stops once its pin is removed (the
// caller gave up and dropped the image). FDBStore.GetTx reads one item
// of an image. PrepareCut takes a time up to LatestRestorableDateTime, as
// the restores.
//
// # Restores
//
// RestoreTableFromBackup and RestoreTableToPointInTime build the target's
// descriptor from the backup's (or the source's) and the overrides
// (BillingModeOverride, ProvisionedThroughputOverride,
// OnDemandThroughputOverride, Global/LocalSecondaryIndexOverride: each
// entry must be one of the source's indexes, unchanged but for its
// throughput; an empty list restores none, and the attribute definitions
// only the kept indexes use go with them; SSESpecificationOverride has the
// meaning of CreateTable's SSESpecification, which a restore keeps without
// it: shown in SSEDescription, nothing is encrypted, decision D12; a
// KMSMasterKeyId, a VectorIndexOverride and a GSI's WarmThroughput are
// refused), validate it with catalog.ValidateCreate and create it CREATING
// (catalog.CreateTx) with Ext["backup.restore"]. DescribeTable then shows
// RestoreSummary (SourceBackupArn, SourceTableArn, RestoreDateTime: the
// backup's creation time or T, RestoreInProgress true); it is gone once
// ACTIVE (measured by ExtendDB on DynamoDB). Data plane requests answer
// ResourceNotFoundException meanwhile, DeleteTable and UpdateTable
// ResourceInUseException. Every item goes through engine.Apply on a
// hand-built Checked: the mutation hooks build the LSI and GSI entries and
// the item counters; stream, TTL, PITR, tags, deletion protection and
// table class are not restored, as DynamoDB does. The last step sets the
// table ACTIVE.
//
// IDs (backup, target table) are chosen before the retry loop, so a
// commit replayed after commit_unknown_result finds its own work (D11):
// one backup, one target, one base (TestUnknownResult).
//
// # Messages
//
// DynamoDB Local implements none of these operations (it answers
// UnknownOperationException, probed 2026-12-21). The texts and the order
// of the checks follow the ExtendDB suite, which measured them on Amazon
// DynamoDB (tests/test_continuous_backups.py,
// tests/test_backup_restore_fidelity.py): constraint texts of
// TableName, BackupName, TargetTableName (its own length text, UTF-16
// units, before the constraints), index override names, BackupType,
// Limit, RecoveryPeriodInDays and the PITR flag; "Invalid Backup ARN",
// "Invalid Request: BackupArn is not valid", AccessDeniedException "Access
// is denied" for another account; TableNotFoundException "Table not found:
// <name>" (CreateBackup, continuous backups, a CREATING table too);
// BackupNotFoundException "Backup not found: <arn as sent>";
// TableInUseException "Table: <name> is already being restored from
// backup: <arn>"; "Invalid Request: Must override ProvisionedThroughput if
// BillingMode is overridden to PROVISIONED for index <name>"; DeleteBackup
// answering the description with status DELETED. Not verified (exception
// names from the API model, texts ours): TableAlreadyExistsException,
// BackupInUseException, SourceTableNotFoundException,
// PointInTimeRecoveryUnavailableException,
// ContinuousBackupsUnavailableException, InvalidRestoreTimeException, the
// ListBackups cursor texts beyond the measured parts, and the
// RestoreTableToPointInTime source and time checks.
//
// ExtendDB's tests/test_backup_restore_fidelity.py (excluded from
// test/conformance: Local fails it) run by hand against dynafdb on
// 2026-12-22: 164 of 187 pass. Of the 22 failures, 11 are strict xfails
// that pass (a ListBackups cursor with whitespace answered with the
// service's text, which ExtendDB lacks), 9 check that a restored table
// reports ItemCount 0 once ACTIVE (below), one a GSI ProvisionedThroughput
// of 0 shown for an on-demand table and one an SSEDescription from
// CreateTable (control plane, package catalog); the error is a vector
// index test.
//
// # Known differences
//
//   - EarliestRestorableDateTime is the end of the base copy, not the
//     enable time; DescribeContinuousBackups omits it before.
//   - Disabling PITR or dropping the table drops its history; DynamoDB
//     keeps a system backup of a dropped table with PITR for 35 days.
//   - A restored table shows its live ItemCount and TableSizeBytes; the
//     service shows 0 until its six-hourly refresh.
//   - ListBackups pages by creation time, then ID; SYSTEM and AWS_BACKUP
//     list nothing (there are none).
//   - Failure path (failure.go, decision D21): a backup or restore job
//     that ends FAILED or ABORTED (dynafdbctl jobs abort), or is deleted,
//     is found by the next maintenance pass: the backup ends DELETED
//     (Error "backup failed: ...", unlisted, its capture ended), the
//     restore's target is dropped and the backup or PITR pin released, a
//     failed compaction is ended as if done, a failed PITR base copy
//     starts again into a new base (TestBaseCopyJobFailure), at once the
//     first time, then with a doubling backoff from 1 min to 1 h
//     (TestBaseCopyRestartBackoff). DescribeContinuousBackups still says
//     ENABLED without EarliestRestorableDateTime meanwhile; the restores'
//     PointInTimeRecoveryUnavailableException gives the last failure and
//     the next attempt, and the process logs each restart; dynafdbctl
//     jobs retry before that pass (for a base copy: before its restart,
//     backoff included) still resumes the job, after it does nothing.
//     Not covered: backups, restores and base copies started before
//     their job was recorded (older versions). The real service's
//     behavior on a failed restore is not documented (not verified).
//   - The cut (and a compaction's) scans at least 2 * CutMargin of journal
//     per shard in one transaction (5 s limit): very hot tables need a
//     smaller margin.
//   - A record holds the new item and, during an on-demand backup, the old
//     one. A TransactWriteItems too large for one transaction is run again
//     with the old images journaled beforehand (above: 30 deletes of
//     380 KB items during a backup succeed,
//     TestReviewDeletesDuringBackupExceedTxLimit, TestLargeTransactDuringBackup;
//     BatchWriteItem splits the group). Its new images, stream records and
//     index entries still go in one transaction: one that is still too
//     large (near 4 MB of puts on a table with a NEW_AND_OLD_IMAGES stream)
//     answers ValidationException "Transaction payload size cannot exceed
//     4MB" and applies nothing (package txn). The service accepts such
//     writes (its backups are not written in the write's transaction).
//   - Journal cost: a PITR table writes each change twice (item, then
//     record with the new image); during an on-demand backup the record
//     carries the old image too. Measured in docs/00-decisions.md (Q4).
//
// # Moving a table between cells (package migrate)
//
// migrate.go: TapTx turns the journal on for a move (Ext.Moves, new
// images only) and holds it with a capture start key, so that the
// maintenance job neither clears it nor drops it once the table has left
// the cell's catalog, and pins the PITR history (no compaction, no drop
// while fenced: an abort puts the table back with its history); ReadJournal and ApplyChangesTx replay it into the
// target, PutItemsTx writes the copy, MoveStateTx tells what forbids a
// move (a backup being created, a pinned cut, a compaction),
// EnablePITRTx enables PITR again in the target (its history restarts
// there), ForgetTableTx drops what a moved table left. Backups stay in
// the cell they were taken in.
package backup
