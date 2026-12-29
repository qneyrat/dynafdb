// Package export implements the S3 exports and imports of DynamoDB:
// ExportTableToPointInTime, DescribeExport, ListExports, ImportTable,
// DescribeImport and ListImports (plan P5).
//
// # Wiring
//
//	svc, _ := export.New(ctx, engine, backupService, export.Config{S3: export.S3Config{Endpoint: ..., PathStyle: true}})
//	svc.Register(registry) // the jobs
//
// internal/server/export.go does this and registers the six operations;
// server.Config.Export carries the Config (cmd/dynafdb/flags_export.go:
// -s3-endpoint, -s3-region, -s3-path-style, -s3-access-key,
// -s3-secret-key, -export-min-incremental). Without static keys the S3
// client takes the standard AWS chain. Nothing reads AWS configuration or
// dials S3 before the first export or import (the client is built on
// first use), so servers without S3 start as before.
//
// The object store is an interface (ObjectStore: Put, Get, List): NewS3
// (aws-sdk-go-v2/service/s3, path style for S3-compatible servers, CRC
// checksums only when required) or MemStore (tests, fault injection).
//
// # Exports
//
// A table needs point-in-time recovery with its base copied. The state
// read is the one package backup restores (a cut at a commit version,
// backup.PrepareCut), built into images of the backup store by jobs
// (backup/materialize.go):
//
//   - FULL_EXPORT at ExportTime (default: now, the read version of the
//     request; an explicit time is at most LatestRestorableDateTime, now -
//     backup Config.LatestLag, as for the restores): backup.MaterializeTx copies the PITR base into an image
//     (one task per segment) then replays the journal before the cut (one
//     task per shard).
//   - INCREMENTAL_EXPORT over [ExportFromTime, ExportToTime): the state at
//     ExportFromTime (MaterializeTx) and, per key changed by a commit in
//     the period, its last change (backup.ChangesTx, DecodeChange), in two
//     images built in parallel; KindJoin starts the files once both are
//     done. A change whose item did not exist at the start and does not at
//     the end is not written (inserted then deleted, as documented). A
//     write that leaves an item unchanged is not journaled, so it is not
//     exported either.
//
// The request pins the cut (backup.PinTx) in the transaction that records
// the export and enqueues the jobs; nothing compacts or drops the PITR
// base meanwhile. ErrCompacting is retried for 30 s.
//
// KindFiles (one task per segment of the image, Config.Segments, taken by
// any worker) writes one data file per step: at most FileItems items
// (FileBytes) read from the image, encoded, gzip-compressed, uploaded
// whole. The object name is a hash of the export ID, the task and the
// step number, and the image does not change: a step replayed after an
// FDB retry or a lost lease rewrites the same object with the same bytes.
// The file's record (key, item count, MD5, ETag) and the counters commit
// with the step's progress. The upload happens inside the step's
// transaction (5 s), hence the small files. KindFinish writes
// manifest-files.json, manifest-summary.json and their .checksum files,
// marks the export COMPLETED, unpins the cut and drops the images.
//
// Layout, from the developer guide (S3DataExport.Output.html, read
// 2026-12-22, not verified against the service; the page names the
// checksum files both .checksum and .md5, we write .checksum holding the
// hexadecimal MD5, a choice of ours; ".ion.gz" for ION is from memory):
//
//	<S3Prefix>/AWSDynamoDB/<ExportId>/_started
//	<S3Prefix>/AWSDynamoDB/<ExportId>/manifest-summary.json   (+ .checksum)
//	<S3Prefix>/AWSDynamoDB/<ExportId>/manifest-files.json     (+ .checksum)
//	<S3Prefix>/AWSDynamoDB/<ExportId>/data/<26 chars>.json.gz (full)
//	<S3Prefix>/AWSDynamoDB/data/<26 chars>.json.gz            (incremental: shared folder)
//
// Lines: {"Item":{...}} (DYNAMODB_JSON) or $ion_1_0 {Item:{...}} (ION) for
// a full export; {"Metadata":{"WriteTimestampMicros":{"N":...}},"Keys":...,
// "OldImage":...,"NewImage":...} or $ion_1_0 {Record:{Keys:...,Metadata:...,
// OldImage:...,NewImage:...}} for an incremental one (NEW_IMAGE drops
// OldImage). WriteTimestampMicros is the write's request time in
// milliseconds times 1000. Ion: S string, N decimal ("103.", "6d2",
// "1.5", as the documented examples), B blob, sets as lists annotated
// $dynamodb_SS/_NS/_BS, L list, M struct; field names are bare symbols
// when they are identifiers, quoted symbols otherwise. ExportId is 14
// digits of milliseconds, a dash and 8 hexadecimal digits; ExportManifest
// is the key of manifest-summary.json; manifestFilesS3Key and
// dataFileS3Key are full keys, prefix included (the guide's samples
// disagree, our choice); md5Checksum is the base64 MD5 of the object.
//
// Each data file holds up to FileItems items of one segment of the hashed
// key space; a segment with no item still gets one empty file, as the
// guide says of empty partitions.
//
// S3 errors: a permanent one (NoSuchBucket, AccessDenied, ...) ends the
// export FAILED with FailureCode "S3" + the S3 code (ours, not verified);
// a transient one fails the step, which the job framework retries.
//
// # Failure path
//
// Every job kind has a jobs.Handler.OnFail hook: when the framework fails
// a job (a task failing maxFailures times in a row, 20, or 5 for KindJoin:
// S3 errors, a handler error, an FDB error such as transaction_too_large
// raised by the step or its commit, a spent retry budget), the hook ends
// the export FAILED (cut unpinned, images dropped) or the import FAILED
// (table ACTIVE with the rows imported so far) in the transaction that
// fails the job, with FailureCode "S3" + code or UnknownError
// (TestUnreachableS3, TestJobFailureEndsExport). A job of the
// materialization (package backup) that fails enqueues KindFail
// (backup.Next.Fail), which ends the export FAILED the same way; the
// other materialization of an incremental export then stops, its pin
// being gone, and writes nothing into the dropped images. A job retried
// afterwards (dynafdbctl jobs retry) ends at once: its steps see the
// export or import no longer IN_PROGRESS. A hook whose transaction spends
// its retry budget runs again at the step's next failure; one that fails
// otherwise (not seen) leaves the job FAILED, its Error naming the hook,
// and the export or import IN_PROGRESS: retry the job.
//
// # Imports
//
// ImportTable validates the request: model constraints; the table name
// with the service's own length sentence; the checks whose answers
// ExtendDB measured on DynamoDB and that DynamoDB Local's CreateTable words
// differently (index name and capacity unit constraints with their
// tableCreationParameters paths, PAY_PER_REQUEST throughput, duplicate
// index, INCLUDE without NonKeyAttributes, undefined key attributes: all
// 18 measured rows replayed by TestImportMeasuredParameters; their
// relative order is ours); then CreateTable's own checks
// (catalog.ValidateCreate, "tableCreationParameters." put before the
// member paths but keySchema). Then, in one transaction, it creates the table
// CREATING (catalog.CreateTx), records the import and enqueues KindList.
// The data plane answers ResourceNotFoundException and DeleteTable
// ResourceInUseException while it is CREATING.
//
// KindList lists the objects under S3KeyPrefix (one page per step; keys
// ending in "/" are skipped; at most MaxObjects, 50 000, the service's
// quota from memory, not checked) and KindLoad imports them, one task per object, in parallel.
// A step reads up to ImportRows rows (ImportBytes) and writes them through
// engine.PreparePut (the PutItem checks, GSI keys included) and
// engine.Apply on a hand-built Checked (the table is CREATING): the index
// hooks build LSI and GSI entries, the counters follow. The cursor is a
// row number. The open object is cached per task in the process with the
// last batch read, so a step replayed by an FDB retry applies the same
// rows; a worker taking a task over reopens the object and skips the rows
// already imported (GZIP and ZSTD streams are not seekable).
//
// Rows (measured by ExtendDB on DynamoDB, 2026-11-03 to 2026-11-22, and
// replayed by TestImportRows): a line that is not JSON, has no Item
// member, holds a B value that is not padded base64 or a value that is
// not a number ends the reading of its file (one error, the rest of the
// file neither imported nor counted); an item failing a check (missing
// key, key of another type, number out of range, too large) is one error
// and the next row is read; empty lines are skipped. ProcessedItemCount is
// the imported rows plus the errors. An import with any error is FAILED
// with ItemValidationError and "Some of the items failed validation checks
// and were not imported." (the end of that text, pointing to CloudWatch, is
// not verified), and keeps the rows it imported. The last task sets the
// table ACTIVE. A row that repeats a key overwrites it (counted twice in
// ImportedItemCount).
//
// ImportTable reads a number's exponent as a 32-bit integer
// (1E2147483648 is not a number there, measured), and a row whose first
// refused number is out of range but that holds one that is not a number
// ends the file (measured); this is done for DYNAMODB_JSON rows.
//
// Formats: DYNAMODB_JSON (one {"Item": ...} per line, so a full export
// imports back); ION (Ion text, read whole into memory: version markers,
// top-level structs or lists of structs with an Item field, the subset in
// ion.go; Ion binary and timestamps are refused); CSV (encoding/csv,
// RFC 4180 quotes; the first line is the header unless HeaderList is
// given; Delimiter one of , ; : | tab space; the key attributes of the
// table and of its indexes take their declared type, every other column is
// a string; empty columns are left out; a row with another number of
// columns than the header is a skipped error). InputCompressionType NONE,
// GZIP or ZSTD (klauspost/compress).
//
// A source that cannot be listed or holds no object makes the import
// FAILED (FailureCode InvalidS3Source or "S3" + code, ours) with the table
// ACTIVE and empty. CloudWatchLogGroupArn is never set.
//
// # Idempotency
//
// ClientToken (the SDKs fill it) maps to the export or import for 8
// hours: the same request answers the same description, another one
// ExportConflictException or ImportConflictException (texts of the API
// reference; the ImportTable page also says a token reused with other
// parameters is IdempotentParameterMismatch, while its error list and the
// SDK model name ImportConflictException, which we answer). IDs are chosen before the retry loop, so a commit replayed
// after commit_unknown_result finds its own record (D11).
//
// # Messages
//
// DynamoDB Local implements none of these operations
// (UnknownOperationException, probed 2026-12-22). Measured by ExtendDB on
// the service and copied: the ImportTable parameter answers above, the
// row semantics, ItemValidationError, and "This action is only supported
// by accounts that match the resource owner’s account." for a TableArn of
// another account. From the API reference pages read 2026-12-22
// (ExportTableToPointInTime, ImportTable, ListExports, ListImports,
// CsvOptions; the answers themselves not verified): the exception names,
// ExportConflictException's and ImportConflictException's texts, the
// S3Bucket pattern and lengths, the enums, MaxResults and PageSize 1 to
// 25, the Delimiter pattern, HeaderList 1 to 255 entries, the ListImports
// NextToken form. From memory, not checked: the incremental period bounds
// (15 minutes to 24 hours; Config.MinIncremental, MaxIncremental), the
// 37-character minimum of ExportArn and ImportArn, the 50 000 objects.
// Ours: the InvalidExportTimeException texts, ExportNotFoundException and
// ImportNotFoundException texts, FailureCode values other than
// ItemValidationError, the keySchema value dump, "Invalid TableArn",
// "Invalid NextToken".
//
// # Known differences
//
//   - FilterSpecification is refused (not implemented).
//   - ExportTime, ExportFromTime and ExportToTime must be at most
//     LatestRestorableDateTime (now - 5 minutes by default, ours: a time
//     closer to now has no stable cut yet); the default ExportTime is the
//     request's read version.
//   - A task whose step fails 20 times in a row (S3 unreachable, timeouts:
//     each call is bounded to 4 s, without SDK retries, since it runs
//     inside the step's transaction) ends the export or import FAILED
//     (Failure path). A job aborted by an operator (dynafdbctl jobs abort)
//     still leaves its export or import IN_PROGRESS, and so does a job
//     failed by a worker of an earlier version (without the hooks), or
//     before the upgrade: retry it (dynafdbctl jobs retry) and it ends
//     the export or import when it fails again.
//   - During a rolling upgrade, a worker of an earlier version ignores the
//     pin and the failure job of a materialization a new version enqueued:
//     it may keep writing into the image of an export that failed (its
//     image already dropped by the failure hook), and the image data it
//     leaves is never cleared.
//   - S3SseAlgorithm and S3SseKmsKeyId are recorded and reported, not sent
//     to S3 (the bucket's default encryption applies). S3BucketOwner is
//     recorded, not checked.
//   - BilledSizeBytes is the DynamoDB size of the items exported.
//   - ListExports and ListImports list newest first and include exports
//     and imports in progress (the reference: completed ones of the last
//     90 days, ListExports in reverse order of ExportArn).
package export
