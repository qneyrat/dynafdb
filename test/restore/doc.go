// Package restore proves that a dynafdb cell survives the loss of its
// whole FoundationDB cluster (docs/ops.md, « Sauvegarde »). Its test owns
// two throwaway one-process clusters and never touches the shared one:
//
//  1. Cluster A serves tables (GSI, LSI, stream, point-in-time recovery)
//     to one writer, whose every acknowledged write is kept in a model,
//     and to a stream consumer, while fdbbackup copies A continuously.
//  2. A, its server and its backup agent are killed at once (SIGKILL).
//  3. The backup is restored into the empty cluster B, B's version is
//     advanced, and a server starts on B.
//
// Then: the tables are exactly the model after some write k (no hole, no
// later write, both tables of a transaction at the same point), the
// indexes agree with the tables, the stream holds the records of the
// writes up to k with their numbers, the consumer that had read past k on A
// gets every new record, a ClientRequestToken used before the loss is not
// applied twice, and the on-demand backup and the point-in-time history
// taken on A restore on B.
//
// Why the version is advanced. Stream sequence numbers and the PITR
// journal hold commit versions. fdbrestore leaves the new cluster just
// past the restored version, but A had gone further than its last backup:
// a consumer that had read up to A's end would skip, in silence, what B
// writes until its version passes that point. Times come from the records
// (wall clock), never from versions, so a jump of a day costs nothing.
//
// It needs fdbserver, fdbcli, fdbbackup, fdbrestore and backup_agent (the
// dev container and the CI have them) and skips without them or with
// -short. DYNAFDB_REQUIRE_RESTORE=1 makes their absence a failure.
package restore
