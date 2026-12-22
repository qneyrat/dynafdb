// Package multiregion is the FoundationDB multi-region lab of P6 (MRSC
// global tables, docs/01-plan.md §6): tests that start a throwaway
// two-region cluster with scripts/dev-mr inside the dev container, kill
// and restart datacenters, and measure where reads go, commit latency,
// failover time and acknowledged writes lost. Results and conclusions are
// in docs/multi-region.md.
//
// The tests never use the shared development cluster: the lab cluster
// lives in /tmp/mrlab-fdb (MR_DIR) on ports 4720-4739 (MR_BASE), and
// startLab refuses a cluster file outside /tmp. They are skipped unless
// MR_LAB is set:
//
//   - MR_LAB=1: TestReadLocality (experiment 1: GRV and read locality with
//     the datacenter_id database option, linearizable reads from the remote
//     region) and TestPrimaryFailover (experiments 3 and 4: kill dc1,
//     automatic failover to dc2, no acknowledged write lost, switchback
//     when dc1 returns);
//   - MR_LAB=all: also TestCommitLatency (2 and 6: modes single, nosat, mr;
//     MR_MODES=single,mr to choose), TestPrimaryRegionLoss (dc1 and its
//     satellite at once: force_recovery_with_data_loss, then the rejoin
//     procedure), TestNoSatelliteFailover (6), TestRemoteRegionLoss (5) and
//     TestForcedRecoveryLoss (checks that the loss ledger sees the writes a
//     forced recovery drops).
//
// Each test starts its own cluster (about 95 s) and stops it at the end
// (MR_LAB_KEEP=1 keeps it). MR_SAT_CLASS, MR_STORAGE_CLASS and MR_KNOBS
// are passed to dev-mr start (-sat-class, -storage-class, -knobs);
// MR_WRITERS sets the number of concurrent writers of the lossy tests (8).
// When the switchback of TestPrimaryFailover does not happen within 150 s
// (seen 3 times in 10 runs: a dc1 log router stuck on an old generation),
// the test restarts the processes hosting the dc1 log routers and logs
// REMEDIATION (MR_SWITCHBACK_WAIT shortens the wait; that branch has not
// bounced a process in a test run yet). scripts/dgo does not forward the environment:
//
//	container exec -i -w /src -e MR_LAB=1 \
//	    -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod -e GOFLAGS=-buildvcs=false \
//	    dynafdb-dev go test -v -count=1 -timeout 60m ./test/multiregion/
//
// Two "datacenter" clients in one process need two database handles:
// fdb.OpenDatabase caches handles by cluster file path and datacenter_id
// is a database option, so the lab opens each client with
// fdb.OpenWithConnectionString. Every latency is measured on one host over
// loopback (no WAN): see docs/multi-region.md for the estimate with real
// round trips.
package multiregion
