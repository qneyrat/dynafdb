#!/bin/sh
# Measurement 2: hot items. WRITERS concurrent clients run UpdateItem
# "ADD c :one" on 1 key and on 10 keys (workload H, table bench_hot), on
# PODS api processes. Conflicts are the FDB 1020 retries of the servers
# (fdb_retry_errors_total{code="1020"}).
#   PODS=2 WRITERS="1 4 16 64" test/bench/hot.sh
. "$(dirname "$0")/lib.sh"
PODS=${PODS:-2} WRITERS=${WRITERS:-1 4 16 64} KEYS=${KEYS:-1 10}
DURATION=${DURATION:-20s} WARMUP=${WARMUP:-5s}
bench_build
cluster_start "$PODS"
"$BENCH" create -endpoints "$ENDPOINTS" -table bench_hot
for k in $KEYS; do
  for n in $WRITERS; do
    run_one "m2-k$k-w$n" -client raw -table bench_hot -workload H -hot-keys "$k" -clients "$n"
  done
done
"$BENCH" drop -endpoints "$ENDPOINTS" -table bench_hot
cluster_stop
