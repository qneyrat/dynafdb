#!/bin/sh
# FDB 3 vs 6 processes, in the dev container: adds fdbserver processes on
# 127.0.0.1:4503..4505 (same cluster file, unset class: they become
# storage servers and data distribution moves shards to them), measures
# workloads A and C (PODS api, CLIENTS clients), then goes back to the
# initial state: exclude (waits until the data has moved off and no role
# is left there; redundancy is single, so killing them before that would
# lose data), stop, include, remove their data directories, check that
# the cluster has 3 processes and is healthy.
#   PODS=4 CLIENTS=128 test/bench/fdbscale.sh [add|measure|remove]
. "$(dirname "$0")/lib.sh"
PODS=${PODS:-4} CLIENTS=${CLIENTS:-128} RECORDS=${RECORDS:-1000000} TABLE=${TABLE:-bench_ycsb}
EXTRA="4503 4504 4505"
addrs() { for p in $EXTRA; do printf '127.0.0.1:%s ' "$p"; done; }
fdbcli() { container exec "$c" fdbcli --exec "$1" --timeout "${2:-30}"; }

add() {
  for p in $EXTRA; do
    container exec "$c" mkdir -p "/var/lib/foundationdb/data/$p"
    container exec -d "$c" sh -c "exec /usr/sbin/fdbserver -p 127.0.0.1:$p -C /etc/foundationdb/fdb.cluster -d /var/lib/foundationdb/data/$p -L /var/log/foundationdb --knob_disable_posix_kernel_aio=1 >/dev/null 2>&1"
  done
  until fdbcli status | grep -q "FoundationDB processes - 6"; do sleep 2; done
  sleep 20 # let data distribution start moving shards
  wait_dd
  fdbcli status | sed -n '/^Cluster:/,/^Data:/p;/Sum of key/p'
}

measure() {
  bench_build
  cluster_start "$PODS"
  fdb_status "$OUT/fdb-$1-status.json"
  for w in A C; do
    run_one "fdb$1-$w-p$PODS-c$CLIENTS" -client raw -table "$TABLE" -workload "$w" -clients "$CLIENTS" -records "$RECORDS"
  done
  cluster_stop
}

remove() {
  # exclude blocks until the processes hold no data and no role.
  fdbcli "exclude $(addrs)" 3600
  for p in $EXTRA; do
    container exec "$c" sh -c "pkill -f '^/usr/sbin/fdbserver -p 127.0.0.1:$p ' || true"
  done
  sleep 3
  fdbcli "include $(addrs)"
  for p in $EXTRA; do container exec "$c" rm -rf "/var/lib/foundationdb/data/$p"; done
  until fdbcli status | grep -q "FoundationDB processes - 3"; do sleep 2; done
  fdbcli status | grep -E "FoundationDB processes|Replication health|Moving data|Sum of key"
}

case ${1:-all} in
  add) add ;;
  measure) measure "${2:-6}" ;;
  remove) remove ;;
  all) measure 3; add; measure 6; remove ;;
esac
