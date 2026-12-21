#!/bin/sh
# Throttling on (-throttle=on), PODS api processes:
#  - overhead: workload A on the on-demand YCSB table (no limit reached),
#    to compare with m1-A-p<PODS>-c32 (throttling off);
#  - limit: table bench_thr provisioned RCU/WCU, KEYS items, workload A at
#    full speed: admitted reads and updates per second against the
#    provisioned rate, ProvisionedThroughputExceededException counted.
#   PODS=2 RCU=2000 WCU=1000 test/bench/throttle.sh
. "$(dirname "$0")/lib.sh"
PODS=${PODS:-2} RCU=${RCU:-2000} WCU=${WCU:-1000} KEYS=${KEYS:-10000}
RECORDS=${RECORDS:-1000000} TABLE=${TABLE:-bench_ycsb}
bench_build
cluster_start "$PODS" -throttle=on
run_one "thr-on-A-p$PODS-c32" -client raw -table "$TABLE" -workload A -clients 32 -records "$RECORDS"
"$BENCH" create -endpoints "$ENDPOINTS" -table bench_thr -billing provisioned -rcu "$RCU" -wcu "$WCU"
"$BENCH" load -client raw -endpoints "$ENDPOINTS" -table bench_thr -records "$KEYS" -clients 8 | tail -2
sleep 2
for n in 8 32; do
  run_one "thr-limit-A-p$PODS-c$n" -client raw -table bench_thr -workload A -clients "$n" -dist uniform
done
"$BENCH" drop -endpoints "$ENDPOINTS" -table bench_thr
cluster_stop
