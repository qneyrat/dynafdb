#!/bin/sh
# Measurement 1: throughput and latency of YCSB A-F by number of api
# processes (PODS) and of clients (CLIENTS), raw JSON client, throttling
# off, on the table loaded by load.sh. A, B, C and F read the loaded key
# space (-records RECORDS, constant); D and E insert 5 % and extend it.
# Control runs: workload A with aws-sdk-go-v2 (sdk) at 32 clients (SDK=0
# skips them).
#   PODS="1 2 4" CLIENTS="8 32 128" test/bench/matrix.sh
#   PODS="1 2 4" CLIENTS="256 512" WORKLOADS=C SDK=0 test/bench/matrix.sh
. "$(dirname "$0")/lib.sh"
PODS=${PODS:-1 2 4} CLIENTS=${CLIENTS:-8 32 128} WORKLOADS=${WORKLOADS:-A B C F D E}
RECORDS=${RECORDS:-1000000} TABLE=${TABLE:-bench_ycsb}
bench_build
for p in $PODS; do
  cluster_start "$p"
  wait_dd
  for w in $WORKLOADS; do
    for n in $CLIENTS; do
      recs="-records $RECORDS"
      case $w in D|E) recs= ;; esac
      run_one "m1-$w-p$p-c$n" -client raw -table "$TABLE" -workload "$w" -clients "$n" $recs
    done
  done
  [ "${SDK:-1}" = 1 ] && run_one "m1-A-p$p-c32-sdk" -client sdk -table "$TABLE" -workload A -clients 32 -records "$RECORDS"
done
cluster_stop
