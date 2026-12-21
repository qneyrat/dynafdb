#!/bin/sh
# Initial load of the YCSB table: RECORDS items of ~1000 bytes through
# API_PODS api processes, with BatchWriteItem (25 items) from CLIENTS
# writers. Result: $OUT/load.json and load.txt.
#   RECORDS=1000000 API_PODS=4 CLIENTS=64 test/bench/load.sh
. "$(dirname "$0")/lib.sh"
RECORDS=${RECORDS:-1000000} API_PODS=${API_PODS:-4} CLIENTS=${CLIENTS:-64} TABLE=${TABLE:-bench_ycsb}
bench_build
cluster_start "$API_PODS"
"$BENCH" create -endpoints "$ENDPOINTS" -table "$TABLE"
fdb_status "$OUT/load-fdb-before.json"
cpu_sample "$OUT/load-top.txt" 20
"$BENCH" load -client raw -endpoints "$ENDPOINTS" -admin "$ADMIN" -table "$TABLE" -records "$RECORDS" \
  -clients "$CLIENTS" -min-free-mb 5000 -out "$OUT/load.json" | tee "$OUT/load.txt"
wait
fdb_status "$OUT/load-fdb-after.json"
