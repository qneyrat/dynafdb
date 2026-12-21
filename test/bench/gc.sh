#!/bin/sh
# Measurement 4: Go GC and CPU profile of one api process. Settings:
# default GOGC=100, GOGC=400, GOGC=off with GOMEMLIMIT=1GiB; each on
# workload GC_WORKLOAD (32 clients) at a fixed rate (TARGET ops/s, below
# saturation, latencies comparable) and at full speed. Then (PROFILE=1) a
# 30 s CPU profile of the server under A at full speed (default GC): top
# in m4-profile.txt, threads of the process in m4-threads.txt.
#   GC_WORKLOAD=A TARGET=4000 test/bench/gc.sh
#   GC_WORKLOAD=C TARGET=8000 PROFILE=0 test/bench/gc.sh
#   SETTINGS="default memlimit" ...
. "$(dirname "$0")/lib.sh"
GC_WORKLOAD=${GC_WORKLOAD:-A} TARGET=${TARGET:-4000} PROFILE=${PROFILE:-1} RECORDS=${RECORDS:-1000000} TABLE=${TABLE:-bench_ycsb}
bench_build
# memlimit (GOGC=off) is measured once and is harmful: the FDB client's C
# memory (transactions, futures) is freed by Go finalizers, which only run
# after a GC, and GOMEMLIMIT does not count it (RSS 3.4 GB for a 0.6 GB
# heap, the container ran out of memory). Not run by default.
for setting in ${SETTINGS:-default gogc200 gogc400 gogc400-limit}; do
  case $setting in
    default) CLUSTER_ENV= ;;
    gogc200) CLUSTER_ENV="GOGC=200" ;;
    gogc400) CLUSTER_ENV="GOGC=400" ;;
    gogc400-limit) CLUSTER_ENV="GOGC=400 GOMEMLIMIT=1GiB" ;;
    memlimit) CLUSTER_ENV="GOGC=off GOMEMLIMIT=1GiB" ;;
  esac
  export CLUSTER_ENV
  cluster_start 1
  w=$GC_WORKLOAD
  run_one "m4-$w-$setting-t$TARGET" -client raw -table "$TABLE" -workload "$w" -clients 32 -records "$RECORDS" -target "$TARGET"
  run_one "m4-$w-$setting-max" -client raw -table "$TABLE" -workload "$w" -clients 32 -records "$RECORDS"
done
if [ "$PROFILE" != 1 ]; then cluster_stop; exit 0; fi
CLUSTER_ENV=
cluster_start 1
admin=${ADMIN%/metrics}
"$BENCH" run -client raw -endpoints "$ENDPOINTS" -table "$TABLE" -workload A -clients 32 -records "$RECORDS" \
  -warmup 5s -duration 45s -report 0 >"$OUT/m4-profile-run.txt" 2>&1 &
sleep 10
# Threads of the api process. The FDB client network thread is one OS
# thread (fdb_run_network in the profile). Beware: top -H shows the main
# thread's row (TID = PID) with the process total; check
# /proc/<pid>/task/<tid>/stat for per-thread CPU time.
( container exec "$c" sh -c 'top -H -b -n 2 -d 10 -p $(pgrep -f "^/tmp/dyncluster-'"$PORT"'/dynafdb -roles api")' |
  awk '/^top -/{n++} n==2' | sed -n 7,20p >"$OUT/m4-threads.txt" ) &
curl -fsS -o "$OUT/m4-cpu.pprof" "$admin/debug/pprof/profile?seconds=30"
curl -fsS -o "$OUT/m4-heap.pprof" "$admin/debug/pprof/heap"
wait
(cd "$root" && go tool pprof -top -nodecount=25 "$OUT/m4-cpu.pprof" >"$OUT/m4-profile.txt" 2>&1 &&
  go tool pprof -top -cum -nodecount=40 "$OUT/m4-cpu.pprof" >"$OUT/m4-profile-cum.txt" 2>&1 &&
  go tool pprof -top -sample_index=alloc_space -nodecount=20 "$OUT/m4-heap.pprof" >"$OUT/m4-alloc.txt" 2>&1)
head -40 "$OUT/m4-profile.txt"
cluster_stop
