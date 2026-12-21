# Helpers of the P4 load campaign (docs/04-bench.md). Sourced by the
# campaign scripts of test/bench; run from the host.
#
#   OUT      result directory (default tmp/bench in the repo)
#   PORT     dev-cluster base port (default 8100), CELL (default bench)
#   BENCH    dynafdb-bench binary (built by bench_build)
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${OUT:-$root/tmp/bench}
PORT=${PORT:-8100}
CELL=${CELL:-bench}
BENCH=${BENCH:-$OUT/dynafdb-bench}
c=dynafdb-dev
mkdir -p "$OUT"
ip=$(container ls | awk -v c="$c" '$1==c {split($6,a,"/"); print a[1]}')

bench_build() { (cd "$root" && go build -o "$BENCH" ./cmd/dynafdb-bench); }

# cluster_start N [dynafdb flags...]: N api processes (no balancer), one
# worker, environment CLUSTER_ENV ("GOGC=off GOMEMLIMIT=1GiB"). Sets
# ENDPOINTS and ADMIN (comma-separated).
cluster_start() {
  _n=$1; shift
  (cd "$root" && scripts/dev-cluster start -port "$PORT" -cell "$CELL" -api "$_n" -workers 1 ${CLUSTER_ENV:+-env "$CLUSTER_ENV"} -- "$@") >/dev/null
  ENDPOINTS= ADMIN=
  _i=0
  while [ "$_i" -lt "$_n" ]; do
    _p=$((PORT + _i))
    ENDPOINTS="$ENDPOINTS${ENDPOINTS:+,}http://$ip:$_p"
    ADMIN="$ADMIN${ADMIN:+,}http://$ip:$((_p + 100))/metrics"
    _i=$((_i + 1))
  done
  export ENDPOINTS ADMIN
}

cluster_stop() { (cd "$root" && scripts/dev-cluster stop -port "$PORT") >/dev/null; }

# cpu_sample FILE SECONDS [DELAY]: per-process CPU in the container over a
# window of SECONDS starting after DELAY (top, second iteration), in the
# background.
cpu_sample() {
  ( sleep "${3:-0}"; container exec "$c" top -b -c -w 250 -d "$2" -n 2 2>/dev/null |
    awk '/^top -/{n++} n==2' >"$1" ) &
}

# wait_dd: wait until FDB data distribution has nothing left to move.
wait_dd() {
  until container exec "$c" fdbcli --exec status 2>/dev/null | grep -q "Moving data *- 0.000 GB"; do sleep 5; done
}

# run_one NAME [dynafdb-bench run flags...]: one measured run, with the
# per-process CPU of the container sampled over the middle of the window.
# Result: $OUT/NAME.json, NAME.txt, NAME.top.
WARMUP=${WARMUP:-10s} DURATION=${DURATION:-30s}
run_one() {
  _name=$1; shift
  cpu_sample "$OUT/$_name.top" 15 "$(( ${WARMUP%s} + 5 ))"
  "$BENCH" run -endpoints "$ENDPOINTS" -admin "$ADMIN" -warmup "$WARMUP" -duration "$DURATION" \
    -min-free-mb 5000 -report 0 -label "$_name" -out "$OUT/$_name.json" "$@" >"$OUT/$_name.txt" 2>&1 || {
    echo "run $_name failed:"; cat "$OUT/$_name.txt"; }
  wait
  grep -E "^throughput|^server:" "$OUT/$_name.txt" | sed "s/^/$_name: /"
}

# fdb_status FILE: FDB status json (per-process CPU, roles, disk).
fdb_status() { container exec "$c" fdbcli --exec "status json" >"$1" 2>/dev/null || true; }

host_free_mb() { df -m / | awk 'NR==2 {print $4}'; }
