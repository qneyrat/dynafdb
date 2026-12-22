#!/bin/sh
# Stream soak test: a real KCL 1.x consumer (Kinesis Client Library 1.14.9
# with the DynamoDB Streams Kinesis Adapter 1.6.1, test/streams/kcl) reads
# the stream of a table that a writer updates for DURATION seconds at
# increasing rates, so that the stream splits while it is being read; then
# test/streams/soak.py verifies that every acknowledged write was read once,
# in order per key (P3 exit criterion: 24 h; see test/streams/README.md).
#
#   DYNAFDB_URL=http://<ip>:<port> DURATION=1800 test/streams/soak.sh
#
# The server is started separately, with splits and purges brought within
# reach of the run, e.g.
#   scripts/dev-serve 8270 -cell p6gaps-soak -admin-listen 0.0.0.0:9270 \
#     -stream-split-threshold 1200 -stream-retention 10m
# (1200 records per shard and per minute: 4 shards split at 100 writes/s,
# 8 at 300, 16 at 600, the default RATES).
#
# Variables: DYNAFDB_URL (required), DURATION (seconds, 1800), RATES
# (writes/s, comma separated, each for DURATION/len; 100,300,600), KEYS (200),
# TABLE (soak_kcl_<pid>), OUT (tmp/streams-soak/<date>), CATCHUP (seconds to
# wait for the consumer after the writes, 300), KEEP=1 (keep the tables),
# ADMIN_URL (http://<ip>:<admin port>: stream metrics scraped every minute),
# PY (Python with boto3), KCL_LIB (jar cache, tmp/kcl-lib), MVN, JAVA, JAVAC.
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
: "${DYNAFDB_URL:?set DYNAFDB_URL}"
DURATION=${DURATION:-1800}
RATES=${RATES:-100,300,600}
KEYS=${KEYS:-200}
TABLE=${TABLE:-soak_kcl_$$}
OUT=${OUT:-$root/tmp/streams-soak/$(date +%Y%m%d-%H%M%S)}
CATCHUP=${CATCHUP:-300}
PY=${PY:-$HOME/Dev/perso/dynafdb-tools/.venv/bin/python}
KCL_LIB=${KCL_LIB:-$root/tmp/kcl-lib}
MVN=${MVN:-mvn} JAVA=${JAVA:-java} JAVAC=${JAVAC:-javac}
export AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x AWS_DEFAULT_REGION=us-east-1
mkdir -p "$OUT" "$KCL_LIB"
soak() { "$PY" "$root/test/streams/soak.py" "$@"; }

# 1. KCL and the adapter from Maven Central (once), then the consumer.
if [ ! -f "$KCL_LIB/.done" ]; then
  "$MVN" -q -B -f "$root/test/streams/kcl/pom.xml" dependency:copy-dependencies -DoutputDirectory="$KCL_LIB"
  touch "$KCL_LIB/.done"
fi
mkdir -p "$OUT/classes"
"$JAVAC" -nowarn -cp "$KCL_LIB/*" -d "$OUT/classes" "$root/test/streams/kcl/KclSoak.java" 2>/dev/null

# 2. Table, consumer, writer.
soak create --endpoint "$DYNAFDB_URL" --table "$TABLE" >"$OUT/stream-arn"
"$JAVA" -cp "$KCL_LIB/*:$OUT/classes" KclSoak "$DYNAFDB_URL" "$TABLE" "${TABLE}_kcl" "$OUT/records.tsv" worker-1 >"$OUT/kcl.out" 2>&1 &
kcl=$!
mon=
if [ -n "${ADMIN_URL:-}" ]; then
  (while :; do
     printf '# %s\n' "$(date +%s)"
     curl -fs "$ADMIN_URL/metrics" | grep -E '^dynafdb_(stream|job)' || true
     sleep 60
   done) >"$OUT/metrics.txt" 2>&1 &
  mon=$!
fi
cleanup() {
  kill "$kcl" 2>/dev/null || true
  [ -n "$mon" ] && kill "$mon" 2>/dev/null || true
}
trap cleanup EXIT INT TERM
echo "soak: table $TABLE, $DURATION s at $RATES writes/s, output $OUT"
soak write --endpoint "$DYNAFDB_URL" --table "$TABLE" --log "$OUT/writes.tsv" --keys "$KEYS" --rates "$RATES" --duration "$DURATION" | tee "$OUT/writer.out"

# 3. Let the consumer catch up, then verify.
acked=$(awk -F'\t' '$2 != "?"' "$OUT/writes.tsv" | wc -l | tr -d ' ')
i=0
while :; do
  got=$(wc -l <"$OUT/records.tsv" 2>/dev/null | tr -d ' ' || echo 0)
  [ "$got" -ge "$acked" ] && break
  i=$((i + 5))
  if [ "$i" -gt "$CATCHUP" ]; then
    echo "soak: consumer still behind after $CATCHUP s ($got records for $acked writes)"
    break
  fi
  sleep 5
done
sleep 10 # the batch in flight
cleanup
trap - EXIT INT TERM
wait "$kcl" 2>/dev/null || true
grep -c 'KCLSOAK shutdown .* TERMINATE' "$OUT/kcl.out" | sed 's/^/soak: shards ended (TERMINATE): /'
grep -E 'Exception|ERROR' "$OUT/kcl.out" | sort | uniq -c | sort -rn | head -20 >"$OUT/kcl-errors.txt" || true
status=0
soak verify --endpoint "$DYNAFDB_URL" --table "$TABLE" --writes "$OUT/writes.tsv" --records "$OUT/records.tsv" --json "$OUT/report.json" || status=$?
[ "${KEEP:-}" = 1 ] || soak drop --endpoint "$DYNAFDB_URL" --table "$TABLE" --table "${TABLE}_kcl"
echo "soak: report $OUT/report.json, consumer log $OUT/kcl.out (errors: $OUT/kcl-errors.txt)"
exit $status
