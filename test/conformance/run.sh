#!/bin/sh
# Run the external black-box suites (ExtendDB, ScyllaDB Alternator 6.2.3)
# against DynamoDB Local and dynafdb, and print a passed/failed table per file.
# See test/conformance/README.md.
#
#   test/conformance/run.sh                 fetch, run both targets, report
#   test/conformance/run.sh fetch           fetch the suites only
#   test/conformance/run.sh local|dynafdb   run one target (then: report)
#   test/conformance/run.sh report          table from the last results
#
# Environment:
#   LOCAL_URL    DynamoDB Local (default http://localhost:8001)
#   DYNAFDB_URL  dynafdb (default http://localhost:8000; scripts/dev-serve)
#   PY           python with boto3 + pytest (default ~/Dev/perso/dynafdb-tools/.venv/bin/python)
#   JOBS         test files run in parallel (default 8)
#   SUITES       comma-separated subset of extenddb,extenddb-py,alternator
#   FILES        regexp on test file names
#   RESUME       set: keep earlier results and run only the files without any
#   CONFORMANCE_OUT  results directory (default tmp/conformance)
#   CONFORMANCE_ACCESS_KEY, CONFORMANCE_SECRET_KEY  the key the suites sign
#                with (default x, x; a real one for a server with -auth sigv4)
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
tmp=${CONFORMANCE_TMP:-$root/tmp}
out=${CONFORMANCE_OUT:-$tmp/conformance}
export CONFORMANCE_TMP=$tmp CONFORMANCE_OUT=$out
PY=${PY:-$HOME/Dev/perso/dynafdb-tools/.venv/bin/python}
export PY
LOCAL_URL=${LOCAL_URL:-http://localhost:8001}
DYNAFDB_URL=${DYNAFDB_URL:-http://localhost:8000}
JOBS=${JOBS:-8}

# Pinned versions. ExtendDB is Apache-2.0. Alternator's tests are AGPL-3.0
# up to Scylla 6.2 (later versions: ScyllaDB Source-Available License, not
# used). Both are cloned under tmp/ and never copied into this repository.
EXTENDDB_REPO=https://github.com/ExtendDB/extenddb
EXTENDDB_REV=53bae2213119b9560aaeb545a1f912add61e314a
SCYLLA_REPO=https://github.com/scylladb/scylladb
SCYLLA_TAG=scylla-6.2.3

fetch() {
  mkdir -p "$tmp"
  if [ ! -d "$tmp/extenddb/.git" ]; then
    git init -q "$tmp/extenddb"
    git -C "$tmp/extenddb" remote add origin "$EXTENDDB_REPO"
  fi
  if [ "$(git -C "$tmp/extenddb" rev-parse HEAD 2>/dev/null || true)" != "$EXTENDDB_REV" ]; then
    git -C "$tmp/extenddb" fetch -q --depth 1 origin "$EXTENDDB_REV"
    git -C "$tmp/extenddb" checkout -q --detach FETCH_HEAD
  fi
  a=$tmp/alternator-agpl
  if [ ! -d "$a/.git" ]; then
    git clone -q --depth 1 --branch "$SCYLLA_TAG" --filter=blob:none --sparse "$SCYLLA_REPO" "$a"
    git -C "$a" sparse-checkout set test/alternator test/pylib
  fi
  # The harness checks after each test that GET / answers 2xx (Scylla's
  # health check). DynamoDB Local answers 400 there: accept any non-5xx.
  f=$a/test/alternator/conftest.py
  if grep -q '        assert response.ok$' "$f"; then
    sed -i.orig 's/^        assert response.ok$/        assert response.status_code < 500/' "$f"
  fi
  # Table names are alternator_Test_<milliseconds>, unique within one
  # pytest process only. The files run in parallel (JOBS) and a fast
  # server lets two processes create a table in the same millisecond:
  # "Cannot create preexisting table" (seen 22/12/2026 on
  # test_list_streams_paged_with_new_table, which creates 34 tables). A
  # fixed-width PID suffix makes them unique across processes.
  f=$a/test/alternator/util.py
  if grep -q '^    return test_table_prefix + str(current_ms)$' "$f"; then
    sed -i.orig 's/^    return test_table_prefix + str(current_ms)$/    return test_table_prefix + str(current_ms) + "_%07d" % __import__("os").getpid()/' "$f"
  fi
}

run() { # target url
  [ -n "${RESUME:-}" ] || rm -rf "${out:?}/$1"
  "$PY" "$here/conformance.py" run --target "$1" --url "$2" -j "$JOBS" \
    ${SUITES:+--suites "$SUITES"} ${FILES:+--files "$FILES"} ${RESUME:+--resume}
}

report() {
  "$PY" "$here/conformance.py" report --ref local --target dynafdb \
    --markdown "$out/report.md" --failures "$out/dynafdb-failures.tsv" \
    --service-markdown "$out/service.md" --service-failures "$out/service-failures.tsv"
  echo "table: $out/report.md; dynafdb failures (reference tests only): $out/dynafdb-failures.tsv"
  echo "service score: $out/service.md; its failures: $out/service-failures.tsv"
}

case "${1:-all}" in
  fetch) fetch ;;
  local) fetch; run local "$LOCAL_URL" ;;
  dynafdb) fetch; run dynafdb "$DYNAFDB_URL" ;;
  report) report ;;
  all) fetch; run local "$LOCAL_URL"; run dynafdb "$DYNAFDB_URL"; report ;;
  *) sed -n '2,20p' "$0" >&2; exit 2 ;;
esac
