#!/bin/sh
# Measurement 5: DeleteTable of the YCSB table (~1 GB): time of the call,
# time until DescribeTable says the table is gone, then FDB's view of the
# space (sum of key-value sizes, disk used, per-process stored bytes) every
# 10 s for WATCH seconds, and the size of the volume image on the host.
#   TABLE=bench_ycsb WATCH=180 test/bench/drop.sh
. "$(dirname "$0")/lib.sh"
TABLE=${TABLE:-bench_ycsb} WATCH=${WATCH:-180}
vol="$HOME/Library/Application Support/com.apple.container/volumes/dynafdb-fdb"
bench_build
cluster_start 1
space() {
  container exec "$c" fdbcli --exec "status json" 2>/dev/null | python3 -c '
import json,sys,time
d=json.load(sys.stdin)["cluster"]
kv=d["data"]["total_kv_size_bytes"]; disk=d["data"]["total_disk_used_bytes"]
st=sum(r.get("stored_bytes",0) for p in d["processes"].values() for r in p["roles"] if r["role"]=="storage")
print("%s kv=%.1fMB disk=%.1fMB stored=%.1fMB" % (time.strftime("%H:%M:%S"), kv/1e6, disk/1e6, st/1e6))'
}
{
  echo "before: $(space) host-volume=$(du -sm "$vol" | cut -f1)MB"
  "$BENCH" drop -endpoints "$ENDPOINTS" -table "$TABLE" -out "$OUT/m5-drop.json"
  t=0
  while [ "$t" -lt "$WATCH" ]; do sleep 10; t=$((t + 10)); echo "t+${t}s: $(space)"; done
  echo "after: host-volume=$(du -sm "$vol" | cut -f1)MB"
  container exec "$c" sh -c 'du -sm /var/lib/foundationdb/data/*'
} | tee "$OUT/m5-drop.txt"
cluster_stop
