#!/bin/sh
# Starts a local FoundationDB cluster (FDB_PROCS processes, single redundancy) then runs CMD.
set -eu

FDB_PROCS="${FDB_PROCS:-3}"
CLUSTER_FILE=/etc/foundationdb/fdb.cluster
[ -f "$CLUSTER_FILE" ] || echo "dev:dynafdb@127.0.0.1:4500" > "$CLUSTER_FILE"

fdbserver_bin=$(command -v fdbserver || echo /usr/sbin/fdbserver)
i=0
while [ "$i" -lt "$FDB_PROCS" ]; do
  port=$((4500 + i))
  mkdir -p "/var/lib/foundationdb/data/$port"
  "$fdbserver_bin" -p "127.0.0.1:$port" -C "$CLUSTER_FILE" \
    -d "/var/lib/foundationdb/data/$port" -L /var/log/foundationdb \
    --knob_disable_posix_kernel_aio=1 >/dev/null 2>&1 &
  i=$((i + 1))
done

# First boot: create the database. Later boots: data dir already holds it.
n=0
until fdbcli -C "$CLUSTER_FILE" --exec "status minimal" --timeout 3 2>/dev/null | grep -q "available"; do
  if [ ! -f /var/lib/foundationdb/.configured ]; then
    fdbcli -C "$CLUSTER_FILE" --exec "configure new single ssd" --timeout 10 >/dev/null 2>&1 && touch /var/lib/foundationdb/.configured || true
  fi
  n=$((n + 1))
  [ "$n" -gt 60 ] && { echo "FoundationDB did not become available" >&2; exit 1; }
  sleep 1
done
echo "FoundationDB ready ($FDB_PROCS processes)"

exec "$@"
