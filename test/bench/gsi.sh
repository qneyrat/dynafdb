#!/bin/sh
# Measurement 3: cost of GSIs on writes. Three tables with 0, 1 and 5 GSIs
# (gsi<i> on attribute g<i>, projection ALL), the same items everywhere
# (g0..g4 always written, ~1050 bytes), KEYS keys preloaded, then
# workload W: PutItem over existing keys with new g values (each GSI
# entry moves), CLIENTS clients, PODS api processes.
#   PODS=2 CLIENTS="32" KEYS=20000 test/bench/gsi.sh
. "$(dirname "$0")/lib.sh"
PODS=${PODS:-2} CLIENTS=${CLIENTS:-32} KEYS=${KEYS:-20000}
bench_build
cluster_start "$PODS"
for g in 0 1 5; do
  t=bench_gsi$g
  "$BENCH" create -endpoints "$ENDPOINTS" -table "$t" -gsi "$g"
  "$BENCH" load -client raw -endpoints "$ENDPOINTS" -table "$t" -records "$KEYS" -clients 16 -gsi-attrs 5 >/dev/null
  for n in $CLIENTS; do
    run_one "m3-g$g-c$n" -client raw -table "$t" -workload W -gsi-attrs 5 -clients "$n"
  done
  "$BENCH" drop -endpoints "$ENDPOINTS" -table "$t"
done
cluster_stop
