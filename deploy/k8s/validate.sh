#!/bin/sh
# Static validation of the Helm chart, offline: helm lint and helm template
# for the default, dev and prod values, then kubeconform -strict on the
# rendered manifests when KUBECONFORM is set.
#
#   deploy/k8s/validate.sh [out-dir]
#   KUBECONFORM=/path/kubeconform SCHEMAS=/path/schemas deploy/k8s/validate.sh out
#
# SCHEMAS holds the JSON schemas of the CRDs, named <kind>_<version>.json
# (foundationdbcluster_v1beta2.json, foundationdbbackup_v1beta2.json, servicemonitor_v1.json). They are made
# with deploy/k8s/crd-schemas.py from:
#   fdb-kubernetes-operator v2.41.0, config/crd/bases/apps.foundationdb.org_foundationdbclusters.yaml
#     and apps.foundationdb.org_foundationdbbackups.yaml
#   prometheus-operator v0.80.1, example/prometheus-operator-crd/monitoring.coreos.com_servicemonitors.yaml
#
# Nothing here talks to a cluster: KUBECONFIG points to /dev/null and no
# command uses --validate, lookup or a kube context.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${1:-$(mktemp -d)}
mkdir -p "$out"
export KUBECONFIG=/dev/null
unset HELM_KUBECONTEXT HELM_KUBEAPISERVER HELM_KUBETOKEN 2>/dev/null || true
chart=$here/dynafdb
for v in default dev prod; do
  set --
  [ "$v" = default ] || set -- -f "$chart/values-$v.yaml"
  helm lint "$chart" "$@" >"$out/lint-$v.txt" 2>/dev/null || { cat "$out/lint-$v.txt"; exit 1; }
  tail -1 "$out/lint-$v.txt"
  helm template "$v" "$chart" -n dynafdb "$@" 2>/dev/null >"$out/$v.yaml"
  echo "rendered $out/$v.yaml"
done
if [ -n "${KUBECONFORM:-}" ]; then
  for v in default dev prod; do
    "$KUBECONFORM" -strict -summary -kubernetes-version "${KUBE_VERSION:-1.30.0}" \
      -schema-location default -schema-location "${SCHEMAS:?SCHEMAS}/{{ .ResourceKind }}_{{ .ResourceAPIVersion }}.json" \
      "$out/$v.yaml"
  done
fi
