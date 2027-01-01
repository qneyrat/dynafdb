{{/* Names */}}
{{- define "dynafdb.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dynafdb.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "dynafdb.fdbClusterName" -}}
{{- default (printf "%s-fdb" .Release.Name) .Values.fdb.clusterName | trunc 50 | trimSuffix "-" -}}
{{- end -}}

{{- define "dynafdb.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "dynafdb.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "dynafdb.fdbServiceAccountName" -}}
{{- default (printf "%s-fdb" (include "dynafdb.fullname" .)) .Values.fdb.serviceAccount.name -}}
{{- end -}}

{{/* Labels */}}
{{- define "dynafdb.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ include "dynafdb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: dynafdb
{{- end -}}

{{/* Selector of every dynafdb pod (both roles): used by the FDB NetworkPolicy. */}}
{{- define "dynafdb.podSelector" -}}
app.kubernetes.io/name: {{ include "dynafdb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Labels of the backup agents, allowed in by the FDB NetworkPolicy. */}}
{{- define "dynafdb.fdbBackupSelector" -}}
app.kubernetes.io/name: {{ include "dynafdb.name" . }}-backup
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "dynafdb.selectorLabels" -}}
{{ include "dynafdb.podSelector" .root }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "dynafdb.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{/* Arguments common to both roles. */}}
{{- define "dynafdb.commonArgs" -}}
- -cluster-file=/var/dynamic-conf/fdb.cluster
- -cell={{ .Values.dynafdb.cell }}
- -region={{ .Values.dynafdb.region }}
- -account={{ .Values.dynafdb.account }}
- -log-level={{ .Values.dynafdb.logLevel }}
- -fdb-retry-budget={{ .Values.dynafdb.fdbRetryBudget }}
{{- if .Values.dynafdb.admin.enabled }}
- -admin-listen=:{{ .Values.dynafdb.admin.port }}
{{- else }}
- -admin-listen=
{{- end }}
- -audit-log={{ .Values.dynafdb.auditLog }}
{{- with .Values.dynafdb.s3Buckets }}
- {{ printf "-s3-buckets=%s" (join "," .) | quote }}
{{- end }}
{{- if .Values.dynafdb.masterKey.secretName }}
- -master-key-file=/etc/dynafdb/master-key/{{ .Values.dynafdb.masterKey.key }}
{{- end }}
{{- range .Values.dynafdb.extraArgs }}
- {{ . | quote }}
{{- end }}
{{- end -}}

{{/* Environment common to both roles. */}}
{{- define "dynafdb.env" -}}
- name: FDB_CLUSTER_FILE
  value: /var/dynamic-conf/fdb.cluster
- name: FDB_NETWORK_OPTION_TRACE_LOG_GROUP
  value: {{ include "dynafdb.fullname" . }}
{{- if .Values.fdb.extraClientVersions }}
- name: FDB_NETWORK_OPTION_EXTERNAL_CLIENT_DIRECTORY
  value: /var/dynamic-conf/lib/multiversion
{{- end }}
- name: GOMEMLIMIT
  valueFrom:
    resourceFieldRef:
      resource: limits.memory
{{- if .Values.dynafdb.masterKey.secretName }}
# For dynafdbctl, run in a pod with kubectl exec.
- name: DYNAFDB_MASTER_KEYS
  valueFrom:
    secretKeyRef:
      name: {{ .Values.dynafdb.masterKey.secretName }}
      key: {{ .Values.dynafdb.masterKey.key }}
{{- end }}
{{- if .Values.fdb.tls.secretName }}
{{ include "dynafdb.fdbTLSEnv" . }}
{{- end }}
{{- with .Values.dynafdb.env }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
Init containers: copy the cluster file from the operator's ConfigMap into a
writable emptyDir (the client rewrites it when coordinators change), and
the extra client libraries for the multi-version client. Same arguments as
the operator's config/samples/client.yaml (v2.41.0).
*/}}
{{- define "dynafdb.initContainers" -}}
- name: fdb-cluster-file
  image: {{ printf "%s:%s" .Values.fdb.monitorImage.repository (default .Values.fdb.version .Values.fdb.monitorImage.tag) }}
  args:
    - --copy-file
    - fdb.cluster
    - --require-not-empty
    - fdb.cluster
    - --input-dir
    - /var/input-files
    - --output-dir
    - /var/output-files
    - --mode
    - init
  securityContext:
    {{- toYaml .Values.securityContext | nindent 4 }}
  resources:
    requests: {cpu: 10m, memory: 32Mi}
    limits: {memory: 64Mi}
  volumeMounts:
    - name: config-map
      mountPath: /var/input-files
    - name: dynamic-conf
      mountPath: /var/output-files
{{- range .Values.fdb.extraClientVersions }}
- name: {{ printf "fdb-client-%s" (.version | replace "." "-") }}
  image: {{ printf "%s:%s" $.Values.fdb.monitorImage.repository .monitorTag }}
  args:
    - --copy-library
    - {{ .version | quote }}
    - --output-dir
    - /var/output-files
    - --mode
    - init
  securityContext:
    {{- toYaml $.Values.securityContext | nindent 4 }}
  resources:
    requests: {cpu: 10m, memory: 32Mi}
    limits: {memory: 64Mi}
  volumeMounts:
    - name: dynamic-conf
      mountPath: /var/output-files
{{- end }}
{{- end -}}

{{- define "dynafdb.volumes" -}}
- name: config-map
  configMap:
    name: {{ printf "%s-config" (include "dynafdb.fdbClusterName" .) }}
    items:
      - key: cluster-file
        path: fdb.cluster
- name: dynamic-conf
  emptyDir: {}
- name: tmp
  emptyDir: {}
{{- if .Values.dynafdb.masterKey.secretName }}
- name: master-key
  secret:
    secretName: {{ .Values.dynafdb.masterKey.secretName }}
    defaultMode: 0440
{{- end }}
{{- if .Values.fdb.tls.secretName }}
- name: fdb-tls
  secret:
    secretName: {{ default .Values.fdb.tls.secretName .Values.fdb.tls.clientSecretName }}
    defaultMode: 0440
{{- end }}
{{- end -}}

{{/* Certificate, key and CA of an FDB process or client (mutual TLS). */}}
{{- define "dynafdb.fdbTLSEnv" -}}
- name: FDB_TLS_CERTIFICATE_FILE
  value: /var/fdb-tls/tls.crt
- name: FDB_TLS_KEY_FILE
  value: /var/fdb-tls/tls.key
- name: FDB_TLS_CA_FILE
  value: /var/fdb-tls/ca.crt
{{- end -}}

{{- define "dynafdb.volumeMounts" -}}
- name: dynamic-conf
  mountPath: /var/dynamic-conf
- name: tmp
  mountPath: /tmp
{{- if .Values.dynafdb.masterKey.secretName }}
- name: master-key
  mountPath: /etc/dynafdb/master-key
  readOnly: true
{{- end }}
{{- if .Values.fdb.tls.secretName }}
- name: fdb-tls
  mountPath: /var/fdb-tls
  readOnly: true
{{- end }}
{{- end -}}

{{/* Probes: /healthz and /readyz on the admin port, TCP without it. */}}
{{- define "dynafdb.probes" -}}
{{- if .root.Values.dynafdb.admin.enabled }}
startupProbe:
  httpGet: {path: /healthz, port: admin}
  periodSeconds: 2
  failureThreshold: 30
livenessProbe:
  httpGet: {path: /healthz, port: admin}
  periodSeconds: 10
  timeoutSeconds: 2
  failureThreshold: 3
{{- if .readiness }}
readinessProbe:
  httpGet: {path: /readyz, port: admin}
  periodSeconds: 5
  timeoutSeconds: 2
  failureThreshold: 2
{{- end }}
{{- else if .readiness }}
readinessProbe:
  tcpSocket: {port: http}
  periodSeconds: 5
livenessProbe:
  tcpSocket: {port: http}
  periodSeconds: 10
{{- end }}
{{- end -}}
