{{/*
Expand the name of the chart.
*/}}
{{- define "olake.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "olake.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "olake.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "olake.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
olake.io/part-of: olake
{{- end }}

{{/*
Create the name of the service account to use for olake-workers
*/}}
{{- define "olake.workerServiceAccountName" -}}
{{- default (printf "%s-workers" (include "olake.fullname" .)) .Values.olakeWorker.serviceAccount.name }}
{{- end }}

{{/*
Create the name of the service account to use for Fusion
*/}}
{{- define "olake.fusionServiceAccountName" -}}
{{- if .Values.fusion.serviceAccount.create }}
{{- default (printf "%s-fusion" (include "olake.fullname" .)) .Values.fusion.serviceAccount.name }}
{{- else }}
{{- .Values.fusion.serviceAccount.name | default "default" }}
{{- end }}
{{- end }}

{{/*
Create the name of the service account to use for job pods
*/}}
{{- define "olake.jobServiceAccountName" -}}
{{- if .Values.global.jobServiceAccount.name }}
{{- .Values.global.jobServiceAccount.name }}
{{- else if .Values.global.jobServiceAccount.create }}
{{- printf "%s-job" (include "olake.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- "" }}
{{- end }}
{{- end }}

{{/*
Service account used by the olake-ui pod (job SA when present, else the GitOps UI SA: created by the
chart, or an existing one named in gitops.serviceAccount.name). GitOps never falls back to the
namespace default SA, since its Role grants write on Secrets.
*/}}
{{- define "olake.uiServiceAccountName" -}}
{{- if (include "olake.jobServiceAccountName" .) }}
{{- include "olake.jobServiceAccountName" . }}
{{- else if .Values.gitops.enabled }}
{{- if .Values.gitops.serviceAccount.create }}
{{- default (printf "%s-ui" (include "olake.fullname" .)) .Values.gitops.serviceAccount.name }}
{{- else if .Values.gitops.serviceAccount.name }}
{{- .Values.gitops.serviceAccount.name }}
{{- else }}
{{- fail "gitops.enabled requires a ServiceAccount for olake-ui: set gitops.serviceAccount.create: true, gitops.serviceAccount.name to an existing ServiceAccount, or global.jobServiceAccount" }}
{{- end }}
{{- else }}
{{- "" }}
{{- end }}
{{- end }}

{{/*
Worker/UI probe shell: include shared-storage write only in NFS mode.
*/}}
{{- define "olake.workerReadinessProbeShell" -}}
{{- if eq (include "olake.storageMode" .) "nfs" }}echo ok > /data/olake-jobs/.healthcheck && {{ end }}wget -q --spider --timeout=2 http://localhost:8090/ready
{{- end -}}

{{- define "olake.workerLivenessProbeShell" -}}
{{- if eq (include "olake.storageMode" .) "nfs" }}echo ok > /data/olake-jobs/.healthcheck && {{ end }}wget -q --spider --timeout=2 http://localhost:8090/health
{{- end -}}

{{- define "olake.uiProbeShell" -}}
{{- if eq (include "olake.storageMode" .) "nfs" }}echo ok > /tmp/olake-config/.healthcheck-ui && {{ end }}nc -z localhost {{ .Values.olakeUI.env.HTTP_PORT | default "8000" }}
{{- end -}}

{{/*
S3 log file storage: in-cluster MinIO (minio.enabled: true) or external S3 (minio.enabled: false).
External covers AWS S3 (no endpoint) and S3-compatible stores like GCS or external MinIO (endpoint set).
*/}}
{{- define "olake.minio.serviceName" -}}
{{- printf "%s-minio" (include "olake.fullname" .) -}}
{{- end -}}

{{- define "olake.minio.secretName" -}}
{{- printf "%s-minio-secret" (include "olake.fullname" .) -}}
{{- end -}}

{{/* "true" when the in-cluster MinIO is installed: s3 mode with minio.enabled. */}}
{{- define "olake.minioEnabled" -}}
{{- and .Values.minio.enabled (eq (include "olake.storageMode" .) "s3") -}}
{{- end -}}

{{/*
Fail when a value still sits under s3LogFileStorage.minio, the place of the minio key before 0.0.42.
Ignoring it could turn MinIO back on or change its login. `helm upgrade --reuse-values` always passes
the old defaults, so a block that only holds those is accepted.
*/}}
{{- define "olake.validateMinioKey" -}}
{{- with .Values.s3LogFileStorage.minio -}}
{{- $old := dict
  "enabled" true
  "auth" (dict "rootUser" "olake" "rootPassword" "password")
  "persistence" (dict "size" "20Gi")
  "image" (dict "repository" "olakego/minio" "tag" "RELEASE.2025-04-03T14-56-28Z" "pullPolicy" "IfNotPresent")
  "resources" dict "nodeSelector" dict "tolerations" list "affinity" dict
  "podAnnotations" dict "podLabels" dict "securityContext" dict
-}}
{{- if ne (toJson $old) (toJson (mergeOverwrite (deepCopy $old) (deepCopy .))) -}}
{{- fail "s3LogFileStorage.minio moved to the top-level key minio in chart 0.0.42. Move your settings there with the same names, for example s3LogFileStorage.minio.enabled becomes minio.enabled. If the old values come from the previous release, also pass --set s3LogFileStorage.minio=null" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Empty for AWS S3, the SDK resolves the regional endpoint itself. */}}
{{- define "olake.s3Endpoint" -}}
{{- if .Values.minio.enabled -}}
{{- printf "http://%s.%s.svc.cluster.local:9000" (include "olake.minio.serviceName" .) (include "olake.namespace" .) -}}
{{- else -}}
{{- .Values.s3LogFileStorage.external.endpoint -}}
{{- end -}}
{{- end -}}

{{/* Empty when external.role.enabled; access then comes from IRSA / Pod Identity. */}}
{{- define "olake.s3CredentialsSecretName" -}}
{{- if .Values.minio.enabled -}}
{{- include "olake.minio.secretName" . -}}
{{- else if not .Values.s3LogFileStorage.external.role.enabled -}}
{{- .Values.s3LogFileStorage.external.existingSecret -}}
{{- end -}}
{{- end -}}

{{/*
Log storage mode from global.logFileStorageMode (default nfs).
When s3, validates s3LogFileStorage is complete before render.
*/}}
{{- define "olake.storageMode" -}}
{{- include "olake.validateMinioKey" . -}}
{{- $mode := .Values.global.logFileStorageMode | default "nfs" -}}
{{- if eq $mode "s3" -}}
{{- $s3 := .Values.s3LogFileStorage -}}
{{- if not (and $s3.bucket $s3.region) -}}
{{- fail "s3LogFileStorage.bucket and s3LogFileStorage.region are required when global.logFileStorageMode is s3" -}}
{{- end -}}
{{- if not (or .Values.minio.enabled $s3.external.role.enabled $s3.external.existingSecret) -}}
{{- fail "S3 credentials are required when minio.enabled is false; set s3LogFileStorage.external.existingSecret or s3LogFileStorage.external.role.enabled (IRSA / EKS Pod Identity)" -}}
{{- end -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{/*
S3 IRSA annotations for external log storage (worker, job and Fusion service accounts).
Returns a YAML map when active, empty otherwise.
*/}}
{{- define "olake.s3IRSAAnnotations" -}}
{{- if and (eq (include "olake.storageMode" .) "s3") (not .Values.minio.enabled) .Values.s3LogFileStorage.external.role.enabled }}
{{- .Values.s3LogFileStorage.external.role.annotations | default dict | toYaml }}
{{- end }}
{{- end -}}

{{/*
S3 log file storage environment variables for olake-global-env.
*/}}
{{- define "olake.storageEnv" -}}
{{- if eq (include "olake.storageMode" .) "s3" }}
OLAKE_S3_BUCKET: {{ required "s3LogFileStorage.bucket is required when S3 log storage is active" .Values.s3LogFileStorage.bucket | quote }}
OLAKE_S3_REGION: {{ required "s3LogFileStorage.region is required when S3 log storage is active" .Values.s3LogFileStorage.region | quote }}
{{- if .Values.s3LogFileStorage.prefix }}
OLAKE_S3_PREFIX: {{ .Values.s3LogFileStorage.prefix | quote }}
{{- end }}
{{- $endpoint := include "olake.s3Endpoint" . -}}
{{- if $endpoint }}
OLAKE_S3_ENDPOINT: {{ $endpoint | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
Shared storage PVC name
*/}}
{{- define "olake.sharedStoragePVC" -}}
{{- if .Values.nfsServer.enabled -}}
olake-shared-storage
{{- else -}}
{{- .Values.nfsServer.external.name | default "olake-shared-storage" -}}
{{- end -}}
{{- end -}}

{{/*
Fail when a <component>.extraVolumeMounts entry names no volume in that pod.
Takes a dict: component (values key), builtins (volume names the template defines), volumes, mounts.
*/}}
{{- define "olake.validateExtraVolumeMounts" -}}
{{- $names := .builtins -}}
{{- range .volumes -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- range .mounts -}}
{{- if not (has .name $names) -}}
{{- fail (printf "%s.extraVolumeMounts entry %q matches no volume; available: %s" $.component .name (join ", " $names)) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Get the namespace name
*/}}
{{- define "olake.namespace" -}}
{{- .Release.Namespace -}}
{{- end -}}

{{/*
Calculate shared storage size based on NFS server backing storage
Reserves 2Gi for filesystem overhead
*/}}
{{- define "olake.sharedStorageSize" -}}
{{- $nfsSize := .Values.nfsServer.persistence.size | default "20Gi" -}}
{{- $sizeValue := regexReplaceAll "([0-9]+).*" $nfsSize "${1}" | int -}}
{{- $sizeUnit := regexReplaceAll "[0-9]+(.*)" $nfsSize "${1}" -}}
{{- $adjustedSize := sub $sizeValue 2 -}}
{{- printf "%d%s" $adjustedSize $sizeUnit -}}
{{- end -}}

{{/*
Return the container registry base URL.
Uses CONTAINER_REGISTRY_BASE from global.env if set, otherwise defaults to docker.io
*/}}
{{- define "olake.registryBase" -}}
{{- .Values.global.env.CONTAINER_REGISTRY_BASE | default "docker.io" -}}
{{- end -}}

{{/*
Return the PostgreSQL secret name
*/}}
{{- define "olake.postgresql.secretName" -}}
{{- if .Values.postgresql.enabled }}
{{- printf "%s-postgresql-secret" (include "olake.fullname" .) }}
{{- else if .Values.postgresql.external.existingSecret }}
{{- .Values.postgresql.external.existingSecret }}
{{- else }}
{{- printf "%s-external-postgresql" (include "olake.fullname" .) }}
{{- end }}
{{- end }}

{{/*
Return the Temporal secret name
*/}}
{{- define "olake.temporal.secretName" -}}
{{- if .Values.temporal.external.existingSecret }}
{{- .Values.temporal.external.existingSecret }}
{{- else }}
{{- printf "%s-external-temporal" (include "olake.fullname" .) }}
{{- end }}
{{- end }}

{{/*
"true", "false", or "" when unset (null or an empty string). Also accepts the strings "true" and
"false" (--set-string, Argo CD forceString), and fails on any other value.
*/}}
{{- define "olake.parseBool" -}}
{{- $v := .value -}}
{{- if kindIs "bool" $v -}}
{{- $v -}}
{{- else if and (kindIs "string" $v) (has (lower $v) (list "true" "false")) -}}
{{- lower $v -}}
{{- else if not (or (kindIs "invalid" $v) (eq (toString $v) "")) -}}
{{- fail (printf "%s must be true or false, got %q" .key (toString $v)) -}}
{{- end -}}
{{- end -}}

{{/*
Ingestion (olake-workers, Temporal, Elasticsearch): "true" unless ingestion.enabled is false. Fusion-only
installs set it to false. The job ServiceAccount still renders, since olake-ui runs as it.
*/}}
{{- define "olake.ingestionEnabled" -}}
{{- include "olake.parseBool" (dict "key" "ingestion.enabled" "value" (.Values.ingestion | default dict).enabled) | default "true" -}}
{{- end -}}

{{/*
A Fusion installed with the separate fusion chart: "true" or "false". `helm upgrade --reuse-values` from
an older chart has no fusion.external, which means false.
*/}}
{{- define "olake.fusionExternal" -}}
{{- include "olake.parseBool" (dict "key" "fusion.external.enabled" "value" (.Values.fusion.external | default dict).enabled) | default "false" -}}
{{- end -}}

{{/*
Fusion (compaction server + Spark optimizer): "true" or "false".
fusion.enabled set to true/false wins. When it is unset (null, the default), Fusion is on, except
for an upgrade of a release that has no Fusion yet: that release stays without Fusion, so existing
ingestion-only installs do not change on upgrade. "Upgrade" is only detected when Helm can see the
cluster (kube-root-ca.crt exists in every namespace); `helm template` and Argo CD render without the
cluster and therefore get Fusion on. The same goes for `helm upgrade --dry-run` (client-side) and
helm-diff, which show Fusion being added when the real upgrade does not add it; `--dry-run=server` is
accurate. The check looks for the "<fullname>-fusion" Deployment, so changing fullnameOverride or
nameOverride on upgrade (with fusion.enabled unset) removes Fusion.
fusion.external.enabled turns the Fusion of this release off: two Fusion servers must not share a database.
*/}}
{{- define "olake.fusionEnabled" -}}
{{- $v := include "olake.parseBool" (dict "key" "fusion.enabled" "value" .Values.fusion.enabled) -}}
{{- if eq (include "olake.fusionExternal" .) "true" -}}
{{- if eq $v "true" -}}
{{- fail "fusion.enabled and fusion.external.enabled are both true. Set fusion.enabled to false to use the separate fusion chart, or fusion.external.enabled to false to use the Fusion of this release" -}}
{{- end -}}
false
{{- else if $v -}}
{{- $v -}}
{{- else if and .Release.IsUpgrade (lookup "v1" "ConfigMap" .Release.Namespace "kube-root-ca.crt") (not (lookup "apps/v1" "Deployment" .Release.Namespace (printf "%s-fusion" (include "olake.fullname" .)))) -}}
false
{{- else -}}
true
{{- end -}}
{{- end -}}

{{/*
Fills the dict that the templates of the fusion chart take (see helm/fusion/templates/_helpers.tpl) with
the names and settings of this release. It holds "root" on entry.
*/}}
{{- define "olake.fusionContext" -}}
{{- $root := .root }}
{{- $v := $root.Values }}
{{- $name := printf "%s-fusion" (include "olake.fullname" $root) }}

{{- $auth := dict "create" true "secret" $name "keys" (dict "username" "AdminUsername" "password" "AdminPassword") "username" $v.olakeUI.initUser.adminUser.username "password" $v.olakeUI.initUser.adminUser.password }}
{{- with $v.olakeUI.initUser.existingSecret }}
{{- $keys := $v.olakeUI.initUser.secretKeys }}
{{- $auth = dict "create" false "secret" . "keys" (dict "username" (required "A username key must be provided in olakeUI.initUser.secretKeys" $keys.username) "password" (required "A password key must be provided in olakeUI.initUser.secretKeys" $keys.password)) }}
{{- end }}

{{- $pg := dict "secret" (include "olake.postgresql.secretName" $root) "image" $v.postgresql.image "urlFromSecret" false }}
{{- if $v.postgresql.enabled }}
{{- $_ := set $pg "keys" (dict "host" "host" "port" "port" "username" "username" "password" "password" "database" "fusion_database") }}
{{- $_ := set $pg "url" "jdbc:postgresql://postgresql:5432/fusion" }}
{{- else }}
{{- $k := $v.postgresql.external.secretKeys }}
{{- $p := $v.postgresql.external.properties }}
{{- $_ := set $pg "keys" (dict "host" $k.host "port" $k.port "username" $k.username "password" $k.password "database" $k.fusion_database) }}
{{- $_ := set $pg "url" (printf "jdbc:postgresql://%s:%s/%s" $p.host ($p.port | toString) ($p.fusion_database | default "fusion")) }}
{{- if $v.postgresql.external.existingSecret }}
{{- $_ := set $pg "urlFromSecret" true }}
{{- else }}
{{- $_ := set $pg "database" ($p.fusion_database | default "fusion") }}
{{- end }}
{{- end }}

{{- $storage := dict "mode" (include "olake.storageMode" $root) }}
{{- if eq $storage.mode "s3" }}
{{- $s3 := $v.s3LogFileStorage }}
{{- $storage = dict "mode" "s3" "bucket" $s3.bucket "region" $s3.region "prefix" $s3.prefix "endpoint" (include "olake.s3Endpoint" $root) "secret" (include "olake.s3CredentialsSecretName" $root) }}
{{- else }}
{{- $_ := set $storage "claim" (include "olake.sharedStoragePVC" $root) }}
{{- end }}

{{- /* On the same annotation, fusion wins (Glue IRSA, etc.), then the job ServiceAccount, then S3 log storage IRSA. */}}
{{- $annotations := include "olake.s3IRSAAnnotations" $root | fromYaml | default dict }}
{{- if $v.global.jobServiceAccount.create }}
{{- $annotations = mergeOverwrite $annotations (deepCopy ($v.global.jobServiceAccount.annotations | default dict)) }}
{{- end }}
{{- $annotations = mergeOverwrite $annotations (deepCopy ($v.fusion.serviceAccount.annotations | default dict)) }}

{{- $_ := set . "values" $v.fusion }}
{{- $_ := set . "name" $name }}
{{- $_ := set . "nameLabel" (printf "%s-fusion" (include "olake.name" $root)) }}
{{- $_ := set . "labels" (include "olake.labels" $root | fromYaml) }}
{{- $_ := set . "serviceAccountCreate" $v.fusion.serviceAccount.create }}
{{- $_ := set . "serviceAccountName" (include "olake.fusionServiceAccountName" $root) }}
{{- $_ := set . "serviceAccountAnnotations" $annotations }}
{{- $_ := set . "auth" $auth }}
{{- $_ := set . "postgresql" $pg }}
{{- $_ := set . "storage" $storage }}
{{- $_ := set . "checksums" dict }}
{{- end -}}
