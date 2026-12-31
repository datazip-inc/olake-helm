{{/* Helpers of a Fusion installed with this chart. olake does not use them. */}}

{{/*
Prefix of every resource name. Cut at 52 characters, so that the longest Service name
("<fullname>-optimizing") stays within the 63 characters Kubernetes allows.
*/}}
{{- define "fusion.fullname" -}}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else if contains $name .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/* "true" when an external PostgreSQL is set in this chart. */}}
{{- define "fusion.ownExternalPostgresql" -}}
{{- $ext := .Values.postgresql.external }}
{{- if or $ext.existingSecret $ext.properties.host }}true{{ end }}
{{- end }}

{{/* "true" when an external S3 is set in this chart. */}}
{{- define "fusion.ownExternalS3" -}}
{{- $ext := .Values.s3LogFileStorage.external }}
{{- if or $ext.existingSecret $ext.role.enabled }}true{{ end }}
{{- end }}

{{/* "true" when this chart installs its own PostgreSQL or MinIO. Never with olakeRelease. */}}
{{- define "fusion.postgresqlEnabled" -}}
{{- and .Values.postgresql.enabled (not .Values.olakeRelease) }}
{{- end }}
{{- define "fusion.minioEnabled" -}}
{{- and .Values.minio.enabled (not .Values.olakeRelease) }}
{{- end }}

{{- define "fusion.postgresqlArgs" -}}
name: {{ include "fusion.fullname" . }}-postgresql
secretName: {{ include "fusion.fullname" . }}-postgresql-secret
database: fusion
{{- end }}
{{- define "fusion.minioArgs" -}}
name: {{ include "fusion.fullname" . }}-minio
secretName: {{ include "fusion.fullname" . }}-minio-secret
nameLabel: {{ default .Chart.Name .Values.nameOverride }}-minio
{{- end }}

{{/*
What the olake release uses, as YAML: its ConfigMap "olake-fusion-source", which olake creates with
fusion.external.enabled. "helm template" and Argo CD cannot look at the cluster and get the names of a
release with the built-in PostgreSQL, MinIO and login.
*/}}
{{- define "fusion.olakeSource" -}}
{{- $ns := .Release.Namespace }}
{{- $release := .Values.olakeRelease }}
{{- if lookup "v1" "ConfigMap" $ns "kube-root-ca.crt" }}
{{- $data := (lookup "v1" "ConfigMap" $ns "olake-fusion-source").data | default dict }}
{{- if ne (get $data "release") $release }}
{{- fail (printf "olakeRelease %q: no olake release with this name shares its settings in namespace %q. Install Fusion in the namespace of OLake, check the name, and first upgrade that release to olake chart 0.0.43 or later with fusion.external.enabled: true" $release $ns) }}
{{- end }}
{{- if and (ne (get $data "storageMode") "s3") (not (include "fusion.ownExternalS3" .)) }}
{{- fail (printf "olakeRelease %q: OLake keeps its logs on NFS, which a separate Fusion cannot use. Set global.logFileStorageMode: s3 in the olake release, or set s3LogFileStorage.external in this chart" $release) }}
{{- end }}
{{- toYaml $data }}
{{- else }}
{{- $olake := ternary $release (printf "%s-olake" $release) (contains "olake" $release) }}
authSecret: {{ $olake }}-fusion
authUsernameKey: AdminUsername
authPasswordKey: AdminPassword
postgresqlSecret: {{ $olake }}-postgresql-secret
postgresqlHostKey: host
postgresqlPortKey: port
postgresqlUsernameKey: username
postgresqlPasswordKey: password
postgresqlDatabaseKey: fusion_database
s3Secret: {{ $olake }}-minio-secret
{{- end }}
{{- end }}

{{/* Fills the dict that the shared templates take (see _helpers.tpl). It holds "root" on entry. */}}
{{- define "fusion.standaloneContext" -}}
{{- $root := .root }}
{{- $v := $root.Values }}
{{- $name := include "fusion.fullname" $root }}
{{- $nameLabel := default $root.Chart.Name $v.nameOverride | trunc 63 | trimSuffix "-" }}
{{- $src := dict }}
{{- if $v.olakeRelease }}
{{- $src = include "fusion.olakeSource" $root | fromYaml }}
{{- end }}

{{- $auth := dict "create" true "secret" (printf "%s-auth" $name) "keys" (dict "username" "AdminUsername" "password" "AdminPassword") "username" $v.auth.adminUser.username "password" $v.auth.adminUser.password }}
{{- if $v.auth.existingSecret }}
{{- $auth = dict "create" false "secret" $v.auth.existingSecret "keys" $v.auth.secretKeys }}
{{- else if $src }}
{{- $auth = dict "create" false "secret" $src.authSecret "keys" (dict "username" $src.authUsernameKey "password" $src.authPasswordKey) }}
{{- end }}

{{- $keys := dict "host" "host" "port" "port" "username" "username" "password" "password" "database" "fusion_database" }}
{{- $pg := dict }}
{{- $ext := $v.postgresql.external }}
{{- if eq (include "fusion.postgresqlEnabled" $root) "true" }}
{{- $args := include "fusion.postgresqlArgs" $root | fromYaml }}
{{- $pg = dict "secret" $args.secretName "keys" $keys }}
{{- else if $ext.existingSecret }}
{{- $k := $ext.secretKeys }}
{{- $pg = dict "secret" $ext.existingSecret "keys" (dict "host" $k.host "port" $k.port "username" $k.username "password" $k.password "database" $k.fusion_database) }}
{{- else if $ext.properties.host }}
{{- $pg = dict "secret" (printf "%s-external-postgresql" $name) "keys" $keys }}
{{- else if $src }}
{{- $pg = dict "secret" $src.postgresqlSecret "keys" (dict "host" $src.postgresqlHostKey "port" $src.postgresqlPortKey "username" $src.postgresqlUsernameKey "password" $src.postgresqlPasswordKey "database" $src.postgresqlDatabaseKey) }}
{{- else }}
{{- fail "postgresql.enabled is false: set postgresql.external.existingSecret, or postgresql.external.properties.host" }}
{{- end }}
{{- $_ := set $pg "image" $v.postgresql.image }}
{{- $_ := set $pg "urlFromSecret" true }}
{{- /* AMS_DATABASE_URL, built from the Secret, replaces this address. */}}
{{- $_ := set $pg "url" "jdbc:postgresql://localhost:5432/fusion" }}

{{- $s3 := $v.s3LogFileStorage }}
{{- $storage := dict "mode" "s3" "bucket" $s3.bucket "region" $s3.region "prefix" $s3.prefix "endpoint" $s3.external.endpoint "secret" "" }}
{{- $annotations := dict }}
{{- if and $src (not (include "fusion.ownExternalS3" $root)) }}
{{- $storage = dict "mode" "s3" "configMap" "olake-global-env" "secret" ($src.s3Secret | default "") }}
{{- else }}
{{- if not (and $s3.bucket $s3.region) }}
{{- fail "s3LogFileStorage.bucket and s3LogFileStorage.region are required" }}
{{- end }}
{{- if eq (include "fusion.minioEnabled" $root) "true" }}
{{- $args := include "fusion.minioArgs" $root | fromYaml }}
{{- $_ := set $storage "secret" $args.secretName }}
{{- $_ := set $storage "endpoint" (printf "http://%s.%s.svc.cluster.local:9000" $args.name $root.Release.Namespace) }}
{{- $_ := set $storage "createBucketImage" (printf "%s/%s:%s" (include "fusion.registryBase" $root) $v.minio.image.repository $v.minio.image.tag) }}
{{- else if $s3.external.role.enabled }}
{{- $annotations = $s3.external.role.annotations | default dict }}
{{- else }}
{{- $_ := set $storage "secret" (required "minio.enabled is false: set s3LogFileStorage.external.existingSecret, or s3LogFileStorage.external.role.enabled" $s3.external.existingSecret) }}
{{- end }}
{{- end }}

{{- $sa := $v.serviceAccount }}
{{- $_ := set . "values" $v }}
{{- $_ := set . "name" $name }}
{{- $_ := set . "nameLabel" $nameLabel }}
{{- $_ := set . "labels" (dict "app.kubernetes.io/name" $nameLabel "app.kubernetes.io/instance" $root.Release.Name "app.kubernetes.io/managed-by" $root.Release.Service "olake.io/part-of" "olake") }}
{{- $_ := set . "serviceAccountCreate" $sa.create }}
{{- $_ := set . "serviceAccountName" ($sa.name | default (ternary $name "default" $sa.create)) }}
{{- $_ := set . "serviceAccountAnnotations" (mergeOverwrite (deepCopy $annotations) ($sa.annotations | default dict)) }}
{{- $_ := set . "auth" $auth }}
{{- $_ := set . "postgresql" $pg }}
{{- $_ := set . "storage" $storage }}
{{- /* Fusion reads the Secrets of this chart only at startup, so a changed login restarts it. */}}
{{- $own := list $v.auth.adminUser $v.postgresql.auth $v.postgresql.external.properties $v.minio.auth }}
{{- $_ := set . "checksums" (dict "checksum/secrets" ($own | toJson | sha256sum)) }}
{{- end }}

{{/*
Refuses to install next to another Fusion that uses the same database: two servers would both plan
work on the same tables. Usually it is the Fusion inside the olake chart, left enabled or still
stopping. It finds Fusion pods of this namespace that read the database from the same Secret.
"helm template" and Argo CD cannot look at the cluster, so there it never fails.
*/}}
{{- define "fusion.checkDatabaseNotShared" -}}
{{- $pg := .postgresql }}
{{- $release := .root.Release }}
{{- range $pod := (lookup "v1" "Pod" $release.Namespace "").items }}
{{- $labels := $pod.metadata.labels | default dict }}
{{- $ended := has (dig "status" "phase" "" $pod) (list "Succeeded" "Failed") }}
{{- if and (eq (get $labels "app.kubernetes.io/component") "fusion") (ne (get $labels "app.kubernetes.io/instance") $release.Name) (not $ended) }}
{{- range $c := $pod.spec.initContainers }}
{{- range $e := $c.env }}
{{- if and (eq $e.name "POSTGRES_HOST") (eq (dig "valueFrom" "secretKeyRef" "name" "" $e) $pg.secret) }}
{{- fail (printf "Pod %q already runs Fusion on the database of Secret %q. Two Fusion servers must not share one database. If it is stopping, wait until it is gone. If it belongs to the olake chart, first upgrade that release with fusion.external.enabled: true. See \"Next to OLake\" in this chart's README" $pod.metadata.name $pg.secret) }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
