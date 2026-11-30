#!/usr/bin/env bash
set -euo pipefail

# Checks that values.schema.json accepts and rejects the right values. schema-check only
# proves the schema matches values.yaml, so it cannot notice a rule that was removed from both.
# Only needs helm. Nothing is installed.

# Navigate to the repository root directory
cd "$(dirname "$0")/.."

CHART="helm/olake"
SCHEMA_ERROR="don't meet the specifications of the schema"
passed=0
failed=0

# accept <name> <helm args...>: the chart must render
accept() {
    local name="$1" output
    shift
    if output="$(helm template olake "${CHART}" "$@" 2>&1)"; then
        passed=$((passed + 1))
    else
        failed=$((failed + 1))
        echo "FAIL (should be accepted): ${name}" >&2
        echo "${output}" | tail -n 5 >&2
    fi
}

# reject <name> <field> <helm args...>: the schema must reject the values and name the field
reject() {
    local name="$1" field="$2" output
    shift 2
    if output="$(helm template olake "${CHART}" "$@" 2>&1)"; then
        failed=$((failed + 1))
        echo "FAIL (should be rejected): ${name}" >&2
    elif [[ "${output}" == *"${SCHEMA_ERROR}"* && "${output}" == *"${field}"* ]]; then
        passed=$((passed + 1))
    else
        failed=$((failed + 1))
        echo "FAIL (expected a schema error naming '${field}'): ${name}" >&2
        echo "${output}" | tail -n 5 >&2
    fi
}

# Modes
accept "default values"
accept "S3 log storage" --set global.logFileStorageMode=s3
accept "Fusion, Elasticsearch and GitOps" --set fusion.enabled=true,elasticsearch.enabled=true,gitops.enabled=true
accept "valid job settings" \
    --set-string global.jobMapping.123.node-type=gpu \
    --set 'global.jobProfiles.0.tolerations[0].operator=Exists' \
    --set global.jobProfiles.0.resources.requests.cpu=500m,global.jobProfiles.0.resources.limits.memory=2Gi \
    --set jobIndexes.default.size=50Gi,jobIndexes.jobs.123.cacheSizeMB=512
accept "valid extra volumes" \
    --set 'global.extraJobVolumes[0].name=ca,global.extraJobVolumes[0].configMap.name=ca' \
    --set 'global.extraJobVolumeMounts[0].name=ca,global.extraJobVolumeMounts[0].mountPath=/etc/ca' \
    --set 'olakeUI.extraVolumes[0].name=ca,olakeUI.extraVolumes[0].configMap.name=ca' \
    --set 'olakeUI.extraVolumeMounts[0].name=ca,olakeUI.extraVolumeMounts[0].mountPath=/etc/ca' \
    --set 'olakeWorker.extraVolumes[0].name=ca,olakeWorker.extraVolumes[0].configMap.name=ca' \
    --set 'olakeWorker.extraVolumeMounts[0].name=ca,olakeWorker.extraVolumeMounts[0].mountPath=/etc/ca'
accept "keys not in values.yaml" --set olakeUI.someNewKey=1

# Values whose type differs from the default in values.yaml
accept "integer nodePort" --set olakeUI.service.type=NodePort,olakeUI.service.nodePort=30080
accept "string replicaCount" --set-string olakeUI.replicaCount=1
accept "numeric image tag" --set postgresql.image.tag=14
accept "numeric storage size" --set postgresql.persistence.size=8000000000
accept "numeric admin credentials" --set olakeUI.initUser.adminUser.username=123,olakeUI.initUser.adminUser.password=12345678
accept "numeric MinIO settings" --set global.logFileStorageMode=s3 \
    --set s3LogFileStorage.bucket=123,s3LogFileStorage.prefix=123 \
    --set s3LogFileStorage.minio.auth.rootUser=123,s3LogFileStorage.minio.auth.rootPassword=12345678
accept "numeric external PostgreSQL settings" --set postgresql.enabled=false \
    --set postgresql.external.properties.host=db,postgresql.external.properties.username=123,postgresql.external.properties.password=12345678 \
    --set postgresql.external.properties.olake_database=1,postgresql.external.properties.temporal_database=2,postgresql.external.properties.fusion_database=3 \
    --set-string postgresql.external.properties.port=5432
accept "non-string external Temporal settings" --set temporal.enabled=false \
    --set temporal.external.properties.TEMPORAL_ADDRESS=temporal:7233 \
    --set temporal.external.properties.TEMPORAL_API_KEY=123,temporal.external.properties.TEMPORAL_NAMESPACE=123,temporal.external.properties.TEMPORAL_TASK_QUEUE=123 \
    --set temporal.external.properties.TEMPORAL_ENABLE_TLS=true,temporal.external.properties.TEMPORAL_EXTERNAL=true
accept "non-string Spark settings" --set fusion.enabled=true,fusion.shade.identifier=1 \
    --set-string fusion.optimizer.spark.desiredParallelism=3 \
    --set 'fusion.optimizer.spark.extraConfig.spark\.executor\.cores=2' \
    --set 'fusion.optimizer.spark.extraConfig.spark\.dynamicAllocation\.enabled=false'

# Types
reject "quoted boolean" enabled --set-string temporal.enabled=false
reject "numeric postgresPassword" postgresPassword --set postgresql.auth.postgresPassword=12345678
reject "tolerations as a map" tolerations --set olakeUI.tolerations.key=spot
reject "affinity as a string" affinity --set olakeUI.affinity=none

# Extra volumes and mounts
for volume in job-storage index-storage; do
    reject "job volume named ${volume}" extraJobVolumes --set "global.extraJobVolumes[0].name=${volume}"
done
for volume in olake-config shared-storage registry-creds; do
    reject "UI volume named ${volume}" extraVolumes --set "olakeUI.extraVolumes[0].name=${volume}"
done
reject "worker volume named shared-storage" extraVolumes --set 'olakeWorker.extraVolumes[0].name=shared-storage'
for key in global.extraJobVolume olakeUI.extraVolume olakeWorker.extraVolume; do
    field="${key#*.}"
    reject "${key}s without a name" "${field}s" --set "${key}s[0].emptyDir.medium=Memory"
    reject "${key}s with an empty name" "${field}s" --set-json "${key}s=[{\"name\":\"\"}]"
    reject "${key}Mounts with an empty name" "${field}Mounts" --set "${key}Mounts[0].name=,${key}Mounts[0].mountPath=/a"
    reject "${key}Mounts without a name" "${field}Mounts" --set "${key}Mounts[0].mountPath=/a"
    reject "${key}Mounts without a mountPath" "${field}Mounts" --set "${key}Mounts[0].name=a"
    reject "${key}Mounts with a relative path" "${field}Mounts" --set "${key}Mounts[0].name=a,${key}Mounts[0].mountPath=a"
    reject "${key}Mounts at the root" "${field}Mounts" --set "${key}Mounts[0].name=a,${key}Mounts[0].mountPath=/"
done
reject "job mount inside /mnt/config" extraJobVolumeMounts \
    --set 'global.extraJobVolumeMounts[0].name=a,global.extraJobVolumeMounts[0].mountPath=/mnt/config/a'

# jobMapping and jobProfiles
long_value="$(printf 'a%.0s' {1..64})"
long_key="$(printf 'a%.0s' {1..254})"
reject "jobMapping with a non-numeric JobID" jobMapping --set global.jobMapping.abc.disk=ssd
reject "jobMapping with a space in a label value" jobMapping --set 'global.jobMapping.1.disk=big ssd'
reject "jobMapping with a numeric label value" jobMapping --set global.jobMapping.1.disk=5
reject "jobMapping with a long label value" jobMapping --set "global.jobMapping.1.disk=${long_value}"
reject "jobMapping with an invalid label key" "-disk" --set 'global.jobMapping.1.-disk=ssd'
reject "jobMapping with a long label key" "${long_key}" --set "global.jobMapping.1.${long_key}=ssd"
reject "jobProfiles with a non-numeric JobID" jobProfiles --set global.jobProfiles.abc.affinity.a=b
reject "jobProfiles with an unknown key" jobProfiles --set global.jobProfiles.1.unknown=a
reject "jobProfiles with a numeric nodeSelector value" nodeSelector --set global.jobProfiles.1.nodeSelector.disk=5
reject "jobProfiles with an invalid operator" operator --set 'global.jobProfiles.1.tolerations[0].operator=Equals'
reject "jobProfiles with an invalid effect" effect --set 'global.jobProfiles.1.tolerations[0].effect=Never'
reject "jobProfiles with text tolerationSeconds" tolerationSeconds --set 'global.jobProfiles.1.tolerations[0].tolerationSeconds=abc'
reject "jobProfiles with an invalid quantity" cpu --set global.jobProfiles.1.resources.requests.cpu=abc
reject "jobProfiles with a negative quantity" cpu --set global.jobProfiles.1.resources.limits.cpu=-1
reject "jobProfiles with an unknown resource" gpu --set global.jobProfiles.1.resources.limits.gpu=1
reject "jobProfiles with an unknown resources key" claims --set global.jobProfiles.1.resources.claims=1

# jobIndexes
reject "jobIndexes with an unknown key" unknown --set jobIndexes.unknown=1
reject "jobIndexes with a non-numeric JobID" abc --set jobIndexes.jobs.abc.size=1Gi
reject "jobIndexes with an unknown setting" unknown --set jobIndexes.default.unknown=1
for scope in default jobs.1; do
    reject "jobIndexes.${scope} with an invalid size" size --set "jobIndexes.${scope}.size=abc"
    reject "jobIndexes.${scope} with an invalid access mode" accessModes --set "jobIndexes.${scope}.accessModes[0]=Any"
    reject "jobIndexes.${scope} with a relative path" mountPath --set "jobIndexes.${scope}.mountPath=a"
    reject "jobIndexes.${scope} with zero cacheSizeMB" cacheSizeMB --set "jobIndexes.${scope}.cacheSizeMB=0"
    reject "jobIndexes.${scope} with zero maxOpenFiles" maxOpenFiles --set "jobIndexes.${scope}.maxOpenFiles=0"
    reject "jobIndexes.${scope} with a numeric label" labels --set "jobIndexes.${scope}.labels.a=1"
    reject "jobIndexes.${scope} with a numeric annotation" annotations --set "jobIndexes.${scope}.annotations.a=1"
done

echo "schema tests: ${passed} passed, ${failed} failed"
[[ "${failed}" -eq 0 ]]
