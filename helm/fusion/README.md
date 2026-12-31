# OLake Fusion Helm Chart

![Version: 0.0.1](https://img.shields.io/badge/Version-0.0.1-informational?style=flat-square)

Fusion compacts and maintains Apache Iceberg tables. It is the "Maintenance" page of OLake UI.

The [`olake` chart](../olake/README.md) already includes Fusion, and that is all most installs need. Use this
chart to run Fusion without OLake, or to upgrade and remove it separately from OLake.

## Without OLake

```bash
helm repo add olake https://datazip-inc.github.io/olake-helm
helm install fusion olake/fusion -n fusion --create-namespace
```

This installs:

| Pod | Job |
|---|---|
| `fusion` | The Fusion server: REST API, schedules, run history |
| `fusion-optimizer` | The Spark driver: takes work from the server and starts executor pods |
| `fusion-postgresql` | Fusion's own data: catalogs, table settings, run history |
| `fusion-minio` | The logs of each run |

Executor pods do the compaction. They are created when there is work and removed when it is done. A node needs
room for one: 4 GB plus about 10% overhead by default (`optimizer.spark.extraConfig`, `spark.executor.memory`).

Outside of a local test, set your own `auth.adminUser.password`, `postgresql.auth.postgresPassword` and
`minio.auth.rootPassword`, or use your own PostgreSQL and S3:

```yaml
auth:
  existingSecret: fusion-login        # keys: username, password
postgresql:
  enabled: false
  external:
    existingSecret: fusion-postgres   # keys: host, port, fusion_database, username, password
minio:
  enabled: false
s3LogFileStorage:
  bucket: my-logs
  region: eu-west-1
  external:
    existingSecret: fusion-s3         # keys: OLAKE_S3_ACCESS_KEY_ID, OLAKE_S3_SECRET_ACCESS_KEY
```

Fusion creates its database when it does not exist, which needs the `CREATEDB` permission. For an IAM role
instead of S3 keys, set `s3LogFileStorage.external.role`.
The bucket must exist already; the chart creates it only in its own MinIO.

There is no web page without OLake UI. Use the REST API on port 1630 of the Service `fusion-rest`.

## Next to OLake

Set `olakeRelease`, and Fusion uses the PostgreSQL, the log storage and the login of that `olake` release,
built-in or external. Both must be in the same namespace. The release needs `olake` chart 0.0.43 or later and
the S3 log mode (`global.logFileStorageMode: s3`). A Fusion with logs on NFS cannot be separate.

1. Point OLake UI at the separate Fusion. This also turns off the Fusion inside the `olake` chart:

   ```bash
   helm upgrade olake olake/olake -n olake --reset-then-reuse-values --set fusion.external.enabled=true
   ```

   If your values set `fusion.enabled: true`, also pass `--set fusion.enabled=false`.

2. If OLake ran its own Fusion until now, wait until its pods are gone. This must print nothing:

   ```bash
   kubectl get pods -n olake -l app.kubernetes.io/instance=olake,app.kubernetes.io/name=olake-fusion
   ```

3. Install Fusion. `olakeRelease` is the name of the `olake` release:

   ```bash
   helm install fusion olake/fusion -n olake --set olakeRelease=olake
   ```

Catalogs, table settings, run history and logs of the old Fusion stay, because the new one uses the same
database and log storage. Settings you had under `fusion.` in the `olake` chart have the same names here,
without that prefix: `fusion.optimizer.spark.extraConfig` becomes `optimizer.spark.extraConfig`.

Name the release `fusion`, or set `fusion.external.url` in the `olake` chart to the address that
`helm install` prints. When OLake uses an IAM role for S3, set the role in `serviceAccount.annotations` too.

> **Important:** never run two Fusion servers against the same database, and switch over while no
> compaction is running. Syncs keep running the whole time.
>
> `helm install` refuses to run while another Fusion in the namespace uses the same database Secret.

**Argo CD and `helm template`** render without the cluster, so they cannot see what OLake uses. They assume an
`olake` release with the built-in PostgreSQL and MinIO, no name override, and the login in
`olakeUI.initUser.adminUser`, and they do not make the checks above. For anything else, set
`auth.existingSecret`, `postgresql.external` and `s3LogFileStorage.external` in this chart: these win over
`olakeRelease`.

To go back, run `helm uninstall fusion -n olake` and wait until its pods are gone. Then:

```bash
helm upgrade olake olake/olake -n olake --reset-then-reuse-values \
  --set fusion.external.enabled=false --set fusion.enabled=true
```

## Uninstall

```bash
helm uninstall fusion -n fusion
```

The Iceberg tables stay, and so do the volumes of PostgreSQL and MinIO. With `olakeRelease`, the database and
the logs belong to OLake and stay as well.

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| affinity | object | `{}` |  |
| auth | object | `{"adminUser":{"password":"password","username":"admin"},"existingSecret":"","secretKeys":{"password":"password","username":"username"}}` | Admin login of the Fusion REST API. OLake UI must use the same login to reach Fusion. |
| auth.adminUser | object | `{"password":"password","username":"admin"}` | Login when existingSecret and olakeRelease are not set. Change the password outside of a local test. |
| auth.existingSecret | string | `""` | Existing Secret with the admin login. When set, adminUser is not used. |
| auth.secretKeys | object | `{"password":"password","username":"username"}` | Keys to read from existingSecret |
| env | object | `{}` | Environment variables for OLake Fusion Add custom environment variables here Example:   env:     CUSTOM_VAR: "value"     FEATURE_FLAG: "true" |
| fullnameOverride | string | `""` | Prefix of every resource name. Defaults to the release name when it contains "fusion", otherwise "<release>-fusion". |
| global.env | object | `{}` | Environment variables added to the Fusion and optimizer pods. CONTAINER_REGISTRY_BASE is the registry every image is pulled from (default: docker.io). |
| global.imagePullSecrets | list | `[]` | Image pull secrets for private registries. Example:   imagePullSecrets:     - name: "my-registry-secret" |
| global.podAnnotations | object | `{}` | Annotations added to every pod |
| global.storageClass | string | `""` | Storage class of the PostgreSQL and MinIO volumes. Empty means the default of the cluster. |
| image | object | `{"pullPolicy":"Always","repository":"olakego/fusion","tag":"latest"}` | - Fusion (Amoro) container image |
| minio | object | `{"affinity":{},"auth":{"rootPassword":"password","rootUser":"olake"},"enabled":true,"image":{"pullPolicy":"IfNotPresent","repository":"olakego/minio","tag":"RELEASE.2025-04-03T14-56-28Z"},"nodeSelector":{},"persistence":{"size":"20Gi"},"podAnnotations":{},"podLabels":{},"resources":{},"securityContext":{},"tolerations":[]}` | In-cluster MinIO. Runs as a single pod, so it is a single point of failure. Not recommended for production; set enabled to false and use `s3LogFileStorage.external` instead. Endpoint and credentials secret are managed by the chart. |
| minio.affinity | object | `{}` | Affinity settings for pod assignment |
| minio.auth.rootUser | string | `"olake"` | MinIO root credentials, also used by Fusion as OLAKE_S3_* keys. Override rootPassword for any non-local environment. |
| minio.nodeSelector | object | `{}` | Pod scheduling constraints |
| minio.persistence.size | string | `"20Gi"` | Backing volume size (uses global.storageClass when set) |
| minio.podAnnotations | object | `{}` | Additional pod annotations |
| minio.podLabels | object | `{}` | Additional pod labels |
| minio.resources | object | `{}` | MinIO resource requirements (optional overrides) Defaults: requests: cpu=250m, memory=256Mi ; limits: cpu=500m, memory=512Mi |
| minio.securityContext | object | `{}` | MinIO security context Example customizations: securityContext:   runAsNonRoot: true   runAsUser: 1000   runAsGroup: 1000   fsGroup: 1000 |
| minio.tolerations | list | `[]` | Tolerations for pod assignment |
| nameOverride | string | `""` | Name used in the app.kubernetes.io/name label. Defaults to the chart name. |
| nodeSelector | object | `{}` | - Pod scheduling constraints for the Fusion pod |
| olakeRelease | string | `""` | Name of the olake release in this namespace whose PostgreSQL, log storage and login Fusion uses, e.g. "olake". That release needs `fusion.external.enabled: true` and `global.logFileStorageMode: s3`. No PostgreSQL and no MinIO are installed then. `auth.existingSecret`, `postgresql.external` and `s3LogFileStorage.external` still win over it. |
| optimizer | object | `{"affinity":{},"nodeSelector":{},"resources":{},"spark":{"desiredParallelism":3,"executor":{"affinity":{},"nodeSelector":{},"tolerations":[]},"extraConfig":{"spark.driver.memory":"1g","spark.dynamicAllocation.enabled":"true","spark.dynamicAllocation.shuffleTracking.enabled":"true","spark.executor.cores":"1","spark.executor.memory":"4g","spark.shuffle.service.enabled":"false"},"image":{"pullPolicy":"Always","repository":"olakego/fusion-spark","tag":"latest"},"jobUri":"local:///opt/spark/usrlib/optimizer-job.jar"},"tolerations":[]}` | - Optimizer configuration (Spark-on-Kubernetes) |
| podAnnotations | object | `{}` | Additional pod annotations |
| podLabels | object | `{}` | Additional pod labels |
| postgresql.affinity | object | `{}` | Affinity settings for pod assignment |
| postgresql.auth | object | `{"postgresPassword":"fusion","postgresUser":"fusion"}` | Authentication configuration |
| postgresql.auth.postgresPassword | string | `"fusion"` | PostgreSQL super user password |
| postgresql.auth.postgresUser | string | `"fusion"` | PostgreSQL super user name |
| postgresql.enabled | bool | `true` | Enable internal PostgreSQL deployment Set to false to use an external PostgreSQL database |
| postgresql.external | object | `{"existingSecret":"","properties":{"fusion_database":"fusion","host":"","password":"","port":5432,"username":""},"secretKeys":{"fusion_database":"fusion_database","host":"host","password":"password","port":"port","username":"username"}}` | External PostgreSQL configuration (used when enabled: false) Provide Kubernetes secret containing database credentials |
| postgresql.external.existingSecret | string | `""` | Name of the Kubernetes secret containing external database credentials The secret must contain keys: host, port, fusion_database, username, password Example secret creation:   kubectl create secret generic my-postgres-secret \     --from-literal=host=my-postgres.example.com \     --from-literal=port=5432 \     --from-literal=fusion_database=fusion \     --from-literal=username=fusion_user \     --from-literal=password=my_secure_password |
| postgresql.external.properties | object | `{"fusion_database":"fusion","host":"","password":"","port":5432,"username":""}` | Explicit PostgreSQL properties (used if existingSecret is not set). The database is created when it does not exist, which needs the CREATEDB permission. |
| postgresql.external.secretKeys | object | `{"fusion_database":"fusion_database","host":"host","password":"password","port":"port","username":"username"}` | Map the keys from existing secret to the required fields |
| postgresql.image | object | `{"pullPolicy":"Always","repository":"library/postgres","tag":"14-alpine"}` | PostgreSQL image configuration |
| postgresql.nodeSelector | object | `{}` | Pod scheduling constraints |
| postgresql.persistence | object | `{"size":"8Gi"}` | PostgreSQL persistence configuration |
| postgresql.persistence.size | string | `"8Gi"` | Size of persistent volume for PostgreSQL data |
| postgresql.podAnnotations | object | `{}` | Additional pod annotations |
| postgresql.podLabels | object | `{}` | Additional pod labels |
| postgresql.resources | object | `{}` | PostgreSQL resource requirements (optional overrides) Defaults: requests: memory=256Mi, cpu=250m (no limits by default) Example customizations:   resources:     requests:       memory: "512Mi"       cpu: "500m"     limits:       memory: "1Gi"       cpu: "1000m" |
| postgresql.securityContext | object | `{"fsGroup":70,"runAsGroup":70,"runAsNonRoot":true,"runAsUser":70}` | Run PostgreSQL container as the 'postgres' user for enhanced security UID 70 / GID 70 is REQUIRED for the postgres:XX-alpine image. Alpine Linux's postgresql APK package creates the 'postgres' system user with a fixed UID/GID of 70. The entrypoint script uses 'gosu postgres' to drop privileges and expects data directories to be owned by this UID. |
| postgresql.tolerations | list | `[]` | Tolerations for pod assignment |
| resources | object | `{}` | - Fusion pod resource requirements (optional overrides) Example:   resources:     requests:       cpu: "500m"       memory: "1Gi"     limits:       cpu: "1"       memory: "2Gi" |
| s3LogFileStorage.bucket | string | `"olake"` | Settings shared by MinIO and external S3 |
| s3LogFileStorage.external | object | `{"endpoint":"","existingSecret":"","role":{"annotations":{},"enabled":false}}` | External S3 (AWS S3, GCS S3 API, external MinIO). Used only when minio.enabled is false. Credentials: set either existingSecret or role.enabled. |
| s3LogFileStorage.external.endpoint | string | `""` | S3-compatible endpoint. Leave empty for AWS S3. Set for anything else, e.g. "https://storage.googleapis.com" or "http://minio.example.com:9000". |
| s3LogFileStorage.external.existingSecret | string | `""` | Secret with static credentials. Not needed when role.enabled is true. For GCS, use HMAC keys. kubectl create secret generic s3-log-file-storage-secret \   --from-literal=OLAKE_S3_ACCESS_KEY_ID=<your-access-key-id> \   --from-literal=OLAKE_S3_SECRET_ACCESS_KEY=<your-secret-access-key> |
| s3LogFileStorage.external.role | object | `{"annotations":{},"enabled":false}` | IAM role auth for AWS S3 (EKS IRSA or EKS Pod Identity) instead of a secret. |
| s3LogFileStorage.external.role.annotations | object | `{}` | IRSA only; leave empty for EKS Pod Identity. Added to the Fusion service account. Example:   eks.amazonaws.com/role-arn: "arn:aws:iam::123456789012:role/olake-s3-log-storage-role" |
| s3LogFileStorage.prefix | string | `""` | Optional key prefix inside the bucket |
| s3LogFileStorage.region | string | `"us-east-1"` | MinIO accepts any value; for AWS S3 use the bucket's region. |
| securityContext | object | `{}` | - Fusion pod security context Example customizations for Fusion (Amoro): securityContext:   runAsNonRoot: false   runAsUser: 1000   runAsGroup: 1000   fsGroup: 1000 |
| serviceAccount | object | `{"annotations":{},"create":true,"name":""}` | Service Account configuration |
| serviceAccount.annotations | object | `{}` | Service account annotations for Fusion. |
| serviceAccount.create | bool | `true` | Create a service account for Fusion. |
| serviceAccount.name | string | `""` | Service account name for Fusion. If not set and `create` is true, a name is generated using the fullname template. |
| shade | object | `{"identifier":"default","sensitiveKeywords":"admin-password;database.password"}` | - Amoro config shade properties |
| tolerations | list | `[]` |  |
