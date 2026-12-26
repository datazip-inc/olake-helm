# OLake worker

The OLake worker is a Temporal worker that runs OLake driver commands (`spec`, `check`, `discover`, `sync`, `clear-destination`) for olake-ui.
olake-ui starts a workflow on the task queue `OLAKE_DOCKER_TASK_QUEUE`.
The worker picks it up, writes the task's config files, runs the driver image `olakego/source-<driver>:<version>`, and returns the result.

It picks its executor at startup:

- **Docker** (docker compose installs): one container per task, through the Docker socket.
- **Kubernetes** (Helm chart): one pod per task. Chosen when `KUBERNETES_SERVICE_HOST` is set.

One image serves both, published as `olakego/ui-worker` and `olakego/k8s-worker`.

## Layout

```
worker/
├── main.go          # startup: config, logger, storage, DB, executor, Temporal worker, health server, log cleaner
├── constants/       # env var names (env.go), defaults and required check (config/config.go), constants, errors
├── database/        # olake-ui's Postgres tables: reads jobs, sources, destinations, project settings; updates job state
├── executor/        # executor interface; docker/ and kubernetes/ implementations
├── storage/         # task storage: NFS (shared volume) or S3
├── temporal/        # Temporal client (self-hosted or external), workflows, activities, registration, logging interceptor, health server
├── types/           # ExecutionRequest and other payloads shared with olake-ui
├── utils/           # config decryption, log collectors, failure classification, logger, telemetry, webhook notifications, log cleaner
└── tests/           # Docker-in-Docker integration test
```

Workflows: `ExecuteWorkflow` (spec, check, discover), `RunSyncWorkflow` (sync and clear-destination), `IndicatorWorkflow` (GitOps failure indicators).

## Configuration

Env var names are in `constants/env.go`; defaults and the required check are in `constants/config/config.go`.
The worker exits at startup with `missing required environment variables: [...]` when one is missing.

### Required, no default

| Variable | When |
| --- | --- |
| `PERSISTENT_DIR` | Docker: host path of the task directory (the host side of `/tmp/olake-config`) |
| `POD_NAME` | Kubernetes |
| `OLAKE_STORAGE_PVC_NAME` | Kubernetes with NFS storage |
| `OLAKE_S3_BUCKET`, `OLAKE_S3_REGION` | S3 storage (`OLAKE_STORAGE_MODE=s3`) |

### With defaults

| Variable | Default | Purpose |
| --- | --- | --- |
| `TEMPORAL_ADDRESS` | `temporal:7233` | Temporal frontend |
| `TEMPORAL_EXTERNAL`, `TEMPORAL_API_KEY`, `TEMPORAL_ENABLE_TLS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_TASK_QUEUE` | unset | External Temporal (Temporal Cloud); `TEMPORAL_NAMESPACE` and `TEMPORAL_TASK_QUEUE` are read only when `TEMPORAL_EXTERNAL=true`, otherwise the namespace is `default` |
| `TEMPORAL_RETENTION_PERIOD` | `168h` | Workflow history retention |
| `POSTGRES_DB` | unset | Full Postgres URL; when set, the `DB_*` variables are not needed |
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `DB_SSLMODE` | `postgresql`, `5432`, `temporal`, `temporal`, `postgres`, `disable` | olake-ui database |
| `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS`, `DB_CONN_MAX_LIFETIME` | unset | Connection pool |
| `RUN_MODE` | `dev` | Table prefix (`olake-<RUN_MODE>-job` and so on); must match olake-ui |
| `OLAKE_SECRET_KEY` | unset | Decrypts source and destination configs stored by olake-ui |
| `OLAKE_CALLBACK_URL` | `http://olake-ui:8000/internal/worker/callback` | olake-ui callback base |
| `OLAKE_STORAGE_MODE` | `nfs` | `nfs` or `s3` |
| `OLAKE_S3_PREFIX`, `OLAKE_S3_ENDPOINT`, `OLAKE_S3_ACCESS_KEY_ID`, `OLAKE_S3_SECRET_ACCESS_KEY`, `OLAKE_S3_CREDENTIALS_SECRET` | unset | S3 storage |
| `WORKER_NAMESPACE` | `default` | Kubernetes namespace for driver pods |
| `CONTAINER_REGISTRY_BASE` | `docker.io` | Registry prefix for driver images |
| `CONTAINER_REGISTRY_USERNAME`, `CONTAINER_REGISTRY_PASSWORD` | unset | Private registry login for Docker-mode pulls |
| `LOG_LEVEL` | `info` | Log level |
| `LOG_FORMAT` | `console` | `console`, or JSON for any other value; always JSON in S3 mode |
| `LOG_RETENTION_PERIOD` | `30` | Days before task logs are deleted |
| `TELEMETRY_DISABLED` | `false` | Turns off anonymous usage stats |
| `JOB_SERVICE_ACCOUNT_NAME`, `POD_SECURITY_CONTEXT`, `OLAKE_JOB_POD_ANNOTATIONS`, `OLAKE_JOB_POD_LABELS`, `OLAKE_JOB_VOLUMES`, `OLAKE_JOB_VOLUME_MOUNTS` | unset | Kubernetes driver pod settings, set by the chart |
| `OLAKE_JOB_BIND_MOUNTS` | unset | Docker: extra `host:container` bind mounts for driver containers |
| `OLAKE_INDEX_DB_CACHE_SIZE`, `OLAKE_INDEX_DB_MAX_OPEN_FILES` | `512`, `1000` | Docker: index DB block cache size in MB and maximum open files, passed to driver containers |

On Kubernetes the chart sets these from `values.yaml` through the ConfigMap `olake-workers-config` (`helm/olake/templates/olake-worker/configmap.yaml`).
In Docker mode the worker passes its own env to driver containers, except the variables in `ignoredWorkerEnv` (`utils/utils.go`).

## Build and test

```bash
go build ./...
go test -skip TestDinDIntegration ./...   # unit tests; plain ./... also starts the integration test
golangci-lint run ./...
docker build -t olakego/ui-worker:<local-tag> .
```

Use a local tag, never `latest` or a release tag `vX.Y.Z`.

Integration test (privileged Docker-in-Docker, about 22 GB of memory, clones olake-ui's default branch, runs a Playwright job flow and checks the Iceberg rows with Spark):

```bash
go test -v ./tests -timeout 0 -run TestDinDIntegration
```

## Run a local build

**docker compose (olake-ui):** point the `temporal-worker` service at the local image with an override file next to olake-ui's `docker-compose-v1.yml`.
That service sets `pull_policy: always`, so the override sets `pull_policy: never`.

```yaml
services:
  temporal-worker:
    image: olakego/ui-worker:<local-tag>
    pull_policy: never
    environment:
      TELEMETRY_DISABLED: "true"
```

```bash
docker compose -f docker-compose-v1.yml -f compose.override.yml up -d temporal-worker
```

**Kubernetes:** load the image into the cluster (`kind load docker-image olakego/ui-worker:<local-tag>`), set `olakeWorker.image.tag: <local-tag>` and `olakeWorker.image.pullPolicy: IfNotPresent` in a values overlay, and run `helm upgrade`.

### DevSpace

[DevSpace](https://www.devspace.sh/docs/getting-started/installation) runs the worker from your local code inside a local cluster (kind or minikube), configured in `devspace.yaml`.
Run from this directory:

```bash
kubectl create namespace olake      # first time only
devspace use namespace olake
devspace dev
```

`devspace dev` installs `../helm/olake` with its `values.yaml`, replaces the worker container with a Go dev container that syncs this folder, and forwards the olake-ui port to http://localhost:8000.
In the dev container's terminal, start the worker with `go run main.go`, then create and run jobs from the UI.
The first run downloads the Go version set in `go.mod`.

After a code change, stop the worker with Ctrl+C and run `go run main.go` again.
`devspace dev` sets `TELEMETRY_DISABLED` to `"true"`.

On a new cluster, the first `devspace dev` can fail with `timed out waiting for the condition` while the images are still downloading.
Wait until the pods are ready, then run it again.

`devspace purge` removes the Helm release.
The chart keeps the NFS server and the volumes, so the data is still there on the next run.
To remove them too, run `../helm/olake/uninstall.sh -n olake -r app` (DevSpace names the release `app`); it also deletes the namespace.

## Logs

- Worker process: stdout.
- Per task, NFS mode (deprecated) and Docker with local storage: `<task dir>/logs/worker.log` (JSON lines). The driver writes `<task dir>/logs/sync_<time>/olake.log`.
- Per task, S3 mode: logs are uploaded in chunks under `s3://<bucket>/[<prefix>/]<dir>/logs/`.
  The worker's chunks are `worker/worker-<n>-<timestamp>-seq<n>.log` and the driver's are `sync_<time>/connector-<n>-<timestamp>-seq<n>.log`.
- Task dir (local or NFS storage): `/tmp/olake-config/<dir>` in Docker (`./olake-data/<dir>` on the olake-ui host), `/data/olake-jobs/<dir>` on Kubernetes.
  `<dir>` is the sha256 of the workflow ID for sync and clear-destination, the workflow ID otherwise.
- Health: `/health`, `/ready` and `/metrics` on port 8090, Kubernetes only.

Failure messages shown to users are built in `utils/failure/failure.go`.

## Release

Publishing a GitHub release runs `release-approval.yaml`, which calls `build-and-release.yml` and `release.sh`.
It pushes multi-arch `olakego/ui-worker:<version>` and `olakego/k8s-worker:<version>` with `latest`.
Staging builds get `stag-<version>` and `stag-latest`; other builds get `dev-<version>` and `dev-latest`.

## Related

- Helm chart: [`helm/olake/README.md`](../helm/olake/README.md)
- olake-ui: https://github.com/datazip-inc/olake-ui
- Temporal Go SDK: https://docs.temporal.io/develop/go
