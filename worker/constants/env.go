package constants

const (
	// Database
	EnvDatabaseURL           = "POSTGRES_DB"
	EnvDatabaseHost          = "DB_HOST"
	EnvDatabasePort          = "DB_PORT"
	EnvDatabaseUser          = "DB_USER"
	EnvDatabasePassword      = "DB_PASSWORD"
	EnvDatabaseDatabase      = "DB_NAME"
	EnvDatabaseSSLMode       = "DB_SSLMODE"
	EnvDatabaseRunMode       = "RUN_MODE"
	EnvMaxOpenConnections    = "DB_MAX_OPEN_CONNS"
	EnvMaxIdleConnections    = "DB_MAX_IDLE_CONNS"
	EnvConnectionMaxLifetime = "DB_CONN_MAX_LIFETIME"

	// temporal
	EnvTemporalAddress         = "TEMPORAL_ADDRESS"
	EnvTemporalRetentionPeriod = "TEMPORAL_RETENTION_PERIOD"
	EnvTemporalExternal        = "TEMPORAL_EXTERNAL"
	EnvTemporalAPIKey          = "TEMPORAL_API_KEY"
	EnvTemporalNamespace       = "TEMPORAL_NAMESPACE"
	EnvTemporalEnableTLS       = "TEMPORAL_ENABLE_TLS"
	EnvTemporalTaskQueue       = "TEMPORAL_TASK_QUEUE"

	// registry
	ContainerRegistryBase = "CONTAINER_REGISTRY_BASE"
	// Optional credentials for a generic private registry (Harbor, Nexus, Quay, GitLab,
	// registry:2). Used to authenticate Docker-mode image pulls without `docker login`.
	// Left empty for Docker Hub or for ECR/GCR (which authenticate via cloud IAM / host creds).
	EnvRegistryUsername = "CONTAINER_REGISTRY_USERNAME"
	EnvRegistryPassword = "CONTAINER_REGISTRY_PASSWORD"

	// worker
	EnvLogRetentionPeriod = "LOG_RETENTION_PERIOD"
	EnvHostPersistentDir  = "PERSISTENT_DIR"

	// kubernetes
	EnvNamespace             = "WORKER_NAMESPACE"
	EnvStorageMode           = "OLAKE_STORAGE_MODE"
	EnvStoragePVCName        = "OLAKE_STORAGE_PVC_NAME"
	EnvS3Bucket              = "OLAKE_S3_BUCKET"
	EnvS3Region              = "OLAKE_S3_REGION"
	EnvS3Prefix              = "OLAKE_S3_PREFIX"
	EnvS3Endpoint            = "OLAKE_S3_ENDPOINT"
	EnvS3AccessKeyID         = "OLAKE_S3_ACCESS_KEY_ID"
	EnvS3SecretAccessKey     = "OLAKE_S3_SECRET_ACCESS_KEY"
	EnvS3CredentialsSecret   = "OLAKE_S3_CREDENTIALS_SECRET"
	EnvJobServiceAccountName = "JOB_SERVICE_ACCOUNT_NAME"
	EnvSecretKey             = "OLAKE_SECRET_KEY"
	EnvPodName               = "POD_NAME"
	EnvKubernetesServiceHost = "KUBERNETES_SERVICE_HOST"

	// logging
	EnvLogLevel  = "LOG_LEVEL"
	EnvLogFormat = "LOG_FORMAT"

	// telemetry
	EnvTelemetryDisabled = "TELEMETRY_DISABLED"

	// api
	EnvCallbackURL = "OLAKE_CALLBACK_URL"

	// security context
	EnvPodSecurityContext = "POD_SECURITY_CONTEXT"

	// activity pod annotations
	EnvJobPodAnnotations = "OLAKE_JOB_POD_ANNOTATIONS"

	// User-supplied volumes and volume mounts (JSON) added to connector pods
	EnvJobVolumes      = "OLAKE_JOB_VOLUMES"
	EnvJobVolumeMounts = "OLAKE_JOB_VOLUME_MOUNTS"

	// User-supplied host bind mounts (comma-separated host:container pairs) added to connector containers in docker mode.
	// Set it in the worker service's environment in the docker-compose file.
	EnvJobBindMounts = "OLAKE_JOB_BIND_MOUNTS"

	// activity pod labels
	EnvJobPodLabels = "OLAKE_JOB_POD_LABELS"

	// EnvS3ConfigFolder is the workflow config directory the connector should use.
	// NFS: /mnt/config (the mounted workflow subdir). S3: s3://bucket/[prefix/]{workflow-dir}.
	EnvS3ConfigFolder = "OLAKE_S3_CONFIG_FOLDER"

	// path the olake driver opens its Pebble index at. The executor mounts the
	// job's index volume here and pins the variable on the driver container.
	EnvIndexDBDir = "OLAKE_INDEX_DB_DIR"

	// set on the driver container for every command: true for a run an AI agent started, else false.
	EnvIsAIAgent = "IS_AI_AGENT"
	// set on the driver container for every command: the agent that started the run (claude-code, codex), else empty.
	EnvAIAgentName = "AI_AGENT_NAME"

	// Pebble tuning passed to the driver alongside the index directory.
	EnvIndexDBCacheSize    = "OLAKE_INDEX_DB_CACHE_SIZE"
	EnvIndexDBMaxOpenFiles = "OLAKE_INDEX_DB_MAX_OPEN_FILES"
)
