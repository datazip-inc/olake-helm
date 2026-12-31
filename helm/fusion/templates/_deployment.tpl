{{- define "fusion.deployment" }}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $.name }}
  namespace: {{ $.root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ $.nameLabel }}
    app.kubernetes.io/instance: {{ $.root.Release.Name }}
    app.kubernetes.io/component: fusion
spec:
  replicas: 1
  # Two Fusion servers must never run against the same database, so the old pod stops first.
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ $.nameLabel }}
      app.kubernetes.io/instance: {{ $.root.Release.Name }}
      app.kubernetes.io/component: fusion
  template:
    metadata:
      labels:
        app.kubernetes.io/name: {{ $.nameLabel }}
        app.kubernetes.io/instance: {{ $.root.Release.Name }}
        app.kubernetes.io/component: fusion
        {{- with $.values.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      annotations:
        # The last newline keeps the checksum of olake 0.0.42 and older, so an upgrade does not restart Fusion.
        checksum/fusion-config: {{ include "fusion.configmap" . | printf "%s\n" | sha256sum }}
        {{- with $.checksums }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with $.root.Values.global.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with $.values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      {{- with $.values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $.values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $.values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $.root.Values.global.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $.values.securityContext }}
      securityContext:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      serviceAccountName: {{ $.serviceAccountName }}
      initContainers:
      # Creates Fusion's database when it does not exist, on the built-in or an external PostgreSQL.
      # An existing database is only connected to; creating one needs the CREATEDB permission.
      - name: create-fusion-database
        image: "{{ include "fusion.registryBase" $.root }}/{{ $.postgresql.image.repository }}:{{ $.postgresql.image.tag }}"
        imagePullPolicy: IfNotPresent
        command: ["bash", "-c"]
        args:
          - |
            set -uo pipefail
            export PGPASSWORD="${POSTGRES_PASSWORD}"
            echo "Waiting for PostgreSQL at ${POSTGRES_HOST}:${POSTGRES_PORT}..."
            until pg_isready -h "${POSTGRES_HOST}" -p "${POSTGRES_PORT}" -q; do
              echo "PostgreSQL is not ready yet. Waiting..."
              sleep 2
            done

            # Connecting to the database itself needs no extra rights, so try that first.
            if psql -h "${POSTGRES_HOST}" -p "${POSTGRES_PORT}" -U "${POSTGRES_USER}" -d "${POSTGRES_DATABASE}" -tAc "SELECT 1" >/dev/null 2>&1; then
              echo "Database '${POSTGRES_DATABASE}' already exists."
              exit 0
            fi

            echo "Creating database '${POSTGRES_DATABASE}'..."
            if ! out=$(psql -h "${POSTGRES_HOST}" -p "${POSTGRES_PORT}" -U "${POSTGRES_USER}" -d postgres -v ON_ERROR_STOP=1 \
              -c "CREATE DATABASE \"${POSTGRES_DATABASE}\"" 2>&1); then
              echo "${out}"
              echo "ERROR: could not create database '${POSTGRES_DATABASE}' as user '${POSTGRES_USER}' on ${POSTGRES_HOST} (see above)." >&2
              echo "Create the database yourself, or let '${POSTGRES_USER}' connect to the 'postgres' database and create databases (CREATEDB)." >&2
              exit 1
            fi
            echo "Database '${POSTGRES_DATABASE}' created."
        env:
          - name: POSTGRES_HOST
            valueFrom:
              secretKeyRef:
                name: {{ $.postgresql.secret }}
                key: {{ $.postgresql.keys.host }}
          - name: POSTGRES_PORT
            valueFrom:
              secretKeyRef:
                name: {{ $.postgresql.secret }}
                key: {{ $.postgresql.keys.port }}
          - name: POSTGRES_USER
            valueFrom:
              secretKeyRef:
                name: {{ $.postgresql.secret }}
                key: {{ $.postgresql.keys.username }}
          - name: POSTGRES_PASSWORD
            valueFrom:
              secretKeyRef:
                name: {{ $.postgresql.secret }}
                key: {{ $.postgresql.keys.password }}
          - name: POSTGRES_DATABASE
            {{- if $.postgresql.database }}
            value: {{ $.postgresql.database | quote }}
            {{- else }}
            valueFrom:
              secretKeyRef:
                name: {{ $.postgresql.secret }}
                key: {{ $.postgresql.keys.database }}
            {{- end }}
      {{- with $.storage.createBucketImage }}
      # OLake creates the log bucket itself; without OLake nothing else would, and the run logs would be lost.
      - name: create-log-bucket
        image: {{ . | quote }}
        imagePullPolicy: IfNotPresent
        command: ["sh", "-c"]
        args:
          - |
            export MC_CONFIG_DIR=/tmp/mc
            echo "Waiting for MinIO at ${S3_ENDPOINT}..."
            until mc alias set logs "${S3_ENDPOINT}" "${S3_ACCESS_KEY}" "${S3_SECRET_KEY}" >/dev/null 2>&1; do
              echo "MinIO is not ready yet. Waiting..."
              sleep 2
            done
            mc mb --ignore-existing "logs/${S3_BUCKET}"
        env:
          - name: S3_ENDPOINT
            value: {{ $.storage.endpoint | quote }}
          - name: S3_BUCKET
            value: {{ $.storage.bucket | quote }}
          - name: S3_ACCESS_KEY
            valueFrom:
              secretKeyRef:
                name: {{ $.storage.secret }}
                key: OLAKE_S3_ACCESS_KEY_ID
          - name: S3_SECRET_KEY
            valueFrom:
              secretKeyRef:
                name: {{ $.storage.secret }}
                key: OLAKE_S3_SECRET_ACCESS_KEY
      {{- end }}
      containers:
        - name: fusion
          image: "{{ include "fusion.registryBase" $.root }}/{{ $.values.image.repository }}:{{ $.values.image.tag }}"
          imagePullPolicy: {{ $.values.image.pullPolicy }}
          command: [ "/entrypoint.sh", "ams" ]
          ports:
            - name: rest
              containerPort: 1630
            - name: table
              containerPort: 1260
            - name: optimizing
              containerPort: 1261
          volumeMounts:
            - name: fusion-config
              mountPath: /usr/local/amoro/conf/config.yaml
              subPath: config.yaml
            {{- if eq $.storage.mode "nfs" }}
            - name: shared-storage
              mountPath: /data/fusion-logs
              subPath: fusion-logs
            {{- else }}
            # S3 mode: run logs are staged here and uploaded to S3 once the run completes.
            - name: fusion-logs
              mountPath: /data/fusion-logs
            {{- end }}
          env:
            - name: AMORO_CONF_DIR
              value: "/usr/local/amoro/conf"
            - name: LOG_DIR
              value: "/data/fusion-logs"
            # Log storage configuration
            - name: OLAKE_STORAGE_MODE
              value: {{ $.storage.mode | quote }}
            {{- if eq $.storage.mode "s3" }}
            {{- if $.storage.configMap }}
            {{- range $key := list "OLAKE_S3_BUCKET" "OLAKE_S3_REGION" "OLAKE_S3_PREFIX" "OLAKE_S3_ENDPOINT" }}
            - name: {{ $key }}
              valueFrom:
                configMapKeyRef:
                  name: {{ $.storage.configMap }}
                  key: {{ $key }}
                  {{- if has $key (list "OLAKE_S3_PREFIX" "OLAKE_S3_ENDPOINT") }}
                  optional: true
                  {{- end }}
            {{- end }}
            {{- else }}
            - name: OLAKE_S3_BUCKET
              value: {{ $.storage.bucket | quote }}
            - name: OLAKE_S3_REGION
              value: {{ $.storage.region | quote }}
            {{- with $.storage.prefix }}
            - name: OLAKE_S3_PREFIX
              value: {{ . | quote }}
            {{- end }}
            {{- with $.storage.endpoint }}
            - name: OLAKE_S3_ENDPOINT
              value: {{ . | quote }}
            {{- end }}
            {{- end }}
            {{- with $.storage.secret }}
            - name: OLAKE_S3_ACCESS_KEY_ID
              valueFrom:
                secretKeyRef:
                  name: {{ . }}
                  key: OLAKE_S3_ACCESS_KEY_ID
            - name: OLAKE_S3_SECRET_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ . }}
                  key: OLAKE_S3_SECRET_ACCESS_KEY
            {{- end }}
            {{- end }}
            {{- range $key, $value := $.root.Values.global.env }}
            - name: {{ $key }}
              value: {{ $value | quote }}
            {{- end }}
            {{- range $key, $value := $.values.env }}
            - name: {{ $key }}
              value: {{ $value | quote }}
            {{- end }}
            - name: "AMS_ADMIN__USERNAME"
              valueFrom:
                secretKeyRef:
                  name: {{ $.auth.secret }}
                  key: {{ $.auth.keys.username }}
            - name: "AMS_ADMIN__PASSWORD"
              valueFrom:
                secretKeyRef:
                  name: {{ $.auth.secret }}
                  key: {{ $.auth.keys.password }}
            - name: AMS_DATABASE_USERNAME
              valueFrom:
                secretKeyRef:
                  name: {{ $.postgresql.secret }}
                  key: {{ $.postgresql.keys.username }}
            - name: AMS_DATABASE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ $.postgresql.secret }}
                  key: {{ $.postgresql.keys.password }}
            {{- if $.postgresql.urlFromSecret }}
            - name: _AMS_PG_HOST
              valueFrom:
                secretKeyRef:
                  name: {{ $.postgresql.secret }}
                  key: {{ $.postgresql.keys.host }}
            - name: _AMS_PG_PORT
              valueFrom:
                secretKeyRef:
                  name: {{ $.postgresql.secret }}
                  key: {{ $.postgresql.keys.port }}
            - name: _AMS_PG_DB
              valueFrom:
                secretKeyRef:
                  name: {{ $.postgresql.secret }}
                  key: {{ $.postgresql.keys.database }}
            - name: AMS_DATABASE_URL
              value: "jdbc:postgresql://$(_AMS_PG_HOST):$(_AMS_PG_PORT)/$(_AMS_PG_DB)"
            {{- end }}
          {{- $defaultResources := dict
            "requests" (dict "memory" "512Mi" "cpu" "500m")
          }}
          {{- $resources := mergeOverwrite $defaultResources ($.values.resources | default dict) }}
          resources:
            {{- toYaml $resources | nindent 12 }}
          {{- $defaultLivenessProbe := dict
            "initialDelaySeconds" 40
            "periodSeconds" 10
            "timeoutSeconds" 2
            "failureThreshold" 10
            "successThreshold" 1
            "httpGet" (dict "path" "/api/ams/v1/health/status" "port" "rest")
          }}
          {{- $livenessProbe := mergeOverwrite $defaultLivenessProbe ($.values.livenessProbe | default dict) }}
          livenessProbe:
            {{- toYaml $livenessProbe | nindent 12 }}
          {{- $defaultReadinessProbe := dict
            "initialDelaySeconds" 30
            "periodSeconds" 10
            "timeoutSeconds" 2
            "failureThreshold" 10
            "successThreshold" 1
            "httpGet" (dict "path" "/api/ams/v1/versionInfo" "port" "rest")
          }}
          {{- $readinessProbe := mergeOverwrite $defaultReadinessProbe ($.values.readinessProbe | default dict) }}
          readinessProbe:
            {{- toYaml $readinessProbe | nindent 12 }}
      volumes:
        - name: fusion-config
          configMap:
            name: {{ $.name }}-config
        {{- if eq $.storage.mode "nfs" }}
        - name: shared-storage
          persistentVolumeClaim:
            claimName: {{ $.storage.claim }}
        {{- else }}
        - name: fusion-logs
          emptyDir: {}
        {{- end }}
{{- end }}
