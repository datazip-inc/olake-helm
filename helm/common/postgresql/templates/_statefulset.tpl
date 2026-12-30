{{- define "postgresql.statefulset" -}}
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ .name }}
  namespace: {{ .root.Release.Namespace }}
  annotations: {}
  labels:
    app.kubernetes.io/managed-by: {{ .root.Release.Service }}
    olake.io/part-of: olake
    app.kubernetes.io/name: postgresql
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: database
spec:
  replicas: 1
  serviceName: {{ .name }}
  selector:
    matchLabels:
      app.kubernetes.io/name: postgresql
      app.kubernetes.io/instance: {{ .root.Release.Name }}
      app.kubernetes.io/component: database
  template:
    metadata:
      annotations:
        {{- with .root.Values.global.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- with .root.Values.postgresql.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        app.kubernetes.io/name: postgresql
        app.kubernetes.io/instance: {{ .root.Release.Name }}
        app.kubernetes.io/component: database
        {{- with .root.Values.postgresql.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      {{- with .root.Values.postgresql.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.postgresql.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.postgresql.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.global.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.postgresql.securityContext }}
      securityContext:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
      - name: postgresql
        image: "{{ .root.Values.global.env.CONTAINER_REGISTRY_BASE | default "docker.io" }}/{{ .root.Values.postgresql.image.repository }}:{{ .root.Values.postgresql.image.tag }}"
        imagePullPolicy: {{ .root.Values.postgresql.image.pullPolicy }}
        ports:
        - name: postgres
          containerPort: 5432
          protocol: TCP
        env:
        - name: PGDATA
          value: /var/lib/postgresql/data/pgdata
        - name: POSTGRES_DB
          valueFrom:
            secretKeyRef:
              name: {{ .secretName }}
              key: database
        - name: POSTGRES_USER
          valueFrom:
            secretKeyRef:
              name: {{ .secretName }}
              key: username
        - name: POSTGRES_PASSWORD
          valueFrom:
            secretKeyRef:
              name: {{ .secretName }}
              key: password
        {{- $defaultResources := dict 
          "requests" (dict "memory" "512Mi" "cpu" "500m")
        }}
        {{- $resources := mergeOverwrite $defaultResources (.root.Values.postgresql.resources | default dict) }}
        {{- $defaultReadinessProbe := dict 
          "initialDelaySeconds" 5
          "periodSeconds" 10
          "timeoutSeconds" 5
          "failureThreshold" 6
          "successThreshold" 1
          "exec" (dict "command" (list "/bin/sh" "-c" "exec pg_isready -U ${POSTGRES_USER} -h 127.0.0.1 -p 5432"))
        }}
        {{- $readinessProbe := mergeOverwrite $defaultReadinessProbe (.root.Values.postgresql.readinessProbe | default dict) }}
        readinessProbe:
          {{- toYaml $readinessProbe | nindent 10 }}
        {{- $defaultLivenessProbe := dict 
          "initialDelaySeconds" 30
          "periodSeconds" 10
          "timeoutSeconds" 5
          "failureThreshold" 6
          "successThreshold" 1
          "exec" (dict "command" (list "/bin/sh" "-c" "exec pg_isready -U ${POSTGRES_USER} -h 127.0.0.1 -p 5432"))
        }}
        {{- $livenessProbe := mergeOverwrite $defaultLivenessProbe (.root.Values.postgresql.livenessProbe | default dict) }}
        livenessProbe:
          {{- toYaml $livenessProbe | nindent 10 }}
        resources:
          {{- toYaml $resources | nindent 10 }}
        volumeMounts:
        - name: postgresql-storage
          mountPath: /var/lib/postgresql/data
  volumeClaimTemplates:
  - metadata:
      name: postgresql-storage
      labels:
        app.kubernetes.io/name: postgresql
        app.kubernetes.io/instance: {{ .root.Release.Name }}
        app.kubernetes.io/component: database
    spec:
      accessModes:
        - ReadWriteOnce
      {{- if .root.Values.global.storageClass }}
      storageClassName: {{ .root.Values.global.storageClass | quote }}
      {{- end }}
      resources:
        requests:
          storage: {{ .root.Values.postgresql.persistence.size }}
{{- end }}
