{{- define "minio.statefulset" -}}
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ .name }}
  namespace: {{ .root.Release.Namespace }}
  labels:
    app.kubernetes.io/name: {{ .nameLabel }}
    app.kubernetes.io/instance: {{ .root.Release.Name }}
    app.kubernetes.io/component: minio
    app.kubernetes.io/managed-by: {{ .root.Release.Service }}
    olake.io/part-of: olake
spec:
  serviceName: {{ .name }}
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ .nameLabel }}
      app.kubernetes.io/instance: {{ .root.Release.Name }}
      app.kubernetes.io/component: minio
  template:
    metadata:
      annotations:
        {{- with .root.Values.minio.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        app.kubernetes.io/name: {{ .nameLabel }}
        app.kubernetes.io/instance: {{ .root.Release.Name }}
        app.kubernetes.io/component: minio
        {{- with .root.Values.minio.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      {{- with .root.Values.minio.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.minio.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.minio.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.global.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .root.Values.minio.securityContext }}
      securityContext:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
      - name: minio
        image: "{{ .root.Values.global.env.CONTAINER_REGISTRY_BASE | default "docker.io" }}/{{ .root.Values.minio.image.repository }}:{{ .root.Values.minio.image.tag }}"
        imagePullPolicy: {{ .root.Values.minio.image.pullPolicy }}
        ports:
        - name: api
          containerPort: 9000
        - name: console
          containerPort: 9001
        args:
          - server
          - /data
          - "--console-address=:9001"
        env:
        - name: MINIO_ROOT_USER
          valueFrom:
            secretKeyRef:
              name: {{ .secretName }}
              key: OLAKE_S3_ACCESS_KEY_ID
        - name: MINIO_ROOT_PASSWORD
          valueFrom:
            secretKeyRef:
              name: {{ .secretName }}
              key: OLAKE_S3_SECRET_ACCESS_KEY
        volumeMounts:
        - name: minio-data
          mountPath: /data
        readinessProbe:
          httpGet:
            path: /minio/health/ready
            port: api
          initialDelaySeconds: 10
          periodSeconds: 10
          timeoutSeconds: 5
          failureThreshold: 3
          successThreshold: 1
        livenessProbe:
          httpGet:
            path: /minio/health/live
            port: api
          initialDelaySeconds: 30
          periodSeconds: 30
          timeoutSeconds: 10
          failureThreshold: 3
          successThreshold: 1
        {{- $defaultResources := dict
          "requests" (dict "cpu" "250m" "memory" "256Mi")
          "limits" (dict "cpu" "500m" "memory" "512Mi")
        }}
        {{- $resources := mergeOverwrite $defaultResources (.root.Values.minio.resources | default dict) }}
        resources:
          {{- toYaml $resources | nindent 10 }}
  volumeClaimTemplates:
  - metadata:
      name: minio-data
    spec:
      accessModes:
        - ReadWriteOnce
      resources:
        requests:
          storage: {{ .root.Values.minio.persistence.size | default "20Gi" }}
      {{- if .root.Values.global.storageClass }}
      storageClassName: {{ .root.Values.global.storageClass }}
      {{- end }}
{{- end }}
